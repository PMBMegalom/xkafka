/*
 * Copyright (c) 2026 xkafka contributors
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
 * the Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
 * IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
 * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package xkafka

import scala.concurrent.duration.*

import cats.data.NonEmptySet
import cats.effect.{Deferred, IO, Ref}
import cats.effect.std.Queue
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.{Channel, SignallingRef}
import munit.CatsEffectSuite

final class PartitionRecordsSuite extends CatsEffectSuite:
  private val topic           = Topic.from("events").toOption.get
  private val firstPartition  = TopicPartition(topic, Partition.from(0).toOption.get)
  private val secondPartition = TopicPartition(topic, Partition.from(1).toOption.get)

  test("partitionedRecords preserves records across assignment changes and closes revoked streams"):
    for
      assignment    <- Ref[IO].of(Set(firstPartition))
      input         <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      firstOpened   <- Deferred[IO, Unit]
      firstConsumed <- Deferred[IO, Unit]
      consumer = testConsumer(assignment, input)
      observed <-
        consumer.partitionedRecords(2).evalMap: partition =>
          val records =
            if partition.topicPartition == firstPartition then
              Stream.exec(firstOpened.complete(()).void) ++ partition.records.evalTap(_ => firstConsumed.complete(()).void)
            else partition.records.take(1)
          records.compile.toList.map(partition.topicPartition -> _)
        .take(2).compile.toList.start
      _ <- firstOpened.get
      first  = record(firstPartition, 0L, "first")
      second = record(secondPartition, 0L, "second")
      _      <- input.send(first).void
      _      <- firstConsumed.get
      _      <- assignment.set(Set(secondPartition))
      _      <- input.send(second).void
      result <- observed.joinWithNever.timeout(5.seconds)
    yield
      assertEquals(result.map(_._1), List(firstPartition, secondPartition))
      assertEquals(result.map(_._2), List(List(first), List(second)))

  test("a record whose partition the assignment has not reported yet is still delivered"):
    for
      // The assignment never reports, so the old routing waited a poll for it and then discarded the record.
      assignment <- Ref[IO].of(Set.empty[TopicPartition])
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      early = record(firstPartition, 0L, "early")
      _        <- input.send(early).void
      observed <-
        testConsumer(assignment, input, reports = Some(Stream.never[IO])).partitionedRecords(2)
          .evalMap(partition => partition.records.take(1).compile.toList.map(partition.topicPartition -> _)).take(1).compile.toList
          .timeout(10.seconds)
    yield assertEquals(observed, List(firstPartition -> List(early)))

  test("partition streams end once a stopped record source has drained"):
    for
      assignment <- Ref[IO].of(Set(firstPartition, secondPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      first  = record(firstPartition, 0L, "first")
      second = record(secondPartition, 0L, "second")
      _ <- input.send(first).void
      _ <- input.send(second).void
      consumer = testConsumer(assignment, input)
      // Stopping after the records are queued, so ending depends on the source finishing rather than on a count.
      _        <- consumer.stopConsuming
      observed <-
        consumer.partitionedRecords(4).evalMap(partition => partition.records.compile.toList.map(partition.topicPartition -> _)).compile.toList
          .timeout(10.seconds)
    yield
      assertEquals(observed.map(_._1).sortBy(_.partition.value), List(firstPartition, secondPartition))
      assertEquals(observed.toMap, Map(firstPartition -> List(first), secondPartition -> List(second)))

  test("consumeChunk returns once a stopped record source has drained"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      processed  <- Ref[IO].of(Vector.empty[String])
      _          <- input.send(record(firstPartition, 0L, "only")).void
      consumer = testConsumer(assignment, input)
      _ <- consumer.stopConsuming
      // No race and no cancellation: a graceful stop is the only thing that can make this return.
      _        <- consumer.consumeChunk(chunk => processed.update(_ ++ chunk.toList.map(_.value)).as(CommitNow)).timeout(10.seconds)
      observed <- processed.get
    yield assertEquals(observed.toList, List("only"))

  test("partitionedRecords rejects a non-positive queue bound"):
    for
      assignment <- Ref[IO].of(Set.empty[TopicPartition])
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      result     <- testConsumer(assignment, input).partitionedRecords(0).compile.drain.attempt
    yield result match
      case Left(error: IllegalArgumentException) => assertEquals(error.getMessage, "maxQueuedRecords must be positive")
      case Left(error)                           => fail(s"unexpected error: $error")
      case Right(())                             => fail("expected an invalid queue bound to fail")

  test("a full partition is paused before its record becomes visible"):
    for
      assignment   <- Ref[IO].of(Set(firstPartition))
      input        <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      opened       <- Deferred[IO, Unit]
      pauseStarted <- Deferred[IO, Unit]
      allowPause   <- Deferred[IO, Unit]
      resumed      <- Deferred[IO, Unit]
      received     <- Deferred[IO, CommittableConsumerRecord[IO, String, String]]
      pausing = blockingPausing(pauseStarted, allowPause, resumed)
      reading <-
        testConsumer(assignment, input, pausing).partitionedRecords(1).take(1).flatMap: partition =>
          Stream.exec(opened.complete(()).void) ++ partition.records.evalTap(record => received.complete(record).void).take(1)
        .compile.drain.start
      _ <- opened.get
      expected = record(firstPartition, 0L, "first")
      _      <- input.send(expected).void
      _      <- pauseStarted.get.timeout(5.seconds)
      _      <- IO.sleep(100.millis)
      before <- received.tryGet
      _ = assertEquals(before, None)
      _        <- allowPause.complete(())
      observed <- received.get.timeout(5.seconds)
      _        <- resumed.get.timeout(5.seconds)
      _        <- reading.joinWithNever.timeout(5.seconds)
    yield assertEquals(observed, expected)

  test("a partition paused for its reader is resumed when it is revoked, since librdkafka keeps the pause for when it is assigned again"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      calls      <- SignallingRef[IO].of(Vector.empty[String])
      pausing =
        new PartitionPausing.Backend[IO]:
          override def pause(topicPartitions: Set[TopicPartition]): IO[Unit]  = calls.update(_ :+ s"pause $topicPartitions")
          override def resume(topicPartitions: Set[TopicPartition]): IO[Unit] = calls.update(_ :+ s"resume $topicPartitions")
      // The partition's records are never read, so the first fills its queue.
      reading <- testConsumer(assignment, input, pausing).partitionedRecords(1).compile.drain.start
      _       <- input.send(record(firstPartition, 0L, "first")).void
      _       <- calls.waitUntil(_.nonEmpty).timeout(5.seconds)
      _       <- assignment.set(Set(secondPartition))
      _       <- calls.waitUntil(_.size > 1).timeout(5.seconds)
      made    <- calls.get
      _       <- reading.cancel
    yield assertEquals(made, Vector(s"pause ${Set(firstPartition)}", s"resume ${Set(firstPartition)}"))

  test("a partition paused for its reader is resumed when the partitioned records end, so the consumer's next reader gets its records"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      calls      <- SignallingRef[IO].of(Vector.empty[String])
      pausing =
        new PartitionPausing.Backend[IO]:
          override def pause(topicPartitions: Set[TopicPartition]): IO[Unit]  = calls.update(_ :+ s"pause $topicPartitions")
          override def resume(topicPartitions: Set[TopicPartition]): IO[Unit] = calls.update(_ :+ s"resume $topicPartitions")
      reading <- testConsumer(assignment, input, pausing).partitionedRecords(1).compile.drain.start
      _       <- input.send(record(firstPartition, 0L, "first")).void
      _       <- calls.waitUntil(_.nonEmpty).timeout(5.seconds)
      _       <- reading.cancel
      made    <- calls.get
    yield assertEquals(made, Vector(s"pause ${Set(firstPartition)}", s"resume ${Set(firstPartition)}"))

  test("a partition revoked while its pause is being made is resumed after the pause, so it is not left paused"):
    for
      assignment   <- Ref[IO].of(Set(firstPartition))
      input        <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      calls        <- SignallingRef[IO].of(Vector.empty[String])
      pauseStarted <- Deferred[IO, Unit]
      allowPause   <- Deferred[IO, Unit]
      pausing =
        new PartitionPausing.Backend[IO]:
          override def pause(topicPartitions: Set[TopicPartition]): IO[Unit] =
            pauseStarted.complete(()) >> allowPause.get >> calls.update(_ :+ "pause")
          override def resume(topicPartitions: Set[TopicPartition]): IO[Unit] = calls.update(_ :+ "resume")
      reading <- testConsumer(assignment, input, pausing).partitionedRecords(1).compile.drain.start
      _       <- input.send(record(firstPartition, 0L, "first")).void
      _       <- pauseStarted.get.timeout(5.seconds)
      _       <- assignment.set(Set(secondPartition))
      _       <- IO.sleep(100.millis)
      _       <- allowPause.complete(())
      _       <- calls.waitUntil(_.size > 1).timeout(5.seconds)
      made    <- calls.get
      _       <- reading.cancel
    yield assertEquals(made, Vector("pause", "resume"))

  test("a resume that fails on revocation leaves the other revoked partitions resumed, and fails the stream after"):
    for
      assignment <- Ref[IO].of(Set(firstPartition, secondPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      paused     <- SignallingRef[IO].of(Set.empty[TopicPartition])
      calls      <- Ref[IO].of(Vector.empty[TopicPartition])
      pausing =
        new PartitionPausing.Backend[IO]:
          override def pause(topicPartitions: Set[TopicPartition]): IO[Unit]  = paused.update(_ ++ topicPartitions)
          override def resume(topicPartitions: Set[TopicPartition]): IO[Unit] =
            calls.update(_ ++ topicPartitions) >> IO.raiseWhen(topicPartitions.contains(firstPartition))(new RuntimeException("resume failed"))
      reading <- testConsumer(assignment, input, pausing).partitionedRecords(1).compile.drain.attempt.start
      _       <- input.send(record(firstPartition, 0L, "first")).void
      _       <- input.send(record(secondPartition, 0L, "second")).void
      _       <- paused.waitUntil(_.size == 2).timeout(5.seconds)
      _       <- assignment.set(Set.empty)
      ended   <- reading.joinWithNever.timeout(5.seconds)
      made    <- calls.get
    yield
      assertEquals(made.toSet, Set(firstPartition, secondPartition))
      assertEquals(ended.left.map(_.getMessage), Left("resume failed"))

  test("records waiting for a partition's reader when it is revoked are dropped, since the group has given them to another member"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      gate       <- Deferred[IO, Unit]
      reading    <-
        testConsumer(assignment, input).partitionedRecords(10).take(1)
          .flatMap(partition => Stream.exec(gate.get) ++ partition.records.map(_.record.value)).compile.toList.start
      _    <- IO.sleep(100.millis)
      _    <- input.send(record(firstPartition, 0L, "a")) *> input.send(record(firstPartition, 1L, "b")) *> IO.sleep(100.millis)
      _    <- assignment.set(Set.empty) *> IO.sleep(100.millis)
      _    <- gate.complete(())
      read <- reading.joinWithNever.timeout(5.seconds)
    yield assertEquals(read, Nil)

  test("a record whose lease has ended by the time it is routed opens no stream for its partition, and is not handed out"):
    def ended(offsetValue: Long, held: IO[Boolean]): CommittableConsumerRecord[IO, String, String] =
      val offset      = Offset.from(offsetValue).toOption.get
      val committable =
        new CommittableOffset[IO]:
          override val topicPartition: TopicPartition = firstPartition
          override val nextOffset: Offset             = offset.next.toOption.get
          override val committer: OffsetCommitter[IO] =
            new OffsetCommitter[IO]:
              override def commitWithMetadata(offsets: Map[TopicPartition, OffsetAndMetadata]): IO[Unit] = IO.unit
          override private[xkafka] def stillHeld: Option[IO[Boolean]] = Some(held)
      CommittableConsumerRecord(ConsumerRecord(firstPartition, offset, None, "key", "v", Headers.empty), committable)
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      opened     <- Ref[IO].of(0)
      read       <- Ref[IO].of(Vector.empty[Long])
      reading    <-
        testConsumer(assignment, input).partitionedRecords(10).evalTap(_ => opened.update(_ + 1))
          .map(_.records.evalMap(record => read.update(_ :+ record.record.offset.value))).parJoinUnbounded.compile.drain.start
      _ <- IO.sleep(100.millis)
      _ <- assignment.set(Set.empty) *> IO.sleep(100.millis)
      // Decoded only once the partition was revoked, under the lease the revocation ended.
      _      <- input.send(ended(0L, IO.pure(false))) *> IO.sleep(100.millis)
      counts <- (opened.get, read.get).tupled
      _      <- reading.cancel
    yield assertEquals(counts, (1, Vector.empty[Long]))

  test("cancelling before a counted record is sent rolls the count back"):
    for
      assignment   <- Ref[IO].of(Set(firstPartition))
      input        <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      opened       <- Deferred[IO, Unit]
      pauseStarted <- Deferred[IO, Unit]
      allowPause   <- Deferred[IO, Unit]
      resumed      <- Deferred[IO, Unit]
      pausing = blockingPausing(pauseStarted, allowPause, resumed)
      reading <-
        testConsumer(assignment, input, pausing).partitionedRecords(1).take(1).flatMap: partition =>
          Stream.exec(opened.complete(()).void) ++ partition.records
        .compile.drain.start
      _ <- opened.get
      _ <- input.send(record(firstPartition, 0L, "cancelled")).void
      _ <- pauseStarted.get.timeout(5.seconds)
      _ <- reading.cancel.timeout(5.seconds)
      _ <- resumed.get.timeout(5.seconds)
    yield ()

  test("consumeChunk goes on past a chunk whose commit is refused as its partition was given to another member"):
    def refusedOnce(refused: Ref[IO, Boolean], offsetValue: Long, value: String): CommittableConsumerRecord[IO, String, String] =
      val offset      = Offset.from(offsetValue).toOption.get
      val committable =
        new CommittableOffset[IO]:
          override val topicPartition: TopicPartition = firstPartition
          override val nextOffset: Offset             = offset.next.toOption.get
          override val committer: OffsetCommitter[IO] =
            new OffsetCommitter[IO]:
              override def commitWithMetadata(offsets: Map[TopicPartition, OffsetAndMetadata]): IO[Unit] =
                refused.getAndSet(false).flatMap(first => IO.raiseWhen(first)(AssignmentLeases.revokedAssignment))
      CommittableConsumerRecord(ConsumerRecord(firstPartition, offset, None, "key", value, Headers.empty), committable)
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      refused    <- Ref[IO].of(true)
      processed  <- SignallingRef[IO].of(Vector.empty[String])
      _          <- input.send(refusedOnce(refused, 0L, "a")) *> IO.sleep(50.millis) *> input.send(refusedOnce(refused, 1L, "b"))
      outcome    <-
        testConsumer(assignment, input).consumeChunk(chunk => processed.update(_ ++ chunk.toList.map(_.value)).as(CommitNow)).attempt
          .race(processed.waitUntil(_.contains("b"))).timeout(10.seconds)
    yield assert(outcome.isRight, s"consumeChunk stopped: $outcome")

  test(
    "a partition revoked and assigned again before the change is seen ends its first stream, opens another, and drops the old assignment's records"
  ):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      numbers    <- SignallingRef[IO].of(AssignmentReport(Set(firstPartition), Map(firstPartition -> 1L)))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      seen       <- Ref[IO].of(Vector.empty[(Long, Long)])
      ended      <- Ref[IO].of(Vector.empty[Long])
      reading    <-
        testConsumer(assignment, input, numbers = Some(numbers)).partitionedRecords(10).zipWithIndex.map((partition, index) =>
          partition.records.evalMap(read => seen.update(_ :+ (index -> read.record.offset.value))).onFinalize(ended.update(_ :+ index))
        ).parJoinUnbounded.compile.drain.start
      _ <- input.send(record(firstPartition, 0L, "a", Some(1L))) *> IO.sleep(100.millis)
      // Revoked and assigned again at once: the assignment never shows the partition missing.
      _ <- numbers.set(AssignmentReport(Set(firstPartition), Map(firstPartition -> 2L))) *> IO.sleep(100.millis)
      _ <- input.send(record(firstPartition, 5L, "b", Some(2L))) *> input.send(record(firstPartition, 1L, "late", Some(1L))) *> IO.sleep(100.millis)
      counts <- (seen.get, ended.get).tupled
      _      <- reading.cancel
    yield assertEquals(counts, (Vector(0L -> 0L, 1L -> 5L), Vector(0L)))

  test("a record read before its partition was revoked opens no stream for it after, though nothing fences it, and the stream ended stays ended"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      numbers    <- SignallingRef[IO].of(AssignmentReport(Set(firstPartition), Map(firstPartition -> 1L)))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      opened     <- Ref[IO].of(0)
      reading    <-
        testConsumer(assignment, input, numbers = Some(numbers)).partitionedRecords(10).evalMap(_ => opened.update(_ + 1)).compile.drain.start
      _ <- input.send(record(firstPartition, 0L, "a", Some(1L))) *> IO.sleep(100.millis)
      _ <- numbers.set(AssignmentReport(Set.empty, Map(firstPartition -> 1L))) *> IO.sleep(100.millis)
      _ <- input.send(record(firstPartition, 1L, "late", Some(1L))) *> IO.sleep(100.millis)
      // Assigned again, it opens a stream of its own.
      _     <- numbers.set(AssignmentReport(Set(firstPartition), Map(firstPartition -> 2L))) *> IO.sleep(100.millis)
      count <- opened.get
      _     <- reading.cancel
    yield assertEquals(count, 2)

  test("a consumer that does not number its assignments, as one that wraps xkafka's, has its records' numbers ignored, one stream a partition"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      opened     <- Ref[IO].of(0)
      reading    <- testConsumer(assignment, input).partitionedRecords(10).evalMap(_ => opened.update(_ + 1)).compile.drain.start
      _     <- IO.sleep(100.millis) *> input.send(record(firstPartition, 0L, "a", Some(1L))) *> input.send(record(firstPartition, 1L, "b", Some(2L)))
      _     <- IO.sleep(100.millis)
      count <- opened.get
      _     <- reading.cancel
    yield assertEquals(count, 1)

  test("consumeChunk hands over the records waiting for a partition together, not one at a time"):
    for
      assignment <- Ref[IO].of(Set(firstPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      sizes      <- SignallingRef[IO].of(Vector.empty[Int])
      _          <- (0 until 50).toList.traverse_(n => input.send(record(firstPartition, n.toLong, s"v$n")).void)
      _          <-
        testConsumer(assignment, input).consumeChunk(chunk => sizes.update(_ :+ chunk.size).as(CommitNow), maxQueuedRecords = 100)
          .race(sizes.waitUntil(_.sum == 50)).timeout(10.seconds)
      seen <- sizes.get
    yield assert(seen.max > 1, s"chunks of sizes $seen")

  test("consumeChunk hands over every record and commits what it processed"):
    val expected = List(firstPartition -> "a", firstPartition -> "b", secondPartition -> "c")
    val wanted   = Map(firstPartition -> 2L, secondPartition -> 3L)
    // A batch keeps the highest offset per partition, so how the records were chunked does not change what is committed.
    def highest(committals: Vector[(TopicPartition, Offset)]) = committals.groupBy(_._1).view.mapValues(_.map(_._2.value).max).toMap

    for
      assignment <- Ref[IO].of(Set(firstPartition, secondPartition))
      input      <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      processed  <- Ref[IO].of(Vector.empty[String])
      committed  <- SignallingRef[IO].of(Vector.empty[(TopicPartition, Offset)])
      _          <- expected.zipWithIndex.traverse_((entry, index) => input.send(recorded(entry._1, index.toLong, entry._2, committed)).void)
      consumer = testConsumer(assignment, input)
      // A chunk is committed after its handler returns, so the wait is for the commits; past it, the assertions say what is missing.
      _ <-
        consumer.consumeChunk(chunk => processed.update(_ ++ chunk.toList.map(_.value)).as(CommitNow))
          .race(committed.waitUntil(committals => highest(committals) == wanted)).void.timeoutTo(30.seconds, IO.unit)
      handled    <- processed.get
      committals <- committed.get
    yield
      assertEquals(handled.toList.sorted, expected.map(_._2).sorted)
      assertEquals(highest(committals), wanted)

  private def testConsumer(
      currentAssignment: Ref[IO, Set[TopicPartition]],
      input: Channel[IO, CommittableConsumerRecord[IO, String, String]],
      partitionPausing: PartitionPausing[IO] = PartitionPausing.Absent(),
      numbers: Option[SignallingRef[IO, AssignmentReport]] = None,
      reports: Option[Stream[IO, AssignmentReport]] = None
  ): KafkaConsumer[IO, String, String] =
    new KafkaConsumer[IO, String, String]:
      override private[xkafka] def assignmentReports: Stream[IO, AssignmentReport] =
        reports.getOrElse(numbers.fold(assignmentChanges.map(AssignmentReport(_, Map.empty)))(_.discrete))
      override private[xkafka] def numbersAssignments: Boolean                        = numbers.isDefined || reports.isDefined
      override val records: Stream[IO, CommittableConsumerRecord[IO, String, String]] = input.stream
      override def assignment: IO[Set[TopicPartition]]                                = currentAssignment.get
      override val assignmentChanges: Stream[IO, Set[TopicPartition]] = Stream.repeatEval(currentAssignment.get).metered(10.millis).changes
      override private[xkafka] val pausing: PartitionPausing[IO]      = partitionPausing
      // A backend stops fetching and lets what it has already fetched drain, which is what closing does here.
      override def stopConsuming: IO[Unit]                                                                                      = input.close.void
      override def committed(topicPartitions: Set[TopicPartition]): IO[Map[TopicPartition, Option[OffsetAndMetadata]]]          = IO.pure(Map.empty)
      override def beginningOffsets(topicPartitions: Set[TopicPartition]): IO[Map[TopicPartition, Offset]]                      = IO.pure(Map.empty)
      override def endOffsets(topicPartitions: Set[TopicPartition]): IO[Map[TopicPartition, Offset]]                            = IO.pure(Map.empty)
      override def offsetsForTimes(timestampsToSearch: Map[TopicPartition, Timestamp]): IO[Map[TopicPartition, Option[Offset]]] = IO.pure(Map.empty)
      override def partitionsFor(topic: Topic): IO[NonEmptySet[Partition]]         = IO.pure(NonEmptySet.one(firstPartition.partition))
      override def listTopics: IO[Map[Topic, NonEmptySet[Partition]]]              = IO.pure(Map.empty)
      override def seek(topicPartition: TopicPartition, offset: Offset): IO[Unit]  = IO.unit
      override def seekToBeginning(topicPartitions: Set[TopicPartition]): IO[Unit] = IO.unit
      override def seekToEnd(topicPartitions: Set[TopicPartition]): IO[Unit]       = IO.unit
      override def position(topicPartition: TopicPartition): IO[Option[Offset]]    = IO.pure(None)

  private def blockingPausing(pauseStarted: Deferred[IO, Unit], allowPause: Deferred[IO, Unit], resumed: Deferred[IO, Unit]): PartitionPausing[IO] =
    new PartitionPausing.Backend[IO]:
      override def pause(topicPartitions: Set[TopicPartition]): IO[Unit] =
        IO(assertEquals(topicPartitions, Set(firstPartition))) >> pauseStarted.complete(()).void >> allowPause.get

      override def resume(topicPartitions: Set[TopicPartition]): IO[Unit] =
        IO(assertEquals(topicPartitions, Set(firstPartition))) >> resumed.complete(()).void

  test("a report of the assignment from before a partition's lease, reconciled after a record of the lease, keeps its stream and the record"):
    for
      reported <- Queue.unbounded[IO, AssignmentReport]
      input    <- Channel.unbounded[IO, CommittableConsumerRecord[IO, String, String]]
      reader   <- Deferred[IO, Unit]
      seen     <- Ref[IO].of(Vector.empty[String])
      reading  <-
        testConsumer(Ref.unsafe(Set.empty), input, reports = Some(Stream.fromQueueUnterminated(reported))).partitionedRecords(10)
          .map(partition => Stream.exec(reader.get) ++ partition.records.evalMap(read => seen.update(_ :+ read.record.value))).parJoinUnbounded
          .compile.drain.start
      // The partition is assigned and its first record routed before the report taken when nothing was assigned is reconciled.
      _    <- input.send(record(firstPartition, 0L, "early", Some(1L))) *> IO.sleep(100.millis)
      _    <- reported.offer(AssignmentReport(Set.empty, Map.empty)) *> IO.sleep(100.millis)
      _    <- reported.offer(AssignmentReport(Set(firstPartition), Map(firstPartition -> 1L))) *> IO.sleep(100.millis)
      _    <- reader.complete(()) *> IO.sleep(100.millis)
      read <- seen.get
      _    <- reading.cancel
    yield assertEquals(read, Vector("early"))

  private def record(
      topicPartition: TopicPartition,
      offsetValue: Long,
      value: String,
      under: Option[Long] = None
  ): CommittableConsumerRecord[IO, String, String] =
    val partition       = topicPartition
    val offset          = Offset.from(offsetValue).toOption.get
    val followingOffset = offset.next.toOption.get
    val committable     =
      new CommittableOffset[IO]:
        override private[xkafka] val assignment: Option[Long] = under
        override val topicPartition: TopicPartition           = partition
        override val nextOffset: Offset                       = followingOffset
        override val committer: OffsetCommitter[IO]           =
          new OffsetCommitter[IO]:
            override def commitWithMetadata(offsets: Map[TopicPartition, OffsetAndMetadata]): IO[Unit] = IO.unit
    CommittableConsumerRecord(ConsumerRecord(topicPartition, offset, None, "key", value, Headers.empty), committable)

  private def recorded(
      topicPartition: TopicPartition,
      offsetValue: Long,
      value: String,
      committed: Ref[IO, Vector[(TopicPartition, Offset)]]
  ): CommittableConsumerRecord[IO, String, String] =
    val partition       = topicPartition
    val offset          = Offset.from(offsetValue).toOption.get
    val followingOffset = offset.next.toOption.get
    val committable     =
      new CommittableOffset[IO]:
        override val topicPartition: TopicPartition = partition
        override val nextOffset: Offset             = followingOffset
        override val committer: OffsetCommitter[IO] =
          new OffsetCommitter[IO]:
            override def commitWithMetadata(offsets: Map[TopicPartition, OffsetAndMetadata]): IO[Unit] =
              committed.update(_ ++ offsets.view.mapValues(_.offset).toVector)
    CommittableConsumerRecord(ConsumerRecord(topicPartition, offset, None, "key", value, Headers.empty), committable)
