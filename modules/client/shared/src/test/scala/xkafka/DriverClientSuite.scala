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

import cats.data.{NonEmptyList, NonEmptyMap, NonEmptySet}
import cats.effect.{Deferred, IO, Ref}
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import fs2.Chunk
import internal.driver.*
import munit.CatsEffectSuite

/** The client every backend shares, against a driver that stands in for the platform's Kafka client, so each ordering it promises can be forced. */
final class DriverClientSuite extends CatsEffectSuite:
  private val events    = Topic.from("events").toOption.get
  private val partition = LeaseKey("events", 0)

  private val client = ClientSettings.from(NonEmptyList.one("fake:9092")).toOption.get

  private val consumerSettings =
    ConsumerSettings.from(client, ConsumerGroup.from("fake").toOption.get, Deserializer.utf8[IO], Deserializer.utf8[IO]).toOption.get

  private val transactionalSettings =
    TransactionalProducerSettings.from(client, TransactionalId.from("fake").toOption.get, Serializer.utf8[IO], Serializer.utf8[IO]).toOption.get

  private val producerSettings = ProducerSettings.from(client, Serializer.utf8[IO], Serializer.utf8[IO]).toOption.get

  // The fake refuses to enqueue a record whose value is "refused", and fails to deliver one whose value is "lost". One whose value is "slow" is
  // delivered once flushed, and one whose value is "stuck" never is. It has room for one whose value is "crowded" once its deliveries have been
  // served twice, for one whose value is "room at N" once N seconds have passed, and never for one whose value is "never". It takes one whose value
  // is "given up" and gives up waiting for room for it itself, as the Java client does.
  private val refused = new KafkaException.BackendFailure("refused")
  private val lost    = new KafkaException.BackendFailure("too large", Some(ErrorCode.MessageTooLarge))
  private val givenUp = new KafkaException.BackendFailure("no room", Some(ErrorCode.RequestTimedOut), Some(true))

  test("attempting each record answers every record on its own, and producing fails with the first record that was not delivered"):
    val records = values("a", "lost", "b", "lost")
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use: producer =>
        (producer.produceAttemptEachAndAwait(records), producer.produceAndAwait(records).attempt).tupled.timeout(10.seconds)
    .map: (attempted, produced) =>
      assertEquals(
        attempted.toList.map(each => each.record.value -> each.outcome.map(_.offset.map(_.value))),
        List("a" -> Right(Some(0L)), "lost" -> Left(lost), "b" -> Right(Some(2L)), "lost" -> Left(lost))
      )
      assertEquals(produced.leftMap(identity[Throwable]), Left(lost))

  test("a record the backend refuses fails with its refusal when attempting each, as do the ones after it, and fails producing as it is enqueued"):
    val records = values("a", "refused", "b")
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use: producer =>
        (producer.produceAttemptEachAndAwait(records), producer.produce(records).attempt).tupled.timeout(10.seconds)
    .map: (attempted, enqueued) =>
      assertEquals(
        attempted.toList.map(each => each.record.value -> each.outcome.map(_.offset.map(_.value))),
        List("a" -> Right(Some(0L)), "refused" -> Left(refused), "b" -> Left(refused))
      )
      assertEquals(enqueued.void.leftMap(identity[Throwable]), Left(refused))

  test("a producer with no room for a record has its deliveries served until there is, then enqueues it and the records after it"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use(_.produceAndAwait(values("a", "crowded", "b"))).timeout(10.seconds)
    .map(produced => assertEquals(produced.toList.map(_.metadata.offset.map(_.value)), List(Some(0L), Some(1L), Some(2L))))

  test("a record waits up to a minute for room, counted again from each record that finds it, then it and the ones after it time out"):
    // Each serving takes a second, so the minute passes in few of them.
    val waited =
      FakeDriver(servingTakes = 1.second).flatMap: fake =>
        new DriverClient[IO](fake).producer(producerSettings).use: producer =>
          for
            roomy   <- producer.produceAndAwait(values("room at 50", "room at 100", "b"))
            started <- IO.monotonic
            crowded <- producer.produceAttemptEachAndAwait(values("a", "room at 500", "b"))
            ended   <- IO.monotonic
          yield (roomy.size, crowded.toList.map(each => each.record.value -> each.outcome.leftMap(timedOut).map(_ => ())), ended - started)
    TestControl.executeEmbed(waited.timeout(10.minutes)).map: (delivered, attempted, took) =>
      assertEquals(delivered, 3)
      assertEquals(attempted, List("a" -> Right(()), "room at 500" -> Left(true), "b" -> Left(true)))
      assert(took >= 1.minute && took < 61.seconds, s"gave up after $took")

  test("a wait for room that is cancelled leaves the records before it to be delivered, so a flush still returns"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings)
        .use(producer => producer.produce(values("a", "never")).timeout(500.millis).attempt <* producer.flush).timeout(10.seconds)
    .map(outcome => assert(outcome.left.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]), s"the wait should be cancelled, got $outcome"))

  test("a produce waiting for room when its producer is released fails, as the client is closed, and does not wait for ever"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).allocated.flatMap: (producer, release) =>
        for
          waiting <- producer.produce(values("never")).start
          _       <- IO.sleep(200.millis) *> release
          outcome <- waiting.joinWithNever.attempt.timeout(5.seconds)
        yield assert(outcome.left.exists(_.isInstanceOf[IllegalStateException]), s"the wait should fail, got $outcome")

  test("where the client gives up waiting for room for a record, the records after it time out without waiting again"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use(_.produceAttemptEachAndAwait(values("a", "given up", "b", "c"))).timeout(5.seconds)
    .map: attempted =>
      assertEquals(
        attempted.toList.map(each => each.record.value -> each.outcome.leftMap(timedOut).void),
        List("a" -> Right(()), "given up" -> Left(true), "b" -> Left(true), "c" -> Left(true))
      )

  test("a record waits for room as long as the enqueue timeout says"):
    val settings = producerSettings.withEnqueueTimeout(10.seconds).toOption.get
    val waited   =
      FakeDriver(servingTakes = 1.second).flatMap: fake =>
        new DriverClient[IO](fake).producer(settings).use: producer =>
          IO.monotonic.flatMap: started =>
            producer.produceAttemptEachAndAwait(values("room at 30"))
              .flatMap(attempted => IO.monotonic.map(ended => (attempted.head.outcome, ended - started)))
    TestControl.executeEmbed(waited.timeout(10.minutes)).map: (outcome, took) =>
      assertEquals(outcome.leftMap(timedOut).void, Left(true))
      assert(took >= 10.seconds && took < 12.seconds, s"gave up after $took")

  private def timedOut(failure: KafkaException): Boolean =
    failure match
      case failure: KafkaException.BackendFailure => failure.code.contains(ErrorCode.RequestTimedOut) && failure.retriable.contains(true)
      case _                                      => false

  test("attempting each record still fails as a whole where a record cannot be serialized"):
    val failing =
      Serializer.instance[IO, String]((_, _, value) => if value == "bad" then IO.raiseError(new IllegalArgumentException("bad")) else IO.pure(None))
    val settings = ProducerSettings.from(client, Serializer.utf8[IO], failing).toOption.get
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(settings).use(_.produceAttemptEach(values("a", "bad")).attempt).map: outcome =>
        assertEquals(outcome.void.leftMap(_.getMessage), Left("bad"))

  test("flushing sends the records enqueued before it and waits for them, and not for the records enqueued while it waits"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use: producer =>
        for
          before   <- producer.produce(values("slow"))
          unsent   <- before.timeout(100.millis).attempt
          flushing <- producer.flush.start
          // The first round reaches the driver once the flush has taken its count, so the next record is enqueued while it waits.
          _       <- fake.until(_.contains("flush"))
          during  <- producer.produce(values("stuck"))
          _       <- flushing.joinWithNever.timeout(10.seconds)
          sent    <- before.timeout(10.seconds)
          waiting <- during.timeout(100.millis).attempt
        yield
          assert(unsent.isLeft, unsent)
          assertEquals(sent.toList.map(_.record.value), List("slow"))
          assert(waiting.isLeft, waiting)

  test("flushing completes where a record fails, which only that record's result reports"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use: producer =>
        for
          produced <- producer.produce(values("slow", "lost"))
          flushed  <- producer.flush.timeout(10.seconds).attempt
          outcome  <- produced.timeout(10.seconds).attempt
        yield
          assertEquals(flushed, Right(()))
          assertEquals(outcome.void.leftMap(identity[Throwable]), Left(lost))

  test("flushing with nothing enqueued returns at once, and a flush that waits can be cancelled, leaving its records enqueued"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use: producer =>
        for
          _         <- producer.flush.timeout(10.seconds)
          idle      <- fake.calls
          stuck     <- producer.produce(values("stuck"))
          cancelled <- producer.flush.timeout(200.millis).attempt
          held      <- stuck.timeout(100.millis).attempt
          rounds    <- fake.calls.map(_.count(_ == "flush"))
          _         <- IO.sleep(100.millis)
          later     <- fake.calls.map(_.count(_ == "flush"))
        yield
          assert(!idle.contains("flush"), idle)
          assert(cancelled.isLeft, cancelled)
          assert(held.left.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]), held)
          assert(rounds > 0, rounds)
          assertEquals(later, rounds)

  test("waiting on a delivery after the producer is released fails, as the client is closed, and does not wait for ever"):
    FakeDriver().flatMap: fake =>
      val settings = producerSettings.withCloseTimeout(100.millis).toOption.get
      new DriverClient[IO](fake).producer(settings).use(_.produce(values("stuck"))).flatMap(_.timeout(5.seconds).attempt)
    .map: outcome =>
      assert(outcome.left.exists(error => error.isInstanceOf[IllegalStateException] && error.getMessage == "the client is closed"), outcome)

  private def values(first: String, rest: String*): NonEmptyList[ProducerRecord[String, String]] =
    NonEmptyList(first, rest.toList).map(ProducerRecord(events, "k", _))

  test("a time before 1970, which Kafka cannot hold, is refused before it reaches the client, whether searched for or written"):
    val before1970 = Timestamp.fromEpochMillis(-1L)
    FakeDriver().flatMap: fake =>
      val client = new DriverClient[IO](fake)
      val search = client.consumer(consumerSettings, topics).use(_.offsetsForTimes(Map(eventsZero -> before1970)).attempt)
      val write  = client.producer(producerSettings).use(_.produceAndAwait(values("a").map(_.copy(timestamp = Some(before1970)))).attempt)
      (search, write).tupled.timeout(10.seconds)
    .map: (searched, written) =>
      assert(searched.left.exists(_.isInstanceOf[IllegalArgumentException]), searched)
      assert(written.left.exists(_.isInstanceOf[IllegalArgumentException]), written)

  test("a record timed at 1970-01-01T00:00:00Z itself is refused, which librdkafka would write as the time it sends it, unless streams write it"):
    def producing(client: DriverClient[IO], fake: FakeDriver) =
      val records = values("a").map(_.copy(timestamp = Some(Timestamp.fromEpochMillis(0L))))
      (client.producer(producerSettings).use(_.produceAndAwait(records).attempt).timeout(10.seconds), fake.enqueued).tupled
    FakeDriver().flatMap(fake => producing(new DriverClient[IO](fake), fake)).map: (written, enqueued) =>
      assert(written.left.exists(_.isInstanceOf[IllegalArgumentException]), written)
      assertEquals(enqueued, Vector.empty, "nothing reached the driver")
    *> FakeDriver().flatMap(fake => producing(new DriverClient[IO](fake, forStreams = true), fake)).map: (written, enqueued) =>
      assert(written.isRight, written)
      assertEquals(enqueued.size, 1)

  test("a header name holding NUL, which librdkafka cuts there, is refused before it reaches the client"):
    FakeDriver().flatMap: fake =>
      val client  = new DriverClient[IO](fake)
      val records = values("a").map(_.copy(headers = Headers(Header("trace\u0000id", None))))
      (client.producer(producerSettings).use(_.produceAndAwait(records).attempt).timeout(10.seconds), fake.enqueued).tupled
    .map: (written, enqueued) =>
      assert(written.left.exists(_.isInstanceOf[IllegalArgumentException]), written)
      assertEquals(enqueued, Vector.empty, "nothing reached the driver")

  test("records are refused alike whether their serializers have an effect or not, the first refused deciding, and none reaches the client"):
    // Serializing through an effect of its own, which the producer cannot write a batch at once with.
    val effectful = Serializer.instance[IO, String]((topic, headers, value) => Serializer.utf8[IO].serialize(topic, headers, value))
    val settings  = List(producerSettings, ProducerSettings.from(client, effectful, effectful).toOption.get)
    val records   =
      NonEmptyList.of(
        ProducerRecord(events, "k", "a"),
        ProducerRecord(events, "k", "b").copy(headers = Headers(Header("trace\u0000id", None))),
        ProducerRecord(events, "k", "c").copy(timestamp = Some(Timestamp.fromEpochMillis(-1L)))
      )
    settings.traverse: settings =>
      FakeDriver().flatMap: fake =>
        (new DriverClient[IO](fake).producer(settings).use(_.produce(records).attempt), fake.enqueued).tupled
    .map: outcomes =>
      outcomes.foreach: (written, enqueued) =>
        assertEquals(written.void.leftMap(_.getMessage), Left("a header name cannot hold the character NUL, was 'trace\\u0000id'"))
        assertEquals(enqueued, Vector.empty)

  test("a serializer that throws fails the produce, which does not throw itself"):
    val throwing = Serializer.utf8[IO].contramap[String](value => if value == "bad" then throw new IllegalStateException("bad") else value)
    val settings = ProducerSettings.from(client, Serializer.utf8[IO], throwing).toOption.get
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(settings).use: producer =>
        IO(producer.produce(values("a", "bad"))).attempt.flatMap: made =>
          assert(made.isRight, made)
          made.toOption.get.attempt.map(produced => assertEquals(produced.void.leftMap(_.getMessage), Left("bad")))

  test("records waiting in a partition's stream when it seeks are not handed out after the seek, as no record fetched before it is"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).consumer(consumerSettings, topics).use: consumer =>
        for
          opened  <- Deferred[IO, PartitionRecords[IO, String, String]]
          routing <- consumer.partitionedRecords(100).evalMap(opened.complete(_)).compile.drain.start
          _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1)
          _       <- (0L until 5L).toList.traverse_(fake.deliver) *> fake.drained *> IO.sleep(100.millis)
          stream  <- opened.get
          _       <- consumer.seek(eventsZero, Offset.from(10L).toOption.get) *> fake.deliver(10L)
          first   <- stream.records.take(1).compile.lastOrError.timeout(10.seconds)
          _       <- routing.cancel
        yield assertEquals(first.record.offset.value, 10L)

  test("a consumer whose records go unread polls on, and takes part in a rebalance, while fewer than maxPollRecords of them wait"):
    FakeDriver().flatMap: fake =>
      consumerSettings.withMaxPollRecords(3).liftTo[IO].flatMap: settings =>
        new DriverClient[IO](fake).consumer(settings, topics).use: _ =>
          fake.assign *> fake.until(_.count(_ == "assign") == 1) *> fake.deliver(0L) *> fake.deliver(1L) *> fake.drained *> fake.revoke *>
            fake.until(_.contains("unassign")).timeout(10.seconds)

  test("a consumer stops polling once maxPollRecords records wait unread, so a rebalance waits, and polls again once a poll is read"):
    FakeDriver().flatMap: fake =>
      consumerSettings.withMaxPollRecords(3).liftTo[IO].flatMap: settings =>
        new DriverClient[IO](fake).consumer(settings, topics).use: consumer =>
          for
            _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1)
            _       <- List(0L, 1L, 2L).traverse_(fake.deliver) *> fake.drained
            _       <- fake.deliver(3L) *> fake.drained *> fake.revoke *> IO.sleep(1.second)
            stalled <- fake.count("unassign")
            _       <- consumer.records.take(1).compile.drain *> fake.until(_.contains("unassign")).timeout(10.seconds)
          yield assertEquals(stalled, 0)

  test("a record whose topic or offset the backend reported invalid fails the stream as an invalid backend answer, before it is deserialized"):
    // Deserializing through an effect of its own, which the consumer cannot read a poll at once with, and failing on every record.
    val effectful = Deserializer.instance[IO, String]((topic, headers, read) => Deserializer.utf8[IO].deserialize(topic, headers, read))
    val failing   = Serde.long[IO].deserializer.map(_.toString)
    val each      = List(consumerSettings, reading(effectful, effectful), reading(Deserializer.utf8[IO], failing))
    // With fencing, a record of a partition the consumer was never assigned is dropped before it is decoded, so the bad name is read without it.
    each.flatMap(settings => List(("events", -5L, settings), ("not a topic", 0L, settings.withoutAssignmentFencing))).traverse_ {
      (topic, offset, settings) =>
        FakeDriver().flatMap: fake =>
          new DriverClient[IO](fake).consumer(settings, topics).use: consumer =>
            for
              _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1) *> fake.deliver(topic, offset)
              outcome <- consumer.records.take(1).compile.lastOrError.timeout(10.seconds).attempt
            yield assert(outcome.left.exists(_.isInstanceOf[KafkaException.InvalidBackendResponse]), s"$topic at $offset: $outcome")
    }

  test("a record its deserializers cannot read fails the stream alike whether they have an effect or not, as one that throws does"):
    val long      = Serde.long[IO].deserializer.map(_.toString)
    val effectful = Deserializer.instance[IO, String]((topic, headers, read) => long.deserialize(topic, headers, read))
    val throwing  = Deserializer.utf8[IO].map[String](_ => throw new IllegalStateException("bad"))
    val held      = "a long is 8 bytes, but a record of topic 'events' held 1"
    List(long -> held, effectful -> held, throwing -> "bad").traverse_ { (value, expected) =>
      FakeDriver().flatMap: fake =>
        new DriverClient[IO](fake).consumer(reading(Deserializer.utf8[IO], value), topics).use: consumer =>
          for
            _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1) *> fake.deliver(0L)
            outcome <- consumer.records.take(1).compile.lastOrError.timeout(10.seconds).attempt
          yield assertEquals(outcome.void.leftMap(_.getMessage), Left(expected))
    }

  test("records polled but not yet handed out when the consumer seeks are not handed out after the seek, as no record fetched before it is"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).consumer(consumerSettings, topics).use: consumer =>
        for
          _ <- fake.assign *> fake.until(_.count(_ == "assign") == 1)
          // Polled into the consumer's queue, where nothing reads it until after the seek.
          _     <- fake.deliver(0L) *> fake.drained *> IO.sleep(100.millis)
          _     <- consumer.seek(eventsZero, Offset.from(10L).toOption.get) *> fake.deliver(10L)
          first <- consumer.records.take(1).compile.lastOrError.timeout(10.seconds)
        yield assertEquals(first.record.offset.value, 10L)

  test("an offset read under a revoked assignment cannot be recorded in a transaction, and one read after reassignment can"):
    FakeDriver().flatMap: fake =>
      transactional(fake, consumerSettings): (producer, consumer) =>
        for
          _            <- fake.assign *> fake.until(_.count(_ == "assign") == 1)
          earlier      <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _            <- fake.revoke *> fake.until(_.contains("unassign"))
          revoked      <- recorded(producer, earlier)
          _            <- fake.assign *> fake.until(_.count(_ == "assign") == 2)
          later        <- fake.deliver(1L) *> consumer.records.take(1).compile.lastOrError
          stillRevoked <- recorded(producer, earlier)
          current      <- recorded(producer, later)
          sent         <- fake.count("send")
        yield
          assert(illegalGeneration(revoked), s"an offset from a revoked assignment should be rejected, got $revoked")
          assert(illegalGeneration(stillRevoked), s"reassigning the partition should not revive an earlier offset, got $stillRevoked")
          assertEquals(current, Right(()))
          assertEquals(sent, 1, "only the offset read under the current assignment should reach the client")

  test("offsets read in one poll under the leases of two partitions are each recorded under their own, so revoking one leaves the other's"):
    val other = LeaseKey("events", 1)
    FakeDriver().flatMap: fake =>
      transactional(fake, consumerSettings): (producer, consumer) =>
        for
          _       <- fake.assign(List(partition, other)) *> fake.until(_.count(_ == "assign") == 1)
          read    <- fake.deliverTogether(List(0 -> 0L, 1 -> 0L)) *> consumer.records.chunks.take(1).compile.lastOrError
          _       <- fake.revoke(List(other)) *> fake.until(_.contains("unassign"))
          outcome <- read.traverse(recorded(producer, _))
        yield
          assertEquals(read.map(_.record.topicPartition.partition.value).toList, List(0, 1), "both records should come in one poll")
          assertEquals(outcome.head, Some(Right(())))
          assert(outcome.last.exists(illegalGeneration), s"an offset of the revoked partition should be rejected, got ${outcome.last}")

  test("with assignment fencing off, an offset read under a revoked assignment is still recorded, as it was before fencing"):
    FakeDriver().flatMap: fake =>
      transactional(fake, consumerSettings.withoutAssignmentFencing): (producer, consumer) =>
        for
          _       <- fake.assign *> fake.until(_.contains("assign"))
          earlier <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _       <- fake.revoke *> fake.until(_.contains("unassign"))
          stale   <- recorded(producer, earlier)
          sent    <- fake.count("send")
        yield
          assertEquals(stale, Right(()))
          assertEquals(sent, 1)

  test("a plain commit of an offset read under a revoked assignment is refused before it reaches the client"):
    FakeDriver().flatMap: fake =>
      consuming(fake): consumer =>
        for
          _         <- fake.assign *> fake.until(_.count(_ == "assign") == 1)
          earlier   <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _         <- fake.revoke *> fake.until(_.contains("unassign"))
          revoked   <- earlier.offset.commit.attempt
          _         <- fake.assign *> fake.until(_.count(_ == "assign") == 2)
          later     <- fake.deliver(1L) *> consumer.records.take(1).compile.lastOrError
          current   <- later.offset.commit.attempt
          committed <- fake.count("commit")
        yield
          assert(illegalGeneration(revoked), s"a plain commit from a revoked assignment should be refused, got $revoked")
          assertEquals(current, Right(()))
          assertEquals(committed, 1, "only the offset read under the current assignment should reach the client")

  test("a rebalance raised after one the client failed to apply is still applied as the consumer is released"):
    FakeDriver().flatMap: fake =>
      consuming(fake)(_ => fake.unappliable *> IO.sleep(200.millis) *> fake.revoke *> IO.sleep(200.millis)).attempt *> fake.calls
    .map(calls => assert(calls.contains("unassign"), calls))

  test("with fencing, a record read before its partition was revoked is not handed out after, since no commit of it could be taken"):
    FakeDriver().flatMap: fake =>
      consuming(fake): consumer =>
        for
          _     <- fake.assign *> fake.until(_.contains("assign"))
          _     <- fake.deliver(0L) *> IO.sleep(200.millis)
          _     <- fake.revoke *> fake.until(_.contains("unassign"))
          stale <- consumer.records.take(1).compile.last.timeout(500.millis).attempt
          _     <- fake.assign *> fake.until(_.count(_ == "assign") == 2)
          fresh <- fake.deliver(1L) *> consumer.records.take(1).compile.lastOrError.map(_.record.offset.value)
        yield
          assert(stale.isLeft, s"a record read under the revoked assignment was handed out: $stale")
          assertEquals(fresh, 1L)

  test("a revocation waits for a plain commit the client has not reported yet"):
    FakeDriver(holdCommits = true).flatMap: fake =>
      consuming(fake): consumer =>
        for
          _          <- fake.assign *> fake.until(_.contains("assign"))
          record     <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          committing <- record.offset.commit.attempt.start
          _          <- fake.until(_.contains("commit"))
          _          <- fake.revoke *> IO.sleep(200.millis)
          early      <- fake.calls.map(_.contains("unassign"))
          _          <- fake.release
          reported   <- committing.joinWithNever
          _          <- fake.until(_.contains("unassign"))
        yield
          assert(!early, "the partition was unassigned while its commit had not been reported")
          assertEquals(reported, Right(()))

  test("a revocation waits for a transaction recording one of its offsets before it unassigns"):
    FakeDriver(holdOffsets = true).flatMap: fake =>
      transactional(fake, consumerSettings): (producer, consumer) =>
        for
          _         <- fake.assign *> fake.until(_.contains("assign"))
          held      <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          recording <- recorded(producer, held).start
          _         <- fake.until(_.contains("send"))
          _         <- fake.revoke *> IO.sleep(200.millis)
          early     <- fake.calls.map(_.contains("unassign"))
          _         <- fake.release
          outcome   <- recording.joinWithNever
          _         <- fake.until(_.contains("unassign"))
        yield
          assert(!early, "the partition was unassigned while a transaction was still recording its offset")
          assertEquals(outcome, Right(()))

  test("a rebalance that clears the assignment waits for a transaction recording one of its offsets, as a lost assignment does"):
    FakeDriver(holdOffsets = true).flatMap: fake =>
      transactional(fake, consumerSettings): (producer, consumer) =>
        for
          _         <- fake.assign *> fake.until(_.contains("assign"))
          held      <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          recording <- recorded(producer, held).start
          _         <- fake.until(_.contains("send"))
          _         <- fake.resynchronise *> IO.sleep(200.millis)
          early     <- fake.calls.map(_.contains("resynchronise"))
          _         <- fake.release
          _         <- recording.joinWithNever
          _         <- fake.until(_.contains("resynchronise"))
        yield assert(!early, "the assignment was cleared while a transaction was still recording its offset")

  test("a partition revoked and assigned again while no one looked shows its later number, though the partitions assigned are the same"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).consumer(consumerSettings, topics).use: consumer =>
        for
          gate    <- Deferred[IO, Unit]
          seen    <- Ref[IO].of(Vector.empty[Map[TopicPartition, Long]])
          looking <-
            consumer.assignmentReports.map(report => report.assigned.map(partition => partition -> report.lease(partition)).toMap)
              .evalMap(numbers => seen.update(_ :+ numbers) *> gate.get.whenA(numbers.nonEmpty)).compile.drain.start
          _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1) *> IO.sleep(100.millis)
          _       <- fake.revoke *> fake.assign *> fake.until(_.count(_ == "assign") == 2) *> IO.sleep(100.millis)
          _       <- gate.complete(()) *> IO.sleep(200.millis)
          numbers <- seen.get
          _       <- looking.cancel
        yield assertEquals(numbers.filter(_.nonEmpty).map(_.values.toList), Vector(List(1L), List(2L)))

  test("a report taken after a revocation knows the assignment it revoked, so it ends the stream that assignment opened and no later one"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).consumer(consumerSettings, topics).use: consumer =>
        for
          seen    <- Ref[IO].of(Vector.empty[AssignmentReport])
          looking <- consumer.assignmentReports.evalMap(report => seen.update(_ :+ report)).compile.drain.start
          _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1) *> IO.sleep(100.millis)
          _       <- fake.revoke *> fake.until(_.contains("unassign")) *> IO.sleep(100.millis)
          reports <- seen.get
          _       <- looking.cancel
        yield assertEquals(reports.map(report => (report.assigned.size, report.leases.values.toList)), Vector((0, Nil), (1, List(1L)), (0, List(1L))))

  test("a partition is reported revoked until the rebalance that assigns it again is applied"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).consumer(consumerSettings, topics).use: consumer =>
        for
          _        <- fake.assign *> consumer.assignmentChanges.find(_.nonEmpty).compile.drain
          released <- Deferred[IO, Unit]
          // As the Java consumer does under the eager protocol: the next assignment is raised with the revocation.
          _       <- fake.holdNextAssignment(released) *> fake.revoke *> fake.assign
          between <- consumer.assignmentChanges.find(_.isEmpty).compile.last.timeout(5.seconds).attempt
          during  <- consumer.assignment
          _       <- released.complete(())
          after   <- consumer.assignmentChanges.find(_.nonEmpty).compile.lastOrError.timeout(5.seconds)
          now     <- consumer.assignment
        yield
          assertEquals(between, Right(Some(Set.empty[TopicPartition])), "the partition was reported assigned before its assignment was leased")
          assertEquals(during, Set.empty[TopicPartition])
          assertEquals(after, Set(eventsZero))
          assertEquals(now, Set(eventsZero))

  test("a record polled as soon as its partition's assignment is applied is handed out only once the assignment reports the partition"):
    FakeDriver(assignedRecord = Some(0L)).flatMap: fake =>
      new DriverClient[IO](fake).consumer(consumerSettings, topics).use: consumer =>
        (fake.assign *> consumer.records.take(1).compile.lastOrError *> consumer.assignment).map(assertEquals(_, Set(eventsZero)))

  test("a record from a poll a revocation interrupted is not handed out, and the next, read under the new assignment, is and can be recorded"):
    FakeDriver().flatMap: fake =>
      transactional(fake, consumerSettings): (producer, consumer) =>
        for
          _     <- fake.assign *> fake.until(_.contains("assign"))
          _     <- fake.duringNextPoll(fake.revoke *> fake.assign *> IO.sleep(100.millis) *> fake.deliver(0L))
          _     <- fake.until(_.count(_ == "assign") == 2)
          after <- fake.deliver(1L) *> consumer.records.take(1).compile.lastOrError
          made  <- recorded(producer, after)
        yield
          assertEquals(after.record.offset.value, 1L)
          assertEquals(made, Right(()))

  test("a group handle from one client is recorded by a transactional producer from another"):
    FakeDriver().flatMap: fake =>
      (new DriverClient[IO](fake).transactionalProducer(transactionalSettings), new DriverClient[IO](fake).consumer(consumerSettings, topics)).tupled
        .use: (producer, consumer) =>
          for
            _       <- fake.assign *> fake.until(_.contains("assign"))
            record  <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
            outcome <- recorded(producer, record)
          yield assertEquals(outcome, Right(()))
        .timeout(10.seconds)

  test("a rebalance taken from the driver is applied even when the consumer is released while taking it"):
    for
      fake  <- FakeDriver()
      taken <- Deferred[IO, Unit]
      _     <-
        new DriverClient[IO](fake).consumer(consumerSettings, topics).use: _ =>
          // The fake pauses once it has taken a rebalance, and the consumer is released during that pause.
          fake.assign *> fake.until(_.contains("assign")) *> fake.pauseNextTake(taken) *> fake.revoke *> taken.get
        .timeout(10.seconds)
      calls <- fake.calls
    yield assert(calls.contains("unassign"), s"the revocation was taken from the driver but never applied: $calls")

  test("a commit refused because the group is gone, as the broker answers its only member once it is removed, says the member is unknown"):
    val gone = new KafkaException.BackendFailure("Broker: The group id does not exist", Some(ErrorCode.GroupIdNotFound), Some(false))
    FakeDriver(offsetCommitFailure = Some(gone)).flatMap: fake =>
      consuming(fake): consumer =>
        for
          _      <- fake.assign *> fake.until(_.contains("assign"))
          record <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          commit <- record.offset.commit.attempt
        yield
          val code = commit.left.toOption.collect { case failure: KafkaException.BackendFailure => failure.code }.flatten
          assertEquals(code, Some(ErrorCode.UnknownMemberId), commit)

  test("with rebalance-safe commits, a revocation waits for the records handed out to be committed, with their partition paused meanwhile"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(10.seconds)): consumer =>
        for
          _      <- fake.assign *> fake.until(_.contains("assign"))
          record <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _      <- fake.revoke *> fake.until(_.contains("pause")) *> IO.sleep(200.millis)
          early  <- fake.calls.map(_.contains("unassign"))
          _      <- record.offset.commit *> fake.until(_.contains("unassign"))
          calls  <- fake.calls
        yield
          assert(!early, "the partition was unassigned while a record handed out of it was uncommitted")
          assertEquals(handOverCalls(calls), Vector("pause", "commit", "resume", "unassign"))

  test("with rebalance-safe commits, a record of a partition being revoked that was not handed out yet is dropped"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(10.seconds)): consumer =>
        for
          _       <- fake.assign *> fake.until(_.contains("assign"))
          record  <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _       <- fake.deliver(1L) *> fake.drained
          _       <- fake.revoke *> fake.until(_.contains("pause"))
          dropped <- consumer.records.take(1).compile.lastOrError.timeout(300.millis).attempt
          _       <- record.offset.commit *> fake.until(_.contains("unassign"))
        yield assert(dropped.left.exists(_.isInstanceOf[java.util.concurrent.TimeoutException]), s"a record was handed out: $dropped")

  test("with rebalance-safe commits, a record read before a revocation is not handed out once the group assigns its partition again"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(10.seconds)): consumer =>
        for
          _      <- fake.assign *> fake.until(_.contains("assign"))
          record <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _      <- fake.deliver(1L) *> fake.drained
          _      <- fake.revoke *> fake.until(_.contains("pause")) *> record.offset.commit *> fake.until(_.contains("unassign"))
          // The partition starts again at its committed offset, so the new assignment reads the record again.
          _     <- fake.assign *> fake.until(_.count(_ == "assign") == 2)
          after <- fake.deliver(1L) *> fake.deliver(2L) *> consumer.records.take(2).compile.toList
        yield assertEquals(after.map(_.record.offset.value), List(1L, 2L))

  test("with rebalance-safe commits, records a partition's stream dropped for a seek are not waited for, as the application never had them"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(10.seconds, RebalanceSafeCommits.AtLimit.Fail)): consumer =>
        for
          opened  <- Deferred[IO, PartitionRecords[IO, String, String]]
          routing <- consumer.partitionedRecords(100).evalMap(opened.complete(_)).compile.drain.start
          _       <- fake.assign *> fake.until(_.count(_ == "assign") == 1)
          _       <- (0L until 5L).toList.traverse_(fake.deliver) *> fake.drained *> IO.sleep(100.millis)
          _       <- opened.get *> consumer.seek(eventsZero, Offset.from(10L).toOption.get)
          waited  <- (fake.revoke *> fake.until(_.contains("unassign"))).timed.map(_._1).timeout(5.seconds).attempt
          _       <- routing.cancel
        yield assert(waited.exists(_ < 2.seconds), s"the revocation waited for records never handed out: $waited")

  test("with rebalance-safe commits, a revocation goes ahead at its limit and the consumer carries on"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(300.millis)): consumer =>
        for
          _     <- fake.assign *> fake.until(_.contains("assign"))
          _     <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _     <- fake.revoke *> fake.until(_.contains("unassign"))
          _     <- fake.assign *> fake.until(_.count(_ == "assign") == 2)
          after <- fake.deliver(1L) *> consumer.records.take(1).compile.lastOrError.attempt
          calls <- fake.calls
        yield
          assertEquals(after.map(_.record.offset.value), Right(1L))
          assertEquals(handOverCalls(calls), Vector("pause", "resume", "unassign"))

  test("with rebalance-safe commits set to fail, a revocation at its limit fails the record stream"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(300.millis, RebalanceSafeCommits.AtLimit.Fail)): consumer =>
        for
          _       <- fake.assign *> fake.until(_.contains("assign"))
          _       <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _       <- fake.revoke *> fake.until(_.contains("unassign"))
          outcome <- consumer.records.compile.drain.attempt
        yield assertEquals(uncommittedRevocation(outcome), Some(Set(TopicPartition(events, Partition.from(0).toOption.get))))

  test("with rebalance-safe commits, a lost partition is let go at once"):
    FakeDriver().flatMap: fake =>
      consuming(fake, safe(5.seconds, RebalanceSafeCommits.AtLimit.Fail)): consumer =>
        for
          _     <- fake.assign *> fake.until(_.contains("assign"))
          _     <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          let   <- (fake.lose *> fake.until(_.contains("unassign"))).timed
          _     <- fake.assign *> fake.until(_.count(_ == "assign") == 2)
          after <- fake.deliver(1L) *> consumer.records.take(1).compile.lastOrError.attempt
          calls <- fake.calls
        yield
          assert(let._1 < 1.second, s"the lost partition was let go after ${let._1}")
          assertEquals(after.map(_.record.offset.value), Right(1L))
          assertEquals(handOverCalls(calls), Vector("unassign"))

  test("with rebalance-safe commits, a revocation waits for a transaction that records the offsets handed out to commit"):
    FakeDriver().flatMap: fake =>
      transactional(fake, safe(10.seconds)): (producer, consumer) =>
        for
          _       <- fake.assign *> fake.until(_.contains("assign"))
          record  <- fake.deliver(0L) *> consumer.records.take(1).compile.lastOrError
          _       <- fake.revoke *> fake.until(_.contains("pause"))
          aborted <-
            producer.transactionally(_.commitOffsets(CommittableOffsetBatch.empty[IO].updated(record.offset)) *> IO.raiseError(new Exception)).attempt
          _       <- IO.sleep(200.millis)
          early   <- fake.calls.map(_.contains("unassign"))
          outcome <- recorded(producer, record)
          _       <- fake.until(_.contains("unassign"))
        yield
          assert(aborted.isLeft)
          assert(!early, "an aborted transaction let the revocation go ahead")
          assertEquals(outcome, Right(()))

  test("starting offsets start each assigned partition where the application says, before it is assigned"):
    FakeDriver().flatMap: fake =>
      Ref.of[IO, List[Set[TopicPartition]]](Nil).flatMap: asked =>
        val settings = starting(1.second)(partitions => asked.update(_ :+ partitions).as(partitions.map(_ -> startAt(7L, Some(3))).toMap))
        consuming(fake, settings)(_ => fake.assign *> fake.until(_.contains("assign")) *> (fake.calls, asked.get).tupled).map: (calls, questions) =>
          assertEquals(questions, List(Set(eventsZero)))
          assertEquals(calls.filter(call => call.startsWith("start") || call == "assign"), Vector("start events-0 at 7 in epoch 3", "assign"))

  test("a partition the starting offsets answer nothing for starts where it would, and one they were not asked for is left alone"):
    FakeDriver().flatMap: fake =>
      val elsewhere = TopicPartition(Topic.from("elsewhere").toOption.get, Partition.from(0).toOption.get)
      consuming(fake, starting(1.second)(_ => IO.pure(Map(elsewhere -> startAt(7L))))): _ =>
        fake.assign *> fake.until(_.contains("assign")) *> fake.calls.map(calls => assertEquals(calls.filter(_.startsWith("start")), Vector.empty))

  test("starting offsets that fail fail the record stream, and the partition is still assigned"):
    FakeDriver().flatMap: fake =>
      val failure = new Exception("no offsets")
      consuming(fake, starting(1.second)(_ => IO.raiseError(failure))): consumer =>
        fake.assign *> fake.until(_.contains("assign")) *> consumer.records.compile.drain.attempt.map(outcome => assertEquals(outcome, Left(failure)))

  test("starting offsets that pass their limit fail the record stream as timed out"):
    FakeDriver().flatMap: fake =>
      consuming(fake, starting(200.millis)(_ => IO.never)): consumer =>
        fake.assign *> fake.until(_.contains("assign")) *> consumer.records.compile.drain.attempt.map:
          case Left(timedOut: KafkaException.StartingOffsetsTimedOut) =>
            assertEquals(timedOut.topicPartitions, Set(eventsZero))
            assertEquals(timedOut.limit, 200.millis)
          case other => fail(s"expected the starting offsets to time out, got $other")

  test("partitions named directly start where the starting offsets say, and their failure fails creating the consumer"):
    FakeDriver().flatMap: fake =>
      val named   = Selection.Partitions(NonEmptySet.one(eventsZero))
      val failure = new Exception("no offsets")
      val client  = new DriverClient[IO](fake)
      for
        _      <- client.consumer(starting(1.second)(partitions => IO.pure(partitions.map(_ -> startAt(4L)).toMap)), named).use_
        calls  <- fake.calls
        failed <- client.consumer(starting(1.second)(_ => IO.raiseError(failure)), named).use_.attempt
      yield
        assertEquals(calls.filter(call => call.startsWith("start") || call == "assign"), Vector("start events-0 at 4 in epoch -1", "assign"))
        assertEquals(failed, Left(failure))

  test(
    "a group's offsets leave out partitions without one, and named partitions answer None for them, whether the backend says so or leaves them out"
  ):
    val committed = OffsetAndMetadata(Offset.from(5L).toOption.get, None, "kept")
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use: admin =>
        (admin.listConsumerGroupOffsets(group), admin.listConsumerGroupOffsets(group, NonEmptySet.of(eventsAt(0), eventsAt(1), eventsAt(2)))).tupled
    .map: (all, named) =>
      assertEquals(all, Map(eventsAt(0) -> committed))
      assertEquals(named, NonEmptyMap.of(eventsAt(0) -> Some(committed), eventsAt(1) -> None, eventsAt(2) -> None))

  test("an administration call the backend answers for a different number of items than asked fails as an invalid response"):
    val offset = OffsetAndMetadata(Offset.from(1L).toOption.get)
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use: admin =>
        (
          admin.alterConsumerGroupOffsets(group, NonEmptyMap.one(eventsAt(0), offset)),
          admin.alterConsumerGroupOffsets(group, NonEmptyMap.of(eventsAt(0) -> offset, eventsAt(1) -> offset)).attempt
        ).tupled
    .map: (one, two) =>
      assertEquals(one, NonEmptyMap.one(eventsAt(0), Right(())))
      assert(two.left.exists(_.isInstanceOf[KafkaException.InvalidBackendResponse]), s"a short answer should be refused, got $two")

  test("offsets the backend answers for a different number of partitions than asked fail as an invalid response"):
    def invalid(outcome: Either[Throwable, ?]) = outcome.left.exists(_.isInstanceOf[KafkaException.InvalidBackendResponse])
    FakeDriver().flatMap: fake =>
      val client = new DriverClient[IO](fake)
      val named  = Selection.Partitions(NonEmptySet.one(eventsZero))
      (
        client.consumer(consumerSettings, topics).use(_.committed(Set(eventsZero))).attempt,
        client.consumer(consumerSettings, topics).use(_.offsetsForTimes(Map(eventsZero -> Timestamp.fromEpochMillis(0L)))).attempt,
        client.consumer(consumerSettings, named).use_.attempt
      ).tupled.timeout(10.seconds)
    .map: (committed, searched, started) =>
      assert(invalid(committed), committed)
      assert(invalid(searched), searched)
      assert(invalid(started), started)

  test("a topic's partitions are never empty: one the backend knows none for is unknown, and a listing with such a topic is an invalid response"):
    FakeDriver().flatMap: fake =>
      consuming(fake): consumer =>
        (consumer.partitionsFor(events), consumer.partitionsFor(Topic.from("missing").toOption.get).attempt, consumer.listTopics.attempt).tupled
    .map: (known, missing, listed) =>
      assertEquals(known, NonEmptySet.one(Partition.from(0).toOption.get))
      assert(
        missing.left.exists:
          case failure: KafkaException.BackendFailure => failure.code.contains(ErrorCode.UnknownTopicOrPartition)
          case _                                      => false
        ,
        s"a topic without partitions should be unknown, got $missing"
      )
      assert(
        listed.left.exists(_.isInstanceOf[KafkaException.InvalidBackendResponse]),
        s"a listed topic without partitions should be refused, got $listed"
      )

  private def failure(retriable: Boolean, fatal: Boolean, abortRequired: Boolean) =
    new KafkaException.BackendFailure("commit failed", None, Some(retriable), Some(fatal), Some(abortRequired))

  /** Two transactions in a row on one producer, the first failing to commit as `failures` say, with the calls each made. */
  private def twoTransactions(failures: Throwable*): IO[(Either[Throwable, Unit], Either[Throwable, Unit], Vector[String])] =
    FakeDriver(commitFailures = failures.toList).flatMap: fake =>
      new DriverClient[IO](fake).transactionalProducer(transactionalSettings).use: producer =>
        (producer.transactionally(_ => IO.unit).attempt, producer.transactionally(_ => IO.unit).attempt).tupled
      .flatMap((first, second) => fake.calls.map(calls => (first, second, calls.filter(_.endsWith("Transaction")))))

  // The fake gives every topic two partitions. It serves partition 1 of "slow" from its third lookup and never serves partition 1 of "never", knows
  // "late" from its third description, describes "growing" with one partition until its third description, and refuses to describe "forbidden".
  test("creating topics completes once every partition is served, asking again only about the partitions not yet served"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use(_.createTopics(NonEmptySet.of(newTopic("slow"), newTopic("events")))) *> fake.calls
    .map: calls =>
      assertEquals(
        calls,
        Vector(
          "createTopics events,slow",
          "describeTopics events,slow",
          "latestOffsets events-0,events-1,slow-0,slow-1",
          "latestOffsets slow-1",
          "latestOffsets slow-1"
        )
      )

  test("growing a topic completes once every partition is served, as creating one does"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use(_.createPartitions(named("slow"), 2)) *> fake.calls
    .map: calls =>
      assertEquals(
        calls,
        Vector("createPartitions slow 2", "describeTopics slow", "latestOffsets slow-0,slow-1", "latestOffsets slow-1", "latestOffsets slow-1")
      )

  test("growing a topic describes it again until it has the partitions asked for, as it can be described without the new ones for a moment"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use(_.createPartitions(named("growing"), 2)) *> fake.calls
    .map: calls =>
      assertEquals(
        calls,
        Vector(
          "createPartitions growing 2",
          "describeTopics growing",
          "describeTopics growing",
          "describeTopics growing",
          "latestOffsets growing-0,growing-1"
        )
      )

  test("awaiting a topic the cluster does not know yet describes it again until it does, as a new topic can be unknown for a moment"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use(_.awaitTopics(NonEmptySet.one(named("late")))) *> fake.calls
    .map: calls =>
      assertEquals(calls, Vector("describeTopics late", "describeTopics late", "describeTopics late", "latestOffsets late-0,late-1"))

  test("partitions not served within the request timeout fail creating as the topics not served, with the leader's refusal as the cause"):
    val waited =
      FakeDriver().flatMap: fake =>
        new DriverClient[IO](fake).admin(client).use: admin =>
          (IO.monotonic, admin.createTopics(NonEmptySet.one(newTopic("never"))).attempt, IO.monotonic).tupled
    TestControl.executeEmbed(waited.timeout(10.minutes)).map: (started, outcome, ended) =>
      assertEquals(notServed(outcome), Some(Set(named("never")) -> Some(ErrorCode.NotLeaderOrFollower)))
      assert(ended - started > 29.seconds && ended - started <= 30.seconds, s"gave up after ${(ended - started).toMillis} ms")

  test("a refusal waiting cannot outlast, such as no permission to describe the topic, fails creating at once as the topics not served"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).admin(client).use(_.createTopics(NonEmptySet.one(newTopic("forbidden"))).attempt).product(fake.calls)
    .map: (outcome, calls) =>
      assertEquals(notServed(outcome), Some(Set(named("forbidden")) -> Some(ErrorCode.TopicAuthorizationFailed)))
      assertEquals(calls, Vector("createTopics forbidden", "describeTopics forbidden"))

  test("a transaction cancelled while it begins is aborted once it has begun"):
    (Deferred[IO, Unit], Deferred[IO, Unit]).tupled.flatMap: (began, release) =>
      FakeDriver(beginGate = Some((began, release))).flatMap: fake =>
        new DriverClient[IO](fake).transactionalProducer(transactionalSettings).use: producer =>
          producer.transactionally(_ => IO.unit).start.flatMap: fiber =>
            began.get *> fiber.cancel.start.flatMap(cancelling => IO.sleep(50.millis) *> release.complete(()) *> cancelling.join) *> fiber.join
        .flatMap(outcome => fake.calls.map(calls => (outcome, calls.filter(_.endsWith("Transaction")))))
      .map: (outcome, calls) =>
        assert(outcome.isCanceled, outcome)
        assertEquals(calls, Vector("beginTransaction", "abortTransaction"))

  test("a commit that fails as the transaction must be aborted is aborted, so the producer begins the next transaction"):
    val abortable = failure(retriable = false, fatal = false, abortRequired = true)
    twoTransactions(abortable).map: (first, second, calls) =>
      assertEquals(first, Left(abortable))
      assertEquals(second, Right(()))
      assertEquals(calls, Vector("beginTransaction", "commitTransaction", "abortTransaction", "beginTransaction", "commitTransaction"))

  test("a commit that fails for any other reason it names no remedy for is aborted too"):
    val refused = failure(retriable = false, fatal = false, abortRequired = false)
    twoTransactions(refused).map: (first, second, calls) =>
      assertEquals((first, second), (Left(refused), Right(())))
      assertEquals(calls.count(_ == "abortTransaction"), 1)

  test("a commit that timed out, which may still be completing, is tried once more and never aborted"):
    val timedOut = failure(retriable = true, fatal = false, abortRequired = false)
    twoTransactions(timedOut).map: (first, _, calls) =>
      assertEquals(first, Right(()))
      assertEquals(calls.take(3), Vector("beginTransaction", "commitTransaction", "commitTransaction"))
    *> twoTransactions(timedOut, timedOut).map: (first, second, calls) =>
      assertEquals(first, Left(timedOut))
      // The commit is left for the clients to finish, which refuse to begin another until it is asked for again.
      assertEquals(second, Right(()))
      assertEquals(
        calls,
        Vector("beginTransaction", "commitTransaction", "commitTransaction", "commitTransaction", "beginTransaction", "commitTransaction")
      )

  test("a commit the client says to ask for again is tried once more and never aborted, whatever its code says"):
    val refused = failure(retriable = false, fatal = false, abortRequired = false)
    twoTransactions(CommitToRetry(refused), CommitToRetry(refused)).map: (first, second, calls) =>
      assertEquals(first, Left(refused))
      assertEquals(second, Right(()))
      assert(!calls.contains("abortTransaction"), calls)
      assertEquals(calls.take(3), Vector("beginTransaction", "commitTransaction", "commitTransaction"))

  test("an abort that fails, after the transaction failed or was cancelled, is asked for again before the next transaction begins"):
    val boom                                                                     = new RuntimeException("boom")
    val timedOut                                                                 = failure(retriable = true, fatal = false, abortRequired = false)
    def after(first: KafkaTransactionalProducer[IO, String, String] => IO[Unit]) =
      FakeDriver(abortFailures = List(timedOut)).flatMap: fake =>
        new DriverClient[IO](fake).transactionalProducer(transactionalSettings).use: producer =>
          first(producer) *> producer.transactionally(_ => IO.unit).attempt
        .flatMap(second => fake.calls.map(calls => (second, calls.filter(_.endsWith("Transaction")))))
    val expected = Vector("beginTransaction", "abortTransaction", "abortTransaction", "beginTransaction", "commitTransaction")
    after(producer => producer.transactionally(_ => IO.raiseError[Unit](boom)).attempt.void).map: (second, calls) =>
      assertEquals(second, Right(()))
      assertEquals(calls, expected)
    *> after(producer => producer.transactionally(_ => IO.never[Unit]).timeoutTo(100.millis, IO.unit)).map: (second, calls) =>
      assertEquals(second, Right(()))
      assertEquals(calls, expected)

  test("a commit that fails fatally is neither tried again nor aborted, since the producer can do nothing more"):
    val fenced = failure(retriable = false, fatal = true, abortRequired = false)
    twoTransactions(fenced).map: (first, _, calls) =>
      assertEquals(first, Left(fenced))
      assertEquals(calls.take(2), Vector("beginTransaction", "commitTransaction"))
      assert(!calls.contains("abortTransaction"), calls)

  test("a producer asked about a topic the broker is still creating waits for it"):
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings).use(_.partitionsFor(Topic.from("creating").toOption.get)).timeout(10.seconds)
        .product(fake.count("metadata"))
    .map: (partitions, lookups) =>
      assertEquals(partitions, NonEmptySet.one(Partition.from(0).toOption.get))
      assertEquals(lookups, 3)

  test("a producer waits for a topic being created no longer than its client's metadata refresh interval"):
    val quick = client.withMetadataRefreshInterval(1.milli).toOption.get
    FakeDriver().flatMap: fake =>
      new DriverClient[IO](fake).producer(producerSettings.withClient(quick).toOption.get).use(_.partitionsFor(Topic.from("creating").toOption.get))
        .attempt.timeout(10.seconds).product(fake.count("metadata"))
    .map: (outcome, lookups) =>
      assert(
        outcome.left
          .exists { case failure: KafkaException.BackendFailure => failure.code.contains(ErrorCode.UnknownTopicOrPartition); case _ => false },
        outcome
      )
      assert(lookups < 3, lookups)

  private val group = ConsumerGroup.from("fake").toOption.get

  private def reading[K, V](key: Deserializer[IO, K], value: Deserializer[IO, V]) = ConsumerSettings.from(client, group, key, value).toOption.get

  private val eventsZero = TopicPartition(events, Partition.from(0).toOption.get)

  private def eventsAt(partition: Int): TopicPartition = TopicPartition(events, Partition.from(partition).toOption.get)

  private def named(name: String): Topic = Topic.from(name).toOption.get

  private def newTopic(name: String): NewTopic = NewTopic.from(named(name), 2, 1).toOption.get

  /** The topics a wait failed for, with the code of the failure that ended it, where it failed as the topics not served. */
  private def notServed(outcome: Either[Throwable, Unit]): Option[(Set[Topic], Option[ErrorCode])] =
    outcome.left.toOption.collect:
      case failure: KafkaException.TopicsNotServed => failure.topics -> Option(failure.getCause).collect {
          case cause: KafkaException.BackendFailure => cause.code
        }.flatten

  private def startAt(offset: Long, epoch: Option[Int] = None): StartingOffset =
    StartingOffset(Offset.from(offset).toOption.get, epoch.map(LeaderEpoch.from(_).toOption.get))

  private def starting(limit: FiniteDuration)(offsets: Set[TopicPartition] => IO[Map[TopicPartition, StartingOffset]]) =
    consumerSettings.withStartingOffsets(limit)(offsets).toOption.get

  private val topics = Selection.Topics(NonEmptySet.one(events))

  private def consuming[A](fake: FakeDriver, settings: ConsumerSettings[IO, String, String] = consumerSettings)(
      use: KafkaConsumer[IO, String, String] => IO[A]
  ): IO[A] = new DriverClient[IO](fake).consumer(settings, topics).use(use).timeout(10.seconds)

  private def safe(limit: FiniteDuration, atLimit: RebalanceSafeCommits.AtLimit = RebalanceSafeCommits.AtLimit.Proceed) =
    consumerSettings.withRebalanceSafeCommits(limit, atLimit).toOption.get

  private def handOverCalls(calls: Vector[String]): Vector[String] = calls.filter(Set("pause", "commit", "resume", "unassign"))

  private def uncommittedRevocation(outcome: Either[Throwable, ?]): Option[Set[TopicPartition]] =
    outcome.left.toOption.collect { case failure: KafkaException.UncommittedRevocation => failure.topicPartitions }

  private def transactional[A](fake: FakeDriver, settings: ConsumerSettings[IO, String, String])(
      use: (KafkaTransactionalProducer[IO, String, String], KafkaConsumer[IO, String, String]) => IO[A]
  ): IO[A] =
    val client = new DriverClient[IO](fake)
    (client.transactionalProducer(transactionalSettings), client.consumer(settings, topics)).tupled.use(use.tupled).timeout(10.seconds)

  private def recorded(producer: KafkaTransactionalProducer[IO, String, String], value: CommittableConsumerRecord[IO, String, String]) =
    producer.transactionally(_.commitOffsets(CommittableOffsetBatch.empty[IO].updated(value.offset))).attempt

  private def illegalGeneration(outcome: Either[Throwable, Unit]): Boolean =
    outcome.left.exists:
      case failure: KafkaException.BackendFailure => failure.code.contains(ErrorCode.IllegalGeneration)
      case _                                      => false

  /** A driver for one eager-protocol consumer and one transactional producer, recording each call that reaches it. */
  private final case class FakeGroupMetadata(consumer: String) extends GroupHandle

  private final class FakeDriver(
      batches: Ref[IO, Map[Int, Vector[EncodedRecord]]],
      flushed: Ref[IO, Set[Int]],
      log: Ref[IO, Vector[String]],
      queued: Ref[IO, List[List[PolledRecord]]],
      pendingRebalances: Ref[IO, List[Rebalance[Int]]],
      inPoll: Ref[IO, Option[IO[Unit]]],
      holds: Ref[IO, List[Deferred[IO, Unit]]],
      pauseTake: Ref[IO, Option[Deferred[IO, Unit]]],
      servings: Ref[IO, Int],
      servingTakes: FiniteDuration,
      holdCommits: Boolean,
      holdOffsets: Boolean,
      commitFailures: Ref[IO, List[Throwable]],
      beginGate: Option[(Deferred[IO, Unit], Deferred[IO, Unit])],
      abortFailures: Ref[IO, List[Throwable]],
      offsetCommitFailure: Option[Throwable],
      assignGate: Ref[IO, Option[Deferred[IO, Unit]]],
      assignedRecord: Option[Long]
  ) extends KafkaDriver[IO]:
    type Client        = String
    type Batch         = Int
    type Event         = Int
    type GroupMetadata = FakeGroupMetadata

    val calls: IO[Vector[String]] = log.get

    /** Every record enqueued so far. */
    val enqueued: IO[Vector[EncodedRecord]] = batches.get.map(_.values.toVector.flatten)

    def count(call: String): IO[Int] = calls.map(_.count(_ == call))

    def until(condition: Vector[String] => Boolean): IO[Unit] =
      calls.map(condition).flatMap(done => if done then IO.unit else IO.sleep(5.millis) *> until(condition))

    def assign: IO[Unit] = assign(List(partition))

    def assign(partitions: List[LeaseKey]): IO[Unit] = pendingRebalances.update(_ :+ Rebalance(1, 1, partitions))

    def revoke: IO[Unit] = revoke(List(partition))

    def revoke(partitions: List[LeaseKey]): IO[Unit] = pendingRebalances.update(_ :+ Rebalance(0, 0, partitions))

    def lose: IO[Unit] = pendingRebalances.update(_ :+ Rebalance(2, 2, List(partition)))

    /** Raises a rebalance of another kind, which librdkafka raises to clear the assignment and resynchronise. */
    def resynchronise: IO[Unit] = pendingRebalances.update(_ :+ Rebalance(3, 3, Nil))

    /** Holds the next assignment the client takes before it leases the partitions, until `released` completes. */
    def holdNextAssignment(released: Deferred[IO, Unit]): IO[Unit] = assignGate.set(Some(released))

    /** Raises an assignment the client fails to apply. */
    def unappliable: IO[Unit] = pendingRebalances.update(_ :+ Rebalance(9, 1, List(partition)))

    /** Completes once every delivered record has been polled. */
    def drained: IO[Unit] = queued.get.map(_.isEmpty).flatMap(done => if done then IO.unit else IO.sleep(5.millis) *> drained)

    def deliver(offset: Long): IO[Unit] = deliver("events", offset)

    /** Delivers a record of `topic`, which need not be a valid name, as a backend could answer, in a poll of its own. */
    def deliver(topic: String, offset: Long): IO[Unit] = queued.update(_ :+ List(polledRecord(topic, 0, offset)))

    /** Delivers a record of each partition of `events` at each offset, all in one poll. */
    def deliverTogether(records: List[(Int, Long)]): IO[Unit] =
      queued.update(_ :+ records.map((partition, offset) => polledRecord("events", partition, offset)))

    private def polledRecord(topic: String, partition: Int, offset: Long): PolledRecord =
      PolledRecord(topic, partition, offset, Some(0L), 1, 0, Some(Chunk.array("k".getBytes)), Some(Chunk.array("v".getBytes)), Headers.empty)

    /** Runs `action` inside the next poll, before that poll returns. */
    def duringNextPoll(action: IO[Unit]): IO[Unit] = inPoll.set(Some(action))

    /** Lets every held commit or offset recording finish. */
    def release: IO[Unit] = holds.getAndSet(Nil).flatMap(_.traverse_(_.complete(())))

    private def record(call: String): IO[Unit] = log.update(_ :+ call)

    private def held(hold: Boolean): IO[Unit] = if hold then Deferred[IO, Unit].flatTap(gate => holds.update(_ :+ gate)).flatMap(_.get) else IO.unit

    private def unused[A](call: String): IO[A] = IO.raiseError(new UnsupportedOperationException(s"$call is not part of the fake"))

    override val deliveriesShareQueue: Boolean = true

    override def producer(
        bootstrapServers: String,
        clientId: Option[String],
        properties: Map[String, String],
        enqueueTimeoutMillis: Int
    ): IO[Client] = IO.pure("producer")

    override def destroyProducer(producer: Client, timeoutMillis: Int): IO[Unit] = IO.unit

    override def consumer(
        bootstrapServers: String,
        clientId: Option[String],
        groupId: String,
        autoOffsetReset: String,
        properties: Map[String, String],
        reportEnds: Boolean,
        maxPollRecords: Int
    ) = IO.pure("consumer")

    override def destroyConsumer(consumer: Client): IO[Unit] = IO.unit

    override def admin(bootstrapServers: String, clientId: Option[String], properties: Map[String, String]): IO[Client] = IO.pure("admin")

    override def destroyAdmin(admin: Client): IO[Unit] = IO.unit

    override def batch(capacity: Int): IO[Batch] = batches.modify(held => (held.updated(held.size, Vector.empty), held.size))

    override def freeBatch(batch: Batch): IO[Unit] = IO.unit

    override def enqueue(producer: Client, batch: Batch, records: NonEmptyList[EncodedRecord]): IO[Enqueued] =
      def from(rest: List[EncodedRecord], taken: Int): IO[Enqueued] =
        rest match
          case Nil                                         => IO.pure(Enqueued(taken, gaveUp = false))
          case record :: _ if valueOf(record) == "refused" => IO.raiseError(refused)
          case record :: next                              =>
            val held = batches.update(held => held.updated(batch, held(batch) :+ record))
            if valueOf(record) == "given up" then held.as(Enqueued(taken + 1, gaveUp = true))
            else hasRoom(record).ifM(held *> from(next, taken + 1), IO.pure(Enqueued(taken, gaveUp = false)))
      from(records.toList, 0)

    private def hasRoom(record: EncodedRecord): IO[Boolean] =
      valueOf(record) match
        case "crowded"           => servings.get.map(_ >= 2)
        case "never"             => IO.pure(false)
        case s"room at $seconds" => IO.monotonic.map(_ >= seconds.toInt.seconds)
        case _                   => IO.pure(true)

    override def serveDeliveries(producer: Client, timeoutMillis: Int): IO[Unit] = servings.update(_ + 1) *> IO.sleep(servingTakes)

    /** Takes a moment, then sends every batch enqueued so far. */
    override def flush(producer: Client, timeoutMillis: Int): IO[Unit] =
      log.update(_ :+ "flush") *> IO.sleep(20.millis) *> batches.get.flatMap(held => flushed.update(_ ++ held.keySet))

    override def awaitDeliveries(batch: Batch, timeoutMillis: Int): IO[Int] = unused("awaitDeliveries")

    override def pending(batch: Batch): IO[Int] =
      (batches.get, flushed.get)
        .mapN((held, sent) => held(batch).count(record => valueOf(record) == "stuck" || valueOf(record) == "slow" && !sent(batch)))

    override def deliveries(producer: Client, batch: Batch): IO[Vector[Either[KafkaException, Delivery]]] =
      batches.get.map(
        _(batch).zipWithIndex.map: (record, index) =>
          valueOf(record) match
            case "lost"     => Left(lost)
            case "given up" => Left(givenUp)
            case _          => Right(Delivery(0, index.toLong, -1L))
      )

    private def valueOf(record: EncodedRecord): String = record.value.fold("")(value => new String(value.toArray))

    override def initTransactions(producer: Client, timeoutMillis: Int): IO[Unit] = IO.unit

    /** Begins, as the backends do, without heeding a cancellation; where gated, it says it began and waits to be let go. */
    override def beginTransaction(producer: Client): IO[Unit] =
      IO.uncancelable(_ => record("beginTransaction") *> beginGate.traverse_((began, release) => began.complete(()) *> release.get))

    override def commitTransaction(producer: Client, timeoutMillis: Int): IO[Unit] =
      record("commitTransaction") *> commitFailures.modify(failures => (failures.drop(1), failures.headOption)).flatMap(_.traverse_(IO.raiseError))

    override def abortTransaction(producer: Client, timeoutMillis: Int): IO[Unit] =
      record("abortTransaction") *> abortFailures.modify(failures => (failures.drop(1), failures.headOption)).flatMap(_.traverse_(IO.raiseError))

    override def sendOffsets(
        producer: Client,
        metadata: GroupMetadata,
        offsets: Vector[(TopicPartition, OffsetAndMetadata)],
        timeoutMillis: Int
    ): IO[Unit] = record("send") *> held(holdOffsets)

    override def groupMetadata(consumer: Client): IO[GroupMetadata] = IO.pure(FakeGroupMetadata(consumer))

    override def groupMetadataFor(group: ConsumerGroup, generation: Int, memberId: String): IO[GroupMetadata] = IO.pure(FakeGroupMetadata(memberId))

    override def destroyGroupMetadata(metadata: GroupMetadata): IO[Unit] = IO.unit

    override def asGroupMetadata(handle: GroupHandle): Option[GroupMetadata] =
      handle match
        case metadata: FakeGroupMetadata => Some(metadata)
        case _                           => None

    override def assign(consumer: Client, partitions: Vector[TopicPartition], starts: Vector[StartAt]): IO[Unit] =
      starts.traverse_(started) *> record("assign")

    override def subscribe(consumer: Client, topics: NonEmptyList[String]): IO[Unit] = IO.unit

    override def poll(consumer: Client, timeoutMillis: Int, maxRecords: Int): IO[Polled] =
      inPoll.getAndSet(None).flatMap(_.sequence_) *> queued.modify {
        case head :: tail => (tail, head)
        case Nil          => (Nil, Nil)
      }.flatMap(polled => if polled.isEmpty then IO.sleep(5.millis).as(Polled.empty) else IO.pure(Polled.records(polled)))

    override def takeRebalances(consumer: Client): IO[List[Rebalance[Event]]] =
      pendingRebalances.getAndSet(Nil).flatTap: rebalances =>
        if rebalances.isEmpty then IO.unit else pauseTake.getAndSet(None).flatMap(_.traverse_(signal => signal.complete(()) *> IO.sleep(200.millis)))

    /** Makes the next take that finds a rebalance signal `taken`, then pause before it returns. */
    def pauseNextTake(taken: Deferred[IO, Unit]): IO[Unit] = pauseTake.set(Some(taken))

    override def applyRebalance(consumer: Client, event: Event, starts: Vector[StartAt]): IO[Unit] =
      if event == 9 then IO.raiseError(new RuntimeException("cannot apply"))
      else
        starts.traverse_(started) *> record(if event == 1 then "assign" else if event == 3 then "resynchronise" else "unassign") *>
          // As the Java consumer returns the records its listener held back once the listener returns, before applying is done.
          (if event == 1 then assignedRecord.traverse_(offset => deliver(offset) *> IO.sleep(100.millis)) else IO.unit)

    private def started(start: StartAt): IO[Unit] =
      record(s"start ${start.partition.topic.value}-${start.partition.partition.value} at ${start.offset} in epoch ${start.leaderEpoch}")

    // The client asks this as it leases an assignment, so a held assignment waits here.
    override def cooperative(consumer: Client): IO[Boolean] = assignGate.getAndSet(None).flatMap(_.traverse_(_.get)).as(false)

    override def commit(consumer: Client, offsets: Vector[(TopicPartition, OffsetAndMetadata)], timeoutMillis: Int): IO[Unit] =
      record("commit") *> held(holdCommits) *> offsetCommitFailure.traverse_(IO.raiseError)

    override def pause(consumer: Client, partitions: Vector[TopicPartition]): IO[Unit] = record("pause")

    override def resume(consumer: Client, partitions: Vector[TopicPartition]): IO[Unit] = record("resume")

    // Answers for one partition fewer than asked, as no backend should.
    override def committed(consumer: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): IO[Vector[StoredOffset]] =
      IO.pure(partitions.drop(1).map(_ => StoredOffset(1L, -1, "")))

    override def watermarks(consumer: Client, partition: TopicPartition, timeoutMillis: Int): IO[(Long, Long)] = unused("watermarks")

    override def offsetsForTimes(consumer: Client, searches: Vector[(TopicPartition, Timestamp)], timeoutMillis: Int): IO[Vector[Long]] =
      IO.pure(searches.drop(1).map(_ => 1L))

    override def positions(consumer: Client, partitions: Vector[TopicPartition]): IO[Vector[Long]] = unused("positions")

    override def seek(consumer: Client, partition: TopicPartition, offset: Long, timeoutMillis: Int): IO[Unit] = record("seek")

    /** Knows `events` with one partition, and lists `bare` without any, which no Kafka cluster answers. `creating` has its partition from the third
      * lookup on, as a topic the broker creates when asked about does.
      */
    override def metadata(client: Client, topic: Option[String], timeoutMillis: Int): IO[Vector[(String, Vector[Int])]] =
      record("metadata") *> count("metadata").map: lookups =>
        topic.fold(Vector("events" -> Vector(0), "bare" -> Vector.empty)): name =>
          Vector(name -> (if name == "events" || (name == "creating" && lookups >= 3) then Vector(0) else Vector.empty))

    override def createTopics(admin: Client, topics: Vector[NewTopic], timeoutMillis: Int): IO[Unit] =
      log.update(_ :+ s"createTopics ${topics.map(_.topic.value).mkString(",")}")

    override def deleteTopics(admin: Client, topics: Vector[Topic], timeoutMillis: Int): IO[Unit] = unused("deleteTopics")

    override def createPartitions(admin: Client, topic: Topic, count: Int, timeoutMillis: Int): IO[Unit] =
      log.update(_ :+ s"createPartitions ${topic.value} $count")

    override def deleteRecords(
        admin: Client,
        cuts: Vector[(TopicPartition, Offset)],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, Offset]]] = unused("deleteRecords")

    override def latestOffsets(admin: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): IO[Vector[Either[KafkaException, Offset]]] =
      log.update(_ :+ s"latestOffsets ${partitions.map(_.show).mkString(",")}") *> calls.map(_.count(_.startsWith("latestOffsets"))).map: lookups =>
        partitions.map: topicPartition =>
          val leaderless =
            topicPartition.partition.value == 1 && (topicPartition.topic.value == "never" || (topicPartition.topic.value == "slow" && lookups < 3))
          if leaderless then Left(new KafkaException.BackendFailure("not the leader", Some(ErrorCode.NotLeaderOrFollower), Some(true)))
          else Right(Offset.from(0L).toOption.get)

    override def describeCluster(admin: Client, timeoutMillis: Int): IO[ClusterDescription] = unused("describeCluster")

    override def describeTopics(admin: Client, topics: Vector[Topic], timeoutMillis: Int): IO[Vector[Either[KafkaException, TopicDescription]]] =
      log.update(_ :+ s"describeTopics ${topics.map(_.value).mkString(",")}") *> count(s"describeTopics ${topics.map(_.value).mkString(",")}").map:
        described =>
          topics.map: topic =>
            if topic.value == "forbidden" then
              Left(new KafkaException.BackendFailure("not authorized", Some(ErrorCode.TopicAuthorizationFailed), Some(false)))
            else if topic.value == "late" && described < 3 then
              Left(new KafkaException.BackendFailure("unknown", Some(ErrorCode.UnknownTopicOrPartition), Some(false)))
            else if topic.value == "growing" && described < 3 then
              Right(TopicDescription(TopicId("AAAAAAAAAAAAAAAAAAAAAQ"), internal = false, NonEmptyMap.of(served(0))))
            else Right(TopicDescription(TopicId("AAAAAAAAAAAAAAAAAAAAAQ"), internal = false, NonEmptyMap.of(served(0), served(1))))

    private def served(partition: Int): (Partition, PartitionDescription) =
      val broker = BrokerId.from(1).toOption.get
      Partition.from(partition).toOption.get -> PartitionDescription(Some(broker), NonEmptyList.one(broker), List(broker))

    override def describeTopicConfigs(
        admin: Client,
        topics: Vector[Topic],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, TopicConfiguration]]] = unused("describeTopicConfigs")

    override def alterTopicConfigs(
        admin: Client,
        changes: Vector[(Topic, NonEmptyList[(String, ConfigurationChange)])],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, Unit]]] = unused("alterTopicConfigs")

    override def electPreferredLeaders(
        admin: Client,
        partitions: Vector[TopicPartition],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, Unit]]] = unused("electPreferredLeaders")

    override def listGroups(admin: Client, timeoutMillis: Int): IO[Vector[(ConsumerGroup, ConsumerGroupState)]] = unused("listGroups")

    override def describeGroups(
        admin: Client,
        groups: Vector[ConsumerGroup],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, ConsumerGroupDescription]]] = unused("describeGroups")

    override def groupOffsets(
        admin: Client,
        group: ConsumerGroup,
        partitions: Option[Vector[TopicPartition]],
        timeoutMillis: Int
    ): IO[Vector[(TopicPartition, StoredOffset)]] =
      // Partition 0 holds offset 5, partition 1 has none, and any other partition is left out of the answer.
      val answers = Vector(eventsAt(0) -> StoredOffset(5L, -1, "kept"), eventsAt(1) -> StoredOffset(-1L, -1, ""))
      IO.pure(partitions.fold(answers)(requested => answers.filter((partition, _) => requested.contains(partition))))

    override def alterGroupOffsets(
        admin: Client,
        group: ConsumerGroup,
        offsets: Vector[(TopicPartition, OffsetAndMetadata)],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, Unit]]] = IO.pure(Vector(Right(()))) // one answer, however many offsets it is given

    override def deleteGroupOffsets(
        admin: Client,
        group: ConsumerGroup,
        partitions: Vector[TopicPartition],
        timeoutMillis: Int
    ): IO[Vector[Either[KafkaException, Unit]]] = unused("deleteGroupOffsets")

    override def deleteGroups(admin: Client, groups: Vector[ConsumerGroup], timeoutMillis: Int): IO[Vector[Either[KafkaException, Unit]]] =
      unused("deleteGroups")

  private object FakeDriver:
    def apply(
        holdCommits: Boolean = false,
        holdOffsets: Boolean = false,
        servingTakes: FiniteDuration = 5.millis,
        commitFailures: List[Throwable] = Nil,
        beginGate: Option[(Deferred[IO, Unit], Deferred[IO, Unit])] = None,
        abortFailures: List[Throwable] = Nil,
        offsetCommitFailure: Option[Throwable] = None,
        assignedRecord: Option[Long] = None
    ): IO[FakeDriver] =
      (
        Ref.of[IO, Map[Int, Vector[EncodedRecord]]](Map.empty),
        Ref.of[IO, Set[Int]](Set.empty),
        Ref.of[IO, Vector[String]](Vector.empty),
        Ref.of[IO, List[List[PolledRecord]]](Nil),
        Ref.of[IO, List[Rebalance[Int]]](Nil),
        Ref.of[IO, Option[IO[Unit]]](None),
        Ref.of[IO, List[Deferred[IO, Unit]]](Nil),
        Ref.of[IO, Option[Deferred[IO, Unit]]](None),
        Ref.of[IO, Int](0),
        Ref.of[IO, List[Throwable]](commitFailures),
        Ref.of[IO, List[Throwable]](abortFailures),
        Ref.of[IO, Option[Deferred[IO, Unit]]](None)
      ).mapN((batches, flushed, log, queued, rebalances, inPoll, holds, pauseTake, servings, failures, aborts, assignGate) =>
        new FakeDriver(
          batches,
          flushed,
          log,
          queued,
          rebalances,
          inPoll,
          holds,
          pauseTake,
          servings,
          servingTakes,
          holdCommits,
          holdOffsets,
          failures,
          beginGate,
          aborts,
          offsetCommitFailure,
          assignGate,
          assignedRecord
        )
      )
