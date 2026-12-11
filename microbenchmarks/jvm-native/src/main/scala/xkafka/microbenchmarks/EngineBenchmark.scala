package xkafka
package microbenchmarks

import scala.concurrent.duration.*

import cats.data.NonEmptyList
import cats.effect.{IO, Resource}
import cats.effect.std.Queue
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import fs2.concurrent.{Signal, SignallingRef}
import microbench.*
import xkafka.internal.driver.{PolledRecord, StartAt}
import xkafka.internal.protocol.{OffsetCommitRequest, OffsetFetchRequest, StreamsGroup}
import xkafka.internal.streams.{Assignment, Engine, GroupMember, Member, MemberAction, MemberIdentity, TaskId, TaskOffsets, TaskStore}

/** The streams engine running one task of each of the end-to-end benchmark's topologies, reading polls of records from memory and writing to it, with
  * its stores in memory, committing every second as the end-to-end benchmark does: the time each record takes through the engine's loop, its task and
  * its commits, without a broker or a client. It needs a runtime to run on, which Scala.js has no way to wait for.
  */
@State(Scope.Thread) @BenchmarkMode(Array(Mode.AverageTime)) @OutputTimeUnit(java.util.concurrent.TimeUnit.NANOSECONDS)
class EngineBenchmark:
  @Param(Array("stateless", "counting", "windowed"))
  var topology: String = ""
  @Param(Array("100"))
  var valueBytes: Int = 0
  @Param(Array("1000"))
  var keys: Int = 0

  var polls: Queue[IO, List[PolledRecord]] = null
  var written: SignallingRef[IO, Long]     = null
  var release: IO[Unit]                    = IO.unit
  var keyBytes: Array[Chunk[Byte]]         = Array.empty
  var value: Chunk[Byte]                   = Chunk.empty
  var offset: Long                         = 0L

  @Setup
  def setup(): Unit =
    keyBytes = Array.tabulate(keys)(n => Chunk.array(s"key-$n".getBytes))
    value = Chunk.array(("x" * valueBytes).getBytes)
    offset = 0L
    val started =
      for
        queue   <- Queue.unbounded[IO, List[PolledRecord]]
        count   <- SignallingRef[IO].of(0L)
        member  <- EngineBenchmark.member
        running <-
          Engine.running(
            "bench",
            Topologies.of(topology),
            member,
            EngineBenchmark.plane(queue, count),
            None,
            commitInterval = 1.second,
            concurrency = 1,
            purgeInterval = 30.seconds,
            closeTimeout = 3.seconds,
            partitions = _ => IO.pure(1),
            open = TaskStore.memory[IO]
          ).allocated
        (streams, stop) = running
        fiber <- streams.run.start
      yield (queue, count, fiber.cancel *> stop)
    val (queue, count, stop) = started.unsafeRunSync()
    polls = queue
    written = count
    release = stop
    // A batch writing less measures less than it claims.
    val expected = Topologies.writesPerRecord(topology).toLong * Batch
    // Bounded, so that an engine writing fewer fails here instead of waiting for ever.
    val wrote = processed.timeout(30.seconds).unsafeRunSync()
    if wrote != expected then throw new IllegalStateException(s"a batch of the $topology topology wrote $wrote records, not $expected")

  @TearDown
  def tearDown(): Unit = release.unsafeRunSync()

  @Benchmark @OperationsPerInvocation(Batch)
  def batch(blackhole: Blackhole): Unit = blackhole.consume(processed.unsafeRunSync())

  /** Hands the engine a batch of records in polls of the size a consumer polls by default, waits until it has written what they make, and gives how
    * many records that was, changelogs included.
    */
  private def processed: IO[Long] =
    val polled =
      List.tabulate(Batch): n =>
        val at = offset + n
        // Each key in turn, a millisecond apart, so that counting in windows meets a window a second, at the same times in every batch.
        PolledRecord("in", 0, at, Some(n.toLong), 0, -1, Some(keyBytes(n % keyBytes.length)), Some(value), Headers.empty)
    offset += Batch
    written.get.flatMap: before =>
      polled.grouped(EngineBenchmark.PollRecords).toList.traverse_(polls.offer) *>
        written.waitUntil(_ >= before + Topologies.writesPerRecord(topology).toLong * Batch) *> written.get.map(_ - before)

object EngineBenchmark:
  /** The records a consumer's poll returns at most, by default. */
  val PollRecords: Int = ConsumerSettings.DefaultMaxPollRecords

  private val identity = MemberIdentity("bench", "member", "process", StreamsGroup.Topology(0, Nil), 300000, None, Nil, None)

  /** A member given the task of partition 0 at once and nothing else, whose group has committed nothing and takes every commit. */
  def member: IO[GroupMember[IO]] =
    SignallingRef[IO].of(Member(identity)).map: reported =>
      new GroupMember[IO]:
        def changes: Stream[IO, MemberAction] =
          Stream.emit(MemberAction.Assign(1, Assignment(Set(TaskId("0", 0)), Set.empty, Set.empty), 1)) ++ Stream.never[IO]
        def revoked(round: Long): IO[Unit]                                                                    = IO.unit
        def assigned(round: Long): IO[Unit]                                                                   = IO.unit
        def leave: IO[Unit]                                                                                   = IO.unit
        def abandon: IO[Unit]                                                                                 = IO.unit
        def epoch: IO[Int]                                                                                    = IO.pure(1)
        def reports: Signal[IO, Member]                                                                       = reported
        def offsetsFrom(read: IO[TaskOffsets]): IO[Unit]                                                      = IO.unit
        def commit(topics: List[OffsetCommitRequest.Topic], epoch: Int): IO[List[OffsetCommitRequest.Answer]] =
          IO.pure(topics.flatMap(topic => topic.partitions.map(partition => OffsetCommitRequest.Answer(topic.name, partition.index, 0))))
        def committed(topics: List[OffsetFetchRequest.Topic]): IO[OffsetFetchRequest.Answer] = IO.pure(OffsetFetchRequest.Answer(Nil, 0))

  /** Reads the polls `polls` holds, each waiting as long as a consumer's does for one, and counts in `written` what is written, delivered at once. */
  def plane(polls: Queue[IO, List[PolledRecord]], written: SignallingRef[IO, Long]): Engine.Plane[IO] =
    new Engine.Plane[IO]:
      def read(starts: Vector[StartAt]): IO[Unit] = IO.unit
      def poll: IO[List[PolledRecord]]            = polls.take.timeoutTo(Engine.PollMillis.millis, IO.pure(Nil))
      def restore(changelogs: Map[TopicPartition, String], from: Map[TopicPartition, Long], stores: Map[String, TaskStore[IO]]): IO[Unit] = IO.unit
      def follow(starts: Vector[StartAt]): IO[Unit]                                                                                       = IO.unit
      def followed: IO[List[PolledRecord]]                                                  = IO.sleep(Engine.PollMillis.millis).as(Nil)
      def ends(partitions: Vector[TopicPartition]): IO[Map[TopicPartition, Long]]           = IO.pure(Map.empty)
      def bounds(partitions: Vector[TopicPartition]): IO[Map[TopicPartition, (Long, Long)]] = IO.pure(Map.empty)
      def write(records: NonEmptyList[ProducerRecord[Option[Chunk[Byte]], Option[Chunk[Byte]]]]): IO[IO[Unit]] =
        written.update(_ + records.size).as(IO.unit)
      def purge(before: Map[TopicPartition, Offset]): IO[Unit] = IO.unit
