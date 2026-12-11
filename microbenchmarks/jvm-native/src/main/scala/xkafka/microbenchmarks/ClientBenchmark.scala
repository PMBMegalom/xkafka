package xkafka
package microbenchmarks

import scala.concurrent.duration.*

import cats.data.{NonEmptyList, NonEmptySet}
import cats.effect.IO
import cats.effect.std.Queue
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import fs2.Chunk
import fs2.concurrent.SignallingRef
import microbench.*
import xkafka.internal.driver.PolledRecord

/** A producer sending batches of text records as the end-to-end benchmark does, through a driver that delivers them at once, with its deliveries
  * reported as the Java client reports them, `own`, or as librdkafka does, `shared`: the time each record takes in the client, without a broker.
  */
@State(Scope.Thread) @BenchmarkMode(Array(Mode.AverageTime)) @OutputTimeUnit(java.util.concurrent.TimeUnit.NANOSECONDS)
class ProduceBenchmark:
  @Param(Array("own", "shared"))
  var deliveries: String = ""
  @Param(Array("100"))
  var valueBytes: Int = 0
  @Param(Array("1000"))
  var keys: Int = 0

  var producer: KafkaProducer[IO, String, String]           = null
  var release: IO[Unit]                                     = IO.unit
  var records: NonEmptyList[ProducerRecord[String, String]] = null

  @Setup
  def setup(): Unit =
    val utf8         = Serde.utf8[IO]
    val (made, stop) =
      (Queue.unbounded[IO, List[PolledRecord]].flatMap(MemoryDriver(_, deliveries == "shared")), IO.fromEither(ClientBenchmark.settings)).flatMapN(
        (driver, client) => DriverClient(driver).producer(ProducerSettings.from(client, utf8.serializer, utf8.serializer).toOption.get).allocated
      ).unsafeRunSync()
    producer = made
    release = stop
    val value = "x" * valueBytes
    records = NonEmptyList.fromListUnsafe(List.tabulate(Batch)(n => ProducerRecord(ClientBenchmark.out, s"key-${n % keys}", value)))
    val sent = producer.produce(records).flatten.timeout(30.seconds).unsafeRunSync().size
    if sent != Batch then throw new IllegalStateException(s"a batch produced $sent records, not $Batch")

  @TearDown
  def tearDown(): Unit = release.unsafeRunSync()

  @Benchmark @OperationsPerInvocation(Batch)
  def batch(blackhole: Blackhole): Unit = blackhole.consume(producer.produce(records).flatten.unsafeRunSync())

/** A consumer of a partition named directly, reading text records in polls of the size a consumer polls by default and counting them by chunk, as the
  * end-to-end benchmark does, from a driver holding the polls: the time each record takes in the client, without a broker.
  */
@State(Scope.Thread) @BenchmarkMode(Array(Mode.AverageTime)) @OutputTimeUnit(java.util.concurrent.TimeUnit.NANOSECONDS)
class ConsumeBenchmark:
  @Param(Array("100"))
  var valueBytes: Int = 0
  @Param(Array("1000"))
  var keys: Int = 0

  var polls: Queue[IO, List[PolledRecord]] = null
  var read: SignallingRef[IO, Long]        = null
  var release: IO[Unit]                    = IO.unit
  var keyBytes: Array[Chunk[Byte]]         = Array.empty
  var value: Chunk[Byte]                   = Chunk.empty
  var offset: Long                         = 0L

  @Setup
  def setup(): Unit =
    val utf8 = Serde.utf8[IO]
    keyBytes = Array.tabulate(keys)(n => Chunk.array(s"key-$n".getBytes))
    value = Chunk.array(("x" * valueBytes).getBytes)
    offset = 0L
    val started =
      for
        queue  <- Queue.unbounded[IO, List[PolledRecord]]
        count  <- SignallingRef[IO].of(0L)
        driver <- MemoryDriver(queue, shared = true)
        client <- IO.fromEither(ClientBenchmark.settings)
        group  <- IO.fromEither(ConsumerGroup.from("bench").leftMap(error => new IllegalArgumentException(error.toString)))
        settings = ConsumerSettings.from(client, group, utf8.deserializer, utf8.deserializer, AutoOffsetReset.Earliest).toOption.get
        (consumer, stop) <- DriverClient(driver).consumer(settings, Selection.Partitions(NonEmptySet.one(ClientBenchmark.in))).allocated
        reading          <- consumer.records.chunks.evalMap(chunk => count.update(_ + chunk.size)).compile.drain.start
      yield (queue, count, reading.cancel *> stop)
    val (queue, count, stop) = started.unsafeRunSync()
    polls = queue
    read = count
    release = stop
    // Bounded, so that a consumer reading fewer fails here instead of waiting for ever.
    val wrote = processed.timeout(30.seconds).unsafeRunSync()
    if wrote != Batch then throw new IllegalStateException(s"a batch read $wrote records, not $Batch")

  @TearDown
  def tearDown(): Unit = release.unsafeRunSync()

  @Benchmark @OperationsPerInvocation(Batch)
  def batch(blackhole: Blackhole): Unit = blackhole.consume(processed.unsafeRunSync())

  /** Hands the consumer a batch of records in polls of the default size, waits until it has read them, and gives how many it read. */
  private def processed: IO[Long] =
    val polled =
      List.tabulate(Batch): n =>
        PolledRecord("in", 0, offset + n, Some(n.toLong), 0, -1, Some(keyBytes(n % keyBytes.length)), Some(value), Headers.empty)
    offset += Batch
    read.get.flatMap: before =>
      polled.grouped(ConsumerSettings.DefaultMaxPollRecords).toList.traverse_(polls.offer) *> read.waitUntil(_ >= before + Batch) *>
        read.get.map(_ - before)

object ClientBenchmark:
  /** Settings naming a broker no benchmark reaches. */
  val settings: Either[Throwable, ClientSettings] =
    ClientSettings.from(NonEmptyList.one("localhost:9092")).toEither.leftMap(errors => new IllegalArgumentException(errors.toString))

  val in: TopicPartition = TopicPartition(Topic.from("in").toOption.get, Partition.from(0).toOption.get)
  val out: Topic         = Topic.from("out").toOption.get
