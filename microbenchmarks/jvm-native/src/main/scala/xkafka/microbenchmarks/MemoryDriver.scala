package xkafka
package microbenchmarks

import scala.concurrent.duration.*

import cats.data.NonEmptyList
import cats.effect.{IO, Ref}
import cats.effect.std.Queue
import xkafka.internal.driver.*

/** A driver whose producer delivers every record as soon as it is enqueued, and whose consumer reads the polls `polls` holds, waiting for one as long
  * as a poll may, with its deliveries reported on one queue for all of a producer's batches, as librdkafka reports them, or on each batch's own, as
  * the Java client does. It does nothing else a benchmark of the record path does not ask of it.
  */
final class MemoryDriver(polls: Queue[IO, List[PolledRecord]], batches: Ref[IO, (Int, Map[Int, Int])], shared: Boolean) extends KafkaDriver[IO]:
  type Client        = String
  type Batch         = Int
  type Event         = Unit
  type GroupMetadata = MemoryDriver.Metadata

  private def unused[A](call: String): IO[A] = IO.raiseError(new UnsupportedOperationException(s"$call is not part of the benchmark's driver"))

  override val deliveriesShareQueue: Boolean = shared

  override def producer(bootstrapServers: String, clientId: Option[String], properties: Map[String, String], enqueueTimeoutMillis: Int): IO[Client] =
    IO.pure("producer")
  override def destroyProducer(producer: Client, timeoutMillis: Int): IO[Unit] = IO.unit
  override def consumer(
      bootstrapServers: String,
      clientId: Option[String],
      groupId: String,
      autoOffsetReset: String,
      properties: Map[String, String],
      reportEnds: Boolean,
      maxPollRecords: Int
  ): IO[Client]                                                                                                       = IO.pure("consumer")
  override def destroyConsumer(consumer: Client): IO[Unit]                                                            = IO.unit
  override def admin(bootstrapServers: String, clientId: Option[String], properties: Map[String, String]): IO[Client] = unused("admin")
  override def destroyAdmin(admin: Client): IO[Unit]                                                                  = IO.unit

  // Each batch is a number, with how many records it holds.
  override def batch(capacity: Int): IO[Batch]   = batches.modify((next, held) => ((next + 1, held.updated(next, 0)), next))
  override def freeBatch(batch: Batch): IO[Unit] = batches.update((next, held) => (next, held - batch))
  override def enqueue(producer: Client, batch: Batch, records: NonEmptyList[EncodedRecord]): IO[Enqueued] =
    batches.update((next, held) => (next, held.updated(batch, held.getOrElse(batch, 0) + records.size))).as(Enqueued(records.size, gaveUp = false))
  override def serveDeliveries(producer: Client, timeoutMillis: Int): IO[Unit]                          = IO.unit
  override def flush(producer: Client, timeoutMillis: Int): IO[Unit]                                    = IO.unit
  override def awaitDeliveries(batch: Batch, timeoutMillis: Int): IO[Int]                               = IO.pure(0)
  override def pending(batch: Batch): IO[Int]                                                           = IO.pure(0)
  override def deliveries(producer: Client, batch: Batch): IO[Vector[Either[KafkaException, Delivery]]] =
    batches.get.map((_, held) => Vector.tabulate(held.getOrElse(batch, 0))(n => Right(Delivery(0, n.toLong, -1L))))

  override def initTransactions(producer: Client, timeoutMillis: Int): IO[Unit]  = unused("initTransactions")
  override def beginTransaction(producer: Client): IO[Unit]                      = unused("beginTransaction")
  override def commitTransaction(producer: Client, timeoutMillis: Int): IO[Unit] = unused("commitTransaction")
  override def abortTransaction(producer: Client, timeoutMillis: Int): IO[Unit]  = unused("abortTransaction")
  override def sendOffsets(
      producer: Client,
      metadata: GroupMetadata,
      offsets: Vector[(TopicPartition, OffsetAndMetadata)],
      timeoutMillis: Int
  ): IO[Unit]                                                                                               = unused("sendOffsets")
  override def groupMetadata(consumer: Client): IO[GroupMetadata]                                           = unused("groupMetadata")
  override def groupMetadataFor(group: ConsumerGroup, generation: Int, memberId: String): IO[GroupMetadata] = unused("groupMetadataFor")
  override def destroyGroupMetadata(metadata: GroupMetadata): IO[Unit]                                      = IO.unit
  override def asGroupMetadata(handle: GroupHandle): Option[GroupMetadata]                                  = None

  override def assign(consumer: Client, partitions: Vector[TopicPartition], starts: Vector[StartAt]): IO[Unit] = IO.unit
  override def subscribe(consumer: Client, topics: NonEmptyList[String]): IO[Unit]                             = unused("subscribe")
  override def poll(consumer: Client, timeoutMillis: Int, maxRecords: Int): IO[Polled]                         =
    polls.take.timeoutTo(timeoutMillis.millis, IO.pure(Nil)).map(Polled.records)
  override def takeRebalances(consumer: Client): IO[List[Rebalance[Event]]]                                                 = IO.pure(Nil)
  override def applyRebalance(consumer: Client, event: Event, starts: Vector[StartAt]): IO[Unit]                            = unused("applyRebalance")
  override def cooperative(consumer: Client): IO[Boolean]                                                                   = IO.pure(false)
  override def commit(consumer: Client, offsets: Vector[(TopicPartition, OffsetAndMetadata)], timeoutMillis: Int): IO[Unit] = IO.unit
  override def pause(consumer: Client, partitions: Vector[TopicPartition]): IO[Unit]                                        = IO.unit
  override def resume(consumer: Client, partitions: Vector[TopicPartition]): IO[Unit]                                       = IO.unit
  // Nothing committed: every partition starts where the consumer's settings say.
  override def committed(consumer: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): IO[Vector[StoredOffset]] =
    IO.pure(partitions.map(_ => StoredOffset(-1L, -1, "")))
  override def watermarks(consumer: Client, partition: TopicPartition, timeoutMillis: Int): IO[(Long, Long)] = unused("watermarks")
  override def offsetsForTimes(consumer: Client, searches: Vector[(TopicPartition, Timestamp)], timeoutMillis: Int): IO[Vector[Long]] =
    unused("offsetsForTimes")
  override def positions(consumer: Client, partitions: Vector[TopicPartition]): IO[Vector[Long]]                      = unused("positions")
  override def seek(consumer: Client, partition: TopicPartition, offset: Long, timeoutMillis: Int): IO[Unit]          = unused("seek")
  override def metadata(client: Client, topic: Option[String], timeoutMillis: Int): IO[Vector[(String, Vector[Int])]] = unused("metadata")

  override def createTopics(admin: Client, topics: Vector[NewTopic], timeoutMillis: Int): IO[Unit]     = unused("createTopics")
  override def deleteTopics(admin: Client, topics: Vector[Topic], timeoutMillis: Int): IO[Unit]        = unused("deleteTopics")
  override def createPartitions(admin: Client, topic: Topic, count: Int, timeoutMillis: Int): IO[Unit] = unused("createPartitions")
  override def deleteRecords(admin: Client, cuts: Vector[(TopicPartition, Offset)], timeoutMillis: Int): IO[Vector[Either[KafkaException, Offset]]] =
    unused("deleteRecords")
  override def latestOffsets(admin: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): IO[Vector[Either[KafkaException, Offset]]] =
    unused("latestOffsets")
  override def describeCluster(admin: Client, timeoutMillis: Int): IO[ClusterDescription] = unused("describeCluster")
  override def describeTopics(admin: Client, topics: Vector[Topic], timeoutMillis: Int): IO[Vector[Either[KafkaException, TopicDescription]]] =
    unused("describeTopics")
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
  ): IO[Vector[Either[KafkaException, Unit]]]                                                                 = unused("electPreferredLeaders")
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
  ): IO[Vector[(TopicPartition, StoredOffset)]] = unused("groupOffsets")
  override def alterGroupOffsets(
      admin: Client,
      group: ConsumerGroup,
      offsets: Vector[(TopicPartition, OffsetAndMetadata)],
      timeoutMillis: Int
  ): IO[Vector[Either[KafkaException, Unit]]] = unused("alterGroupOffsets")
  override def deleteGroupOffsets(
      admin: Client,
      group: ConsumerGroup,
      partitions: Vector[TopicPartition],
      timeoutMillis: Int
  ): IO[Vector[Either[KafkaException, Unit]]] = unused("deleteGroupOffsets")
  override def deleteGroups(admin: Client, groups: Vector[ConsumerGroup], timeoutMillis: Int): IO[Vector[Either[KafkaException, Unit]]] =
    unused("deleteGroups")

object MemoryDriver:
  /** The group identity of a consumer, which the benchmarks never ask for. */
  final case class Metadata() extends GroupHandle

  /** A driver reading the polls `polls` holds, with deliveries on one shared queue if `shared`, else on each batch's own. */
  def apply(polls: Queue[IO, List[PolledRecord]], shared: Boolean): IO[MemoryDriver] =
    IO.ref((0, Map.empty[Int, Int])).map(new MemoryDriver(polls, _, shared))
