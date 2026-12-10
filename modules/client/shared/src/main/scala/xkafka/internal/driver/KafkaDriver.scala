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
package internal
package driver

import cats.data.NonEmptyList
import fs2.Chunk

/** The Kafka client each platform drives, in Scala types: librdkafka through the C shim on Scala.js and Scala Native, and the Java client on the JVM.
  *
  * Every call that can wait on the network returns once it has an answer, so a platform runs it where waiting blocks nothing else. A call that fails
  * raises a `KafkaException.BackendFailure` classified the same way on every platform. Handles are the platform's own and are valid until the
  * matching destroy.
  */
private[xkafka] trait KafkaDriver[F[_]]:
  /** A client of the driver: a producer, a consumer or an administration client. */
  type Client

  /** The delivery slots of one produced batch, owned until freed. */
  type Batch

  /** A rebalance the consumer received and has not applied yet. */
  type Event

  /** A consumer's group identity, owned until destroyed, which a transaction records offsets against. */
  type GroupMetadata <: GroupHandle

  /** Whether every batch's delivery reports arrive through one queue that has to be served, as librdkafka's do. The Java client reports each record
    * on its own thread as the broker acknowledges it.
    */
  def deliveriesShareQueue: Boolean

  /** `enqueueTimeoutMillis` is how long the client may wait for room for a record itself. librdkafka never waits, so only the Java client uses it. */
  def producer(bootstrapServers: String, clientId: Option[String], properties: Map[String, String], enqueueTimeoutMillis: Int): F[Client]

  /** Delivers what the producer already accepted for up to the timeout, then destroys it. */
  def destroyProducer(producer: Client, timeoutMillis: Int): F[Unit]

  /** With `reportEnds`, each poll also reports the partitions whose end it reached (see [[Polled]]). A poll returns at most `maxPollRecords` records,
    * which a backend that fixes it when the consumer is made takes from here, and one that takes it at each poll from [[poll]].
    */
  def consumer(
      bootstrapServers: String,
      clientId: Option[String],
      groupId: String,
      autoOffsetReset: String,
      properties: Map[String, String],
      reportEnds: Boolean,
      maxPollRecords: Int = KafkaDriver.DefaultMaxPollRecords
  ): F[Client]

  def destroyConsumer(consumer: Client): F[Unit]

  def admin(bootstrapServers: String, clientId: Option[String], properties: Map[String, String]): F[Client]

  def destroyAdmin(admin: Client): F[Unit]

  def batch(capacity: Int): F[Batch]

  def freeBatch(batch: Batch): F[Unit]

  /** Enqueues the records in order until the producer has no room for the next one. It fails at the first record the producer refuses for any other
    * reason; the records before it stay enqueued. Called again with the records it did not take, it goes on with the same batch, unless the client
    * gave up on one itself.
    */
  def enqueue(producer: Client, batch: Batch, records: NonEmptyList[EncodedRecord]): F[Enqueued]

  /** Serves the shared queue's delivery reports for up to the timeout. Called only where deliveries share a queue, by one fiber at a time, while
    * enqueues go on alongside it.
    */
  def serveDeliveries(producer: Client, timeoutMillis: Int): F[Unit]

  /** Sends what the producer holds without waiting out its linger, and returns once the records sent before the call are done or the timeout passes.
    * A backend whose wait can be cancelled may wait past the timeout. Where deliveries share a queue, it may serve their reports too.
    */
  def flush(producer: Client, timeoutMillis: Int): F[Unit]

  /** Waits up to the timeout for the batch's own delivery reports and answers how many are still outstanding. Called only where deliveries do not
    * share a queue.
    */
  def awaitDeliveries(batch: Batch, timeoutMillis: Int): F[Int]

  def pending(batch: Batch): F[Int]

  /** What each record of a fully reported batch was delivered as, or why it was not, in enqueue order. */
  def deliveries(producer: Client, batch: Batch): F[Vector[Either[KafkaException, Delivery]]]

  def initTransactions(producer: Client, timeoutMillis: Int): F[Unit]

  def beginTransaction(producer: Client): F[Unit]

  /** Commits the open transaction. A failure the client says to commit again after, whatever its code says, is raised as a [[CommitToRetry]]. */
  def commitTransaction(producer: Client, timeoutMillis: Int): F[Unit]

  def abortTransaction(producer: Client, timeoutMillis: Int): F[Unit]

  def sendOffsets(producer: Client, metadata: GroupMetadata, offsets: Vector[(TopicPartition, OffsetAndMetadata)], timeoutMillis: Int): F[Unit]

  def groupMetadata(consumer: Client): F[GroupMetadata]

  /** A group identity from its parts, for a member whose membership no consumer of the driver holds. Destroyed like a consumer's. */
  def groupMetadataFor(group: ConsumerGroup, generation: Int, memberId: String): F[GroupMetadata]

  def destroyGroupMetadata(metadata: GroupMetadata): F[Unit]

  /** The handle as group metadata of this platform, if it is one. Handles from every client on the platform qualify. */
  def asGroupMetadata(handle: GroupHandle): Option[GroupMetadata]

  /** Assigns `partitions`, each of `starts` starting at its offset and the rest where they would. */
  def assign(consumer: Client, partitions: Vector[TopicPartition], starts: Vector[StartAt]): F[Unit]

  /** Subscribes to topic names, or to one pattern, which starts with `^` as no topic name can. */
  def subscribe(consumer: Client, topics: NonEmptyList[String]): F[Unit]

  /** The records one poll returned, at most `maxRecords`, none when the timeout passed first, and the ends it reached for a consumer that reports
    * them. Give it the `maxPollRecords` the consumer was made with.
    */
  def poll(consumer: Client, timeoutMillis: Int, maxRecords: Int = KafkaDriver.DefaultMaxPollRecords): F[Polled]

  /** Every rebalance the consumer received since the last call, oldest first. */
  def takeRebalances(consumer: Client): F[List[Rebalance[Event]]]

  /** Applies a rebalance, and for an assignment starts each of `starts` at its offset and the rest where they would. */
  def applyRebalance(consumer: Client, event: Event, starts: Vector[StartAt]): F[Unit]

  def cooperative(consumer: Client): F[Boolean]

  def assignment(consumer: Client): F[Vector[(String, Int)]]

  def commit(consumer: Client, offsets: Vector[(TopicPartition, OffsetAndMetadata)], timeoutMillis: Int): F[Unit]

  def pause(consumer: Client, partitions: Vector[TopicPartition]): F[Unit]

  def resume(consumer: Client, partitions: Vector[TopicPartition]): F[Unit]

  /** What is committed for each partition, in request order. */
  def committed(consumer: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): F[Vector[StoredOffset]]

  /** The low and high watermarks of one partition. */
  def watermarks(consumer: Client, partition: TopicPartition, timeoutMillis: Int): F[(Long, Long)]

  /** The first offset at or after each timestamp in request order, negative where there is none. */
  def offsetsForTimes(consumer: Client, searches: Vector[(TopicPartition, Timestamp)], timeoutMillis: Int): F[Vector[Long]]

  /** The position of each partition in request order, negative where there is none. */
  def positions(consumer: Client, partitions: Vector[TopicPartition]): F[Vector[Long]]

  /** Moves to an offset, or to either end of the log for [[KafkaDriver.BeginningOffset]] and [[KafkaDriver.EndOffset]]. */
  def seek(consumer: Client, partition: TopicPartition, offset: Long, timeoutMillis: Int): F[Unit]

  /** Each topic's name and partitions, for one topic or for all of them. */
  def metadata(client: Client, topic: Option[String], timeoutMillis: Int): F[Vector[(String, Vector[Int])]]

  def createTopics(admin: Client, topics: Vector[NewTopic], timeoutMillis: Int): F[Unit]

  def deleteTopics(admin: Client, topics: Vector[Topic], timeoutMillis: Int): F[Unit]

  def createPartitions(admin: Client, topic: Topic, count: Int, timeoutMillis: Int): F[Unit]

  /** Each partition's new low watermark, or why it was not cut, in request order. */
  def deleteRecords(admin: Client, cuts: Vector[(TopicPartition, Offset)], timeoutMillis: Int): F[Vector[Either[KafkaException, Offset]]]

  /** Each partition's latest offset as its leader answers it, or why it did not, in request order. */
  def latestOffsets(admin: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): F[Vector[Either[KafkaException, Offset]]]

  /** The cluster's id, its brokers, and its controller. */
  def describeCluster(admin: Client, timeoutMillis: Int): F[ClusterDescription]

  /** Each topic's description, or why it was not described, in request order. */
  def describeTopics(admin: Client, topics: Vector[Topic], timeoutMillis: Int): F[Vector[Either[KafkaException, TopicDescription]]]

  /** Each topic's configuration, or why it was not described, in request order. */
  def describeTopicConfigs(admin: Client, topics: Vector[Topic], timeoutMillis: Int): F[Vector[Either[KafkaException, TopicConfiguration]]]

  /** Whether each topic's changes were made, in request order. */
  def alterTopicConfigs(
      admin: Client,
      changes: Vector[(Topic, NonEmptyList[(String, ConfigurationChange)])],
      timeoutMillis: Int
  ): F[Vector[Either[KafkaException, Unit]]]

  /** Whether each partition's preferred replica leads it now, in request order, with one that already led it answering `Right(())`. */
  def electPreferredLeaders(admin: Client, partitions: Vector[TopicPartition], timeoutMillis: Int): F[Vector[Either[KafkaException, Unit]]]

  /** Every consumer group the cluster knows, with its state. */
  def listGroups(admin: Client, timeoutMillis: Int): F[Vector[(ConsumerGroup, ConsumerGroupState)]]

  /** Each group's description, or why it was not described, in request order. */
  def describeGroups(admin: Client, groups: Vector[ConsumerGroup], timeoutMillis: Int): F[Vector[Either[KafkaException, ConsumerGroupDescription]]]

  /** What the group committed for these partitions, or for every partition it committed to where none are named. A partition it committed nothing for
    * answers with a negative offset.
    */
  def groupOffsets(
      admin: Client,
      group: ConsumerGroup,
      partitions: Option[Vector[TopicPartition]],
      timeoutMillis: Int
  ): F[Vector[(TopicPartition, StoredOffset)]]

  /** Whether each partition's offset was set, in request order. */
  def alterGroupOffsets(
      admin: Client,
      group: ConsumerGroup,
      offsets: Vector[(TopicPartition, OffsetAndMetadata)],
      timeoutMillis: Int
  ): F[Vector[Either[KafkaException, Unit]]]

  /** Whether each partition's offset was deleted, in request order. */
  def deleteGroupOffsets(
      admin: Client,
      group: ConsumerGroup,
      partitions: Vector[TopicPartition],
      timeoutMillis: Int
  ): F[Vector[Either[KafkaException, Unit]]]

  /** Whether each group was deleted, in request order. */
  def deleteGroups(admin: Client, groups: Vector[ConsumerGroup], timeoutMillis: Int): F[Vector[Either[KafkaException, Unit]]]

private[xkafka] object KafkaDriver:
  /** What a consumer takes at most in a poll where nothing sets it: the Java client's default `max.poll.records`. */
  val DefaultMaxPollRecords: Int = ConsumerSettings.DefaultMaxPollRecords

  /** The offset `seek` reads as the beginning of a partition's log. */
  val BeginningOffset: Long = -2L

  /** The offset `seek` reads as the end of a partition's log. */
  val EndOffset: Long = -1L

/** A record ready for the producer, serialized. */
private[xkafka] final case class EncodedRecord(
    topic: Topic,
    partition: Option[Partition],
    timestamp: Option[Timestamp],
    headers: Headers,
    key: Option[Chunk[Byte]],
    value: Option[Chunk[Byte]]
)

/** Where a record was delivered. A negative offset or timestamp is one the broker did not report. */
private[xkafka] final case class Delivery(partition: Int, offset: Long, timestamp: Long)

/** How many records an enqueue took, and whether the client itself gave up waiting for room for the last of them, which is then reported as timed out
  * like any delivery.
  */
private[xkafka] final case class Enqueued(taken: Int, gaveUp: Boolean)

/** A committed offset as the broker stores it. A negative offset or leader epoch is one that is not there. */
private[xkafka] final case class StoredOffset(offset: Long, leaderEpoch: Int, metadata: String)

/** A record the consumer polled, copied out of the client's own memory.
  *
  * `timestampType` is 1 for a creation time and 2 for a log append time, as librdkafka numbers them, and anything else where the record has no
  * timestamp. A negative `leaderEpoch` is one the backend did not report.
  */
private[xkafka] final case class PolledRecord(
    topic: String,
    partition: Int,
    offset: Long,
    timestamp: Option[Long],
    timestampType: Int,
    leaderEpoch: Int,
    key: Option[Chunk[Byte]],
    value: Option[Chunk[Byte]],
    headers: Headers
)

/** What one poll returned. Each end names a partition the consumer has read to the end of, and the offset after the last record it can read there,
  * which under read_committed is the last stable offset. A partition's end is reported once each time the consumer reaches it, after the records
  * before it.
  */
private[xkafka] final case class Polled(records: List[PolledRecord], ends: List[PartitionEnd])

private[xkafka] object Polled:
  val empty: Polled = Polled(Nil, Nil)

  def records(records: List[PolledRecord]): Polled = Polled(records, Nil)

private[xkafka] final case class PartitionEnd(topic: String, partition: Int, offset: Long)

/** Where an assigned partition starts. `leaderEpoch` is negative where none is known. */
private[xkafka] final case class StartAt(partition: TopicPartition, offset: Long, leaderEpoch: Int)

/** A rebalance and the partitions it names. `kind` is 1 for an assignment, 0 for a revocation, 2 for a revocation of partitions the group has already
  * given away, and anything else for a failure to resynchronise.
  */
private[xkafka] final case class Rebalance[E](event: E, kind: Int, partitions: List[LeaseKey])

/** A transaction commit that failed, which the client says to ask for again, not abort, though `failure`'s code is not retriable: librdkafka's answer
  * for a commit that may still be completing.
  */
private[xkafka] final case class CommitToRetry(failure: KafkaException.BackendFailure) extends RuntimeException(failure.getMessage, failure)
