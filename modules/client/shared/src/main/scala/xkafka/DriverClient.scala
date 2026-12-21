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

import cats.{Applicative, Order}
import cats.data.{NonEmptyList, NonEmptyMap, NonEmptySet}
import cats.effect.{Async, Deferred, Outcome, Poll, Ref, Resource}
import cats.effect.implicits.*
import cats.effect.std.{Mutex, Queue, Random, Supervisor}
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import fs2.concurrent.{Channel, SignallingRef}
import internal.{ClientProperties, PollQueue}
import internal.driver.{CommitToRetry, Delivery, EncodedRecord, KafkaDriver, PolledRecord, Rebalance, StartAt, StoredOffset}
import streams.{Forward, KafkaStreams, StreamsSettings, Topology}

private def isolationLevel(value: IsolationLevel): String =
  value match
    case IsolationLevel.ReadUncommitted => "read_uncommitted"
    case IsolationLevel.ReadCommitted   => "read_committed"

/** The client every backend shares, over the driver of the platform it runs on. */
/** The client of `driver`. `forStreams` is the streams engine's own, whose producers write the times its records carry, 1970-01-01T00:00:00Z itself
  * among them, as Java's Kafka Streams writes them, though librdkafka writes that time as the time it sends the record at.
  */
private[xkafka] final class DriverClient[F[_]](val driver: KafkaDriver[F], forStreams: Boolean = false)(using F: Async[F]) extends KafkaClient[F]:
  /** Group metadata, from a consumer of any client on this platform, that a transaction records offsets against. */
  private object GroupMetadata:
    def unapply(handle: GroupHandle): Option[driver.GroupMetadata] = driver.asGroupMetadata(handle)
  // How long one wait for delivery reports lasts before whoever is waiting checks again whether to go on.
  private val DeliveryPollTimeoutMillis = 100
  // Admin calls are metadata round trips against the controller, so they are bounded on their own.
  private val AdminTimeoutMillis = 30000

  // How long awaiting topics pauses before asking again about the partitions not yet served, the Java client's `retry.backoff.ms`.
  private val AwaitTopicsBackoff = 100.millis

  /** The Java consumer's `retry.backoff.ms` and `retry.backoff.max.ms`. */
  private val CoordinatorBackoff    = 100.millis
  private val CoordinatorMaxBackoff = 1.second

  // The offsets `KafkaDriver.seek` reads as the ends of a partition's log.
  private val BeginningOffset = KafkaDriver.BeginningOffset
  private val EndOffset       = KafkaDriver.EndOffset

  /** A driver's client handle, and the gate that keeps calls from reaching it once it has been destroyed.
    *
    * Destroying takes the permit, so whatever call is already running finishes first, and sets the flag, so a call that arrives afterwards is refused
    * while the handle it would have passed to the driver is already gone.
    */
  private sealed trait Gate
  private final case class Open(calls: Int)                                 extends Gate
  private final case class Draining(calls: Int, drained: Deferred[F, Unit]) extends Gate
  private case object Shut                                                  extends Gate

  /** Keeps a handle alive for as long as calls are inside it, and refuses calls once it has been destroyed.
    *
    * Every driver takes calls from any thread, so calls do not exclude one another. Only the destroy waits, which it does by refusing new calls and
    * then letting the ones already inside leave.
    */
  private final class NativeClient(val handle: driver.Client, gate: Ref[F, Gate]):
    /** Takes the operation by name, so a driver call is not even made until the effect runs. */
    def apply[A](operation: => F[A]): F[A] =
      F.bracket(enter)(entered => if entered then operation else F.raiseError(new IllegalStateException("the client is closed")))(entered =>
        leave.whenA(entered)
      )

    /** Refuses further calls and waits for the ones already inside to finish. */
    val close: F[Unit] =
      Deferred[F, Unit].flatMap: drained =>
        gate.modify:
          case Open(0)     => (Shut, F.unit)
          case Open(calls) => (Draining(calls, drained), drained.get)
          case other       => (other, F.unit)
        .flatten

    private val enter: F[Boolean] =
      gate.modify:
        case Open(calls) => (Open(calls + 1), true)
        case other       => (other, false)

    private val leave: F[Unit] =
      gate.modify:
        case Open(calls)              => (Open(calls - 1), F.unit)
        case Draining(1, drained)     => (Shut, drained.complete(()).void)
        case Draining(calls, drained) => (Draining(calls - 1, drained), F.unit)
        case Shut                     => (Shut, F.unit)
      .flatten

  private def nativeClient(acquire: F[driver.Client], destroy: driver.Client => F[Unit]): Resource[F, NativeClient] =
    Resource.eval(Ref.of[F, Gate](Open(0))).flatMap: gate =>
      Resource.make(acquire.map(handle => new NativeClient(handle, gate)))(client => client.close >> destroy(client.handle))

  /** Owns producer batches outside their acknowledgement fibers, so resource release can cancel those fibers, flush and destroy the producer within
    * its configured bound, and only then free any batch slots the backend could still have referenced.
    */
  private def producerHandle(acquire: F[driver.Client], destroy: driver.Client => F[Unit]): Resource[F, NativeProducerHandle] =
    for
      owned  <- Resource.make(Ref.of[F, Set[driver.Batch]](Set.empty))(releaseBatches)
      client <- nativeClient(acquire, destroy)
      // Release cancels acknowledgement fibers before closing the client instead of waiting indefinitely for them.
      supervisor  <- Supervisor[F](await = false)
      deliveries  <- Resource.eval((SignallingRef[F, Int](0), SignallingRef[F, Long](0L), Deferred[F, Throwable]).mapN(Deliveries(_, _, _)))
      outstanding <- Resource.eval(SignallingRef[F, Outstanding](Outstanding(0L, Set.empty)))
      // Started after the client and cancelled before it, so it is not polling when the producer is destroyed.
      _ <- if driver.deliveriesShareQueue then serveDeliveries(client, deliveries).background.void else Resource.unit[F]
    yield NativeProducerHandle(client, supervisor, deliveries, owned, outstanding)

  /** Where one queue carries every batch's delivery reports, one fiber serves it while any batch is waiting, so neither waiting batches nor new
    * enqueues have to take turns at it.
    */
  private def serveDeliveries(client: NativeClient, deliveries: Deliveries): F[Unit] =
    (deliveries.waiting.waitUntil(_ > 0) *> client(driver.serveDeliveries(client.handle, DeliveryPollTimeoutMillis)) *>
      deliveries.served.update(_ + 1)).foreverM[Unit].guaranteeCase:
      // Serving stops with the producer too, when it is released, so whoever waits for room or reports is told the client is closed.
      case Outcome.Errored(error) => deliveries.failure.complete(error).void
      case _                      => deliveries.failure.complete(new IllegalStateException("the client is closed")).void

  /** How many batches are waiting for their reports, how many times the shared queue has been served, and why serving it stopped, if it has. */
  private final case class Deliveries(waiting: SignallingRef[F, Int], served: SignallingRef[F, Long], failure: Deferred[F, Throwable])

  /** The number the next batch takes, and the numbers of the batches whose deliveries are not done yet. */
  private final case class Outstanding(next: Long, open: Set[Long])

  private def releaseBatches(owned: Ref[F, Set[driver.Batch]]): F[Unit] = owned.getAndSet(Set.empty).flatMap(_.toList.traverse_(driver.freeBatch))

  private final case class NativeProducerHandle(
      client: NativeClient,
      supervisor: Supervisor[F],
      deliveries: Deliveries,
      owned: Ref[F, Set[driver.Batch]],
      outstanding: SignallingRef[F, Outstanding]
  )

  override def producer[K, V](settings: ProducerSettings[F, K, V]): Resource[F, KafkaProducer[F, K, V]] =
    producerHandle(
      createProducer(settings.client, settings.properties ++ settings.managedProperties, settings.enqueueTimeout),
      handle => driver.destroyProducer(handle, settings.closeTimeout.toMillis.toInt)
    ).map(handle => new DriverProducer(handle, settings))

  override def consumer[K, V](settings: ConsumerSettings[F, K, V], selection: Selection): Resource[F, KafkaConsumer[F, K, V]] =
    for
      client   <- nativeClient(createConsumer(settings), driver.destroyConsumer)
      leases   <- Resource.eval(AssignmentLeases[F](settings.assignmentFencing))
      hold     <- Resource.eval(RevocationHold[F](settings.rebalanceSafeCommits.map(_.limit)))
      supplied <- Resource.eval(startsFor(settings.startingOffsets, initialAssignment(selection)))
      stored   <- Resource.eval(committedStarts(client, settings, initialAssignment(selection) -- supplied.map(_.partition)))
      _        <- Resource.eval(client(select(client.handle, selection, supplied ++ stored)))
      // No rebalance ever revokes a partition named directly, so each keeps the lease it starts with.
      _ <-
        Resource.eval(
          initialAssignment(selection).toList
            .traverse_(value => leases.assign(List(LeaseKey(value.topic.value, value.partition.value)), replacing = false))
        )
      // Polls whose records the poll loop has read but nothing has taken yet. Their records are counted in `unread`, which bounds the queue.
      polled      <- Resource.eval(Channel.unbounded[F, Chunk[ReadRecord]])
      unread      <- Resource.eval(SignallingRef[F, Int](0))
      rebalances  <- Resource.eval(Queue.unbounded[F, Rebalance[driver.Event]])
      assignments <- Resource.eval(SignallingRef[F, AssignmentReport](AssignmentReport(initialAssignment(selection), Map.empty)))
      // Set by `stopConsuming`, and read before each poll so that no records already fetched are dropped.
      stopping <- Resource.eval(Deferred[F, Unit])
      // A poll that fails takes the rebalance callback down with it, so the failure is kept and reported to whoever
      // reads the records instead of leaving a consumer that never receives anything.
      failure <- Resource.eval(Deferred[F, Throwable])
      // The commit recovery spreads its retries, so the consumer carries the randomness that does the spreading.
      random <- Resource.eval(Random.scalaUtilRandom[F])
      seeks  <- Resource.eval((Mutex[F], Ref.of[F, Map[LeaseKey, Long]](Map.empty)).mapN(Seeks(_, _)))
      // How many times the group has assigned each partition, whatever the settings, which partition streams tell assignments apart by.
      numbers <- Resource.eval(Ref.of[F, Map[LeaseKey, Long]](Map.empty))
      consumer =
        new DriverConsumer(client, settings, leases, hold, polled, unread, rebalances, assignments, stopping, random, failure, seeks, numbers)
      // Released after both below stop, and before the client: a rebalance polled after `rebalancing` failed is applied here, since the client cannot
      // close while one waits.
      _ <- Resource.onFinalize(consumer.applyQueued)
      // Both are started after the client and cancelled before it, so neither is using the handle when it is destroyed.
      _ <- consumer.rebalancing.compile.drain.onError(failure.complete(_).void).background
      _ <- consumer.pollLoop.compile.drain.onError(failure.complete(_).void).background
    yield consumer

  private def bootstrap(client: ClientSettings): String = client.bootstrapServers.toList.mkString(",")

  private def createProducer(client: ClientSettings, properties: Map[String, String], enqueueTimeout: FiniteDuration): F[driver.Client] =
    driver.producer(
      bootstrap(client),
      client.clientId,
      ClientProperties.producer ++ client.properties ++ properties ++ ClientProperties.security(client.security) ++ ClientProperties(client),
      enqueueTimeout.toMillis.toInt
    )

  private def createConsumer[K, V](settings: ConsumerSettings[F, K, V]): F[driver.Client] =
    driver.consumer(
      bootstrap(settings.client),
      settings.client.clientId,
      settings.groupId.value,
      ClientProperties.autoOffsetReset(settings.autoOffsetReset),
      // The Java consumer asks the broker to create a topic it looks up, which librdkafka does not, so neither does. A property given still wins.
      Map("allow.auto.create.topics" -> "false") ++ ClientProperties.consumerDefaults ++ settings.client.properties ++
        settings.properties.updated("isolation.level", isolationLevel(settings.isolationLevel)) ++
        ClientProperties.security(settings.client.security) ++ ClientProperties(settings.client) ++ ClientProperties.consumer(settings) ++
        settings.managedProperties,
      reportEnds = false,
      maxPollRecords = settings.maxPollRecords
    )

  override def streams(settings: StreamsSettings, topology: Topology[F]): Resource[F, KafkaStreams[F]] = streams(settings, topology, Forward.none[F])

  override def streams(settings: StreamsSettings, topology: Topology[F], forward: Forward[F]): Resource[F, KafkaStreams[F]] =
    internal.streams.Engine(
      new DriverClient[F](driver, forStreams = true),
      driver,
      settings.client,
      settings.applicationId.value,
      topology,
      settings.guarantee,
      settings.commitInterval,
      settings.concurrency,
      closeTimeout = settings.closeTimeout,
      topologyDescriptionPush = settings.topologyDescriptionPush,
      stateDirectory = settings.stateDirectory,
      queryEndpoint = settings.queryEndpoint,
      fetchWait = settings.fetchWait,
      taskTimeout = settings.taskTimeout,
      forward = Some(forward)
    )

  override def transactionalProducer[K, V](settings: TransactionalProducerSettings[F, K, V]): Resource[F, KafkaTransactionalProducer[F, K, V]] =
    val timeoutMillis = settings.transactionTimeout.toMillis.toInt
    for
      handle <-
        producerHandle(
          createProducer(
            settings.producer.client,
            settings.producer.properties ++ settings.producer.managedProperties + TransactionalIdempotence ++
              Map("transactional.id" -> settings.transactionalId.value, "transaction.timeout.ms" -> timeoutMillis.toString),
            settings.producer.enqueueTimeout
          ),
          handle => driver.destroyProducer(handle, settings.producer.closeTimeout.toMillis.toInt)
        )
      _ <- Resource.eval(handle.client(driver.initTransactions(handle.client.handle, timeoutMillis)))
      // One transactional id carries one transaction at a time, so this keeps concurrent callers out of each other's.
      lock <- Resource.eval(Mutex[F])
      left <- Resource.eval(F.ref(Option.empty[Unfinished]))
    yield new DriverTransactionalProducer(handle.client, new DriverProducer(handle, settings.producer), lock, left, timeoutMillis)

  /** A commit or abort of a transaction that failed in a way that leaves it to finish, which both clients refuse to begin another before. */
  private enum Unfinished:
    case Commit(recorded: List[CommittableOffsetBatch[F]])
    case Abort

  private final class DriverTransactionalProducer[K, V](
      client: NativeClient,
      records: KafkaProducer[F, K, V],
      lock: Mutex[F],
      left: Ref[F, Option[Unfinished]],
      timeoutMillis: Int
  ) extends KafkaTransactionalProducer[F, K, V]:

    /** Once the transaction commits, each consumer whose offsets it recorded is told they are committed. A commit or abort left unfinished by the
      * transaction before is asked for again first, as both clients require.
      */
    override def transactionally[A](use: Transaction[F, K, V] => F[A]): F[A] =
      lock.lock.surround(
        Ref.of[F, List[CommittableOffsetBatch[F]]](Nil).flatMap: recorded =>
          // The abort is in place from the moment the transaction has begun, so a cancellation while it begins aborts it too.
          F.uncancelable(poll =>
            finished *> client(driver.beginTransaction(client.handle)) *> poll(use(transaction(recorded))).guaranteeCase:
              case Outcome.Succeeded(_) => recorded.get
                  .flatMap(batches => committed(again = true, batches) *> batches.traverse_(GroupMembership.committed(_)))
              case Outcome.Canceled() => aborted.handleError(_ => ())
              // The failure that caused the abort is the one worth reporting, so a failed abort is carried along with it.
              case Outcome.Errored(error) => aborted.handleErrorWith(failure => F.delay(error.addSuppressed(failure)))
          )
      )

    /** Finishes what the transaction before left unfinished, as a commit or abort is made at first: one that fails is left to finish again, or, for a
      * commit that cannot, aborted.
      */
    private def finished: F[Unit] =
      left.getAndSet(None).flatMap:
        case None                             => F.unit
        case Some(Unfinished.Abort)           => aborted
        case Some(Unfinished.Commit(batches)) => committed(again = false, batches) *> batches.traverse_(GroupMembership.committed(_))

    /** Aborts the transaction, leaving the abort to finish where it fails. */
    private def aborted: F[Unit] = client(driver.abortTransaction(client.handle, timeoutMillis)).onError(_ => left.set(Some(Unfinished.Abort)))

    /** Commits the transaction, as both clients ask: a commit that timed out may still be completing, so it is tried once more and never aborted, and
      * is left to finish if it times out again; a fatal failure leaves the producer to be released; any other is aborted, so that the producer can
      * begin the next transaction.
      */
    private def committed(again: Boolean, batches: List[CommittableOffsetBatch[F]]): F[Unit] =
      client(driver.commitTransaction(client.handle, timeoutMillis)).handleErrorWith:
        case CommitToRetry(failure) =>
          if again then committed(again = false, batches) else left.set(Some(Unfinished.Commit(batches))) *> F.raiseError(failure)
        case failure: KafkaException.BackendFailure if failure.fatal.contains(true) => F.raiseError(failure)
        case failure: KafkaException.BackendFailure if failure.retriable.contains(true) && !failure.transactionAbortRequired.contains(true) =>
          if again then committed(again = false, batches) else left.set(Some(Unfinished.Commit(batches))) *> F.raiseError(failure)
        case error => aborted.handleErrorWith(failure => F.delay(error.addSuppressed(failure))) *> F.raiseError(error)

    private def transaction(recorded: Ref[F, List[CommittableOffsetBatch[F]]]): Transaction[F, K, V] =
      new Transaction[F, K, V]:
        /** A transaction cannot commit records the broker has not acknowledged, so this waits for them. */
        override def produce(values: NonEmptyList[ProducerRecord[K, V]]): F[NonEmptyList[Produced[K, V]]] = records.produceAndAwait(values)

        override private[xkafka] def enqueue(values: NonEmptyList[ProducerRecord[K, V]])(using Applicative[F]): F[F[NonEmptyList[Produced[K, V]]]] =
          records.produce(values)

        override def commitOffsets(batch: CommittableOffsetBatch[F]): F[Unit] =
          GroupMembership.resolve(batch).use(commitMemberships) *> recorded.update(_ :+ batch)

        private def commitMemberships(memberships: List[(GroupHandle, Map[TopicPartition, OffsetAndMetadata])]): F[Unit] =
          memberships.traverse_ : membership =>
            membership match
              case (GroupMetadata(metadata), offsets) =>
                if offsets.isEmpty then F.unit else client(driver.sendOffsets(client.handle, metadata, offsets.toVector, timeoutMillis))
              case (other, _) => F.raiseError(GroupMembership.unrecognised(other))

  override def admin(settings: ClientSettings): Resource[F, KafkaAdminClient[F]] =
    nativeClient(
      driver.admin(
        bootstrap(settings),
        settings.clientId,
        settings.properties ++ ClientProperties.security(settings.security) ++ ClientProperties(settings)
      ),
      driver.destroyAdmin
    ).map(new DriverAdminClient(_))

  private final class DriverAdminClient(client: NativeClient) extends KafkaAdminClient[F]:
    override def createTopics(topics: NonEmptySet[NewTopic]): F[Unit] =
      client(driver.createTopics(client.handle, topics.toSortedSet.toVector, requestTimeoutMillis)) *>
        awaitServed(topics.toNonEmptyList.map(created => created.topic -> created.partitions).toNem)

    override def deleteTopics(topics: NonEmptySet[Topic]): F[Unit] =
      client(driver.deleteTopics(client.handle, topics.toSortedSet.toVector, requestTimeoutMillis))

    override def createPartitions(topic: Topic, count: Int): F[Unit] =
      F.fromEither(KafkaAdminClient.validatePartitionCount(count)).flatMap(valid =>
        client(driver.createPartitions(client.handle, topic, valid, requestTimeoutMillis)) *> awaitServed(NonEmptyMap.one(topic, valid))
      )

    override def awaitTopics(topics: NonEmptySet[Topic]): F[Unit] = awaitServed(topics.toNonEmptyList.map(_ -> 1).toNem)

    /** Describes the topics to learn their partitions, then asks each partition's leader for its latest offset, and asks again after a pause about
      * the topics and partitions whose answer was a failure waiting can outlast, until every partition is served or the request timeout passes.
      *
      * Each topic is described until it has at least the partitions given for it, since a topic just created or grown can be described for a moment
      * without them.
      */
    private def awaitServed(partitions: NonEmptyMap[Topic, Int]): F[Unit] =
      val topics                                 = partitions.keys
      def notServed(cause: Throwable): Throwable = new KafkaException.TopicsNotServed(topics.toSortedSet, cause)
      // Each key's answer, where the call as a whole failed with what waiting can outlast as well as where it answered.
      def answered[K, A](
          keys: Vector[K]
      )(call: Int => F[Vector[Either[KafkaException, A]]], timeoutMillis: Int): F[Vector[(K, Either[Throwable, A])]] =
        if keys.isEmpty then F.pure(Vector.empty)
        else
          client(call(timeoutMillis)).attempt.flatMap:
            case Left(failure) if awaitable(failure) => F.pure(keys.map(_ -> Left(failure)))
            case Left(failure)                       => F.raiseError(notServed(failure))
            case Right(answers)                      =>
              if answers.size != keys.size then
                F.raiseError(notServed(new KafkaException.InvalidBackendResponse(s"expected ${keys.size} answers, got ${answers.size}")))
              else
                answers.collectFirst { case Left(failure) if !awaitable(failure) => failure }
                  .fold(F.pure(keys.zip(answers)))(failure => F.raiseError(notServed(failure)))
      // A description with fewer partitions than the topic is to have is one the cluster has not caught up with yet.
      def complete(topic: Topic, description: TopicDescription): Either[Throwable, TopicDescription] =
        val expected = partitions(topic).getOrElse(1)
        if description.partitions.length >= expected then Right(description)
        else
          Left(
            new KafkaException.BackendFailure(s"${topic.value} is described with ${description.partitions.length} of its $expected partitions so far")
          )
      def await(deadline: FiniteDuration, undescribed: Vector[Topic], unserved: Vector[TopicPartition]): F[Unit] =
        F.monotonic.flatMap: now =>
          val timeoutMillis = (deadline - now).toMillis.toInt.max(1)
          for
            answers <- answered(undescribed)(driver.describeTopics(client.handle, undescribed, _), timeoutMillis)
            described = answers.map((topic, answer) => topic -> answer.flatMap(complete(topic, _)))
            asked     =
              unserved ++ described.flatMap:
                case (topic, Right(description)) => description.partitions.keys.toSortedSet.toVector.map(TopicPartition(topic, _))
                case _                           => Vector.empty
            offsets <- answered(asked)(driver.latestOffsets(client.handle, asked, _), timeoutMillis)
            waiting    = described.collect { case (topic, Left(failure)) => topic -> failure }
            leaderless = offsets.collect { case (topicPartition, Left(failure)) => topicPartition -> failure }
            _ <- (waiting.map(_._2) ++ leaderless.map(_._2)).headOption.traverse_ : failure =>
              F.monotonic.flatMap: after =>
                if after + AwaitTopicsBackoff >= deadline then F.raiseError(notServed(failure))
                else F.sleep(AwaitTopicsBackoff) *> await(deadline, waiting.map(_._1), leaderless.map(_._1))
          yield ()
      F.monotonic.flatMap(started => await(started + requestTimeoutMillis.millis, topics.toSortedSet.toVector, Vector.empty))

    override def describeCluster: F[ClusterDescription] = client(driver.describeCluster(client.handle, requestTimeoutMillis))

    override def describeTopics(topics: NonEmptySet[Topic]): F[NonEmptyMap[Topic, Either[KafkaException, TopicDescription]]] =
      val requested = topics.toNonEmptyList
      client(driver.describeTopics(client.handle, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested, _))

    override def deleteRecords(before: NonEmptyMap[TopicPartition, Offset]): F[NonEmptyMap[TopicPartition, Either[KafkaException, Offset]]] =
      val cuts = before.toNel
      client(driver.deleteRecords(client.handle, cuts.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(cuts.map(_._1), _))

    override def describeTopicConfigurations(topics: NonEmptySet[Topic]): F[NonEmptyMap[Topic, Either[KafkaException, TopicConfiguration]]] =
      val requested = topics.toNonEmptyList
      client(driver.describeTopicConfigs(client.handle, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested, _))

    override def alterTopicConfigurations(
        changes: NonEmptyMap[Topic, NonEmptyMap[String, ConfigurationChange]]
    ): F[NonEmptyMap[Topic, Either[KafkaException, Unit]]] =
      val requested = changes.toNel.map((topic, properties) => topic -> properties.toNel)
      client(driver.alterTopicConfigs(client.handle, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested.map(_._1), _))

    override def electPreferredLeaders(partitions: NonEmptySet[TopicPartition]): F[NonEmptyMap[TopicPartition, Either[KafkaException, Unit]]] =
      val requested = partitions.toNonEmptyList
      client(driver.electPreferredLeaders(client.handle, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested, _))

    override def listConsumerGroups: F[Map[ConsumerGroup, ConsumerGroupState]] =
      client(driver.listGroups(client.handle, requestTimeoutMillis)).map(_.toMap)

    override def describeConsumerGroups(
        groups: NonEmptySet[ConsumerGroup]
    ): F[NonEmptyMap[ConsumerGroup, Either[KafkaException, ConsumerGroupDescription]]] =
      val requested = groups.toNonEmptyList
      client(driver.describeGroups(client.handle, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested, _))

    override def listConsumerGroupOffsets(group: ConsumerGroup): F[Map[TopicPartition, OffsetAndMetadata]] =
      client(driver.groupOffsets(client.handle, group, None, requestTimeoutMillis))
        .flatMap(answers => F.delay(answers.collect { case (partition, value) if value.offset >= 0L => partition -> stored(value) }.toMap))

    override def listConsumerGroupOffsets(
        group: ConsumerGroup,
        partitions: NonEmptySet[TopicPartition]
    ): F[NonEmptyMap[TopicPartition, Option[OffsetAndMetadata]]] =
      val requested = partitions.toNonEmptyList
      client(driver.groupOffsets(client.handle, group, Some(requested.toList.toVector), requestTimeoutMillis)).flatMap: answers =>
        F.delay:
          val committed = answers.collect { case (partition, value) if value.offset >= 0L => partition -> stored(value) }.toMap
          requested.map(partition => partition -> committed.get(partition)).toNem

    override def alterConsumerGroupOffsets(
        group: ConsumerGroup,
        offsets: NonEmptyMap[TopicPartition, OffsetAndMetadata]
    ): F[NonEmptyMap[TopicPartition, Either[KafkaException, Unit]]] =
      val requested = offsets.toNel
      client(driver.alterGroupOffsets(client.handle, group, requested.toList.toVector, requestTimeoutMillis))
        .flatMap(answeredEach(requested.map(_._1), _))

    override def deleteConsumerGroupOffsets(
        group: ConsumerGroup,
        partitions: NonEmptySet[TopicPartition]
    ): F[NonEmptyMap[TopicPartition, Either[KafkaException, Unit]]] =
      val requested = partitions.toNonEmptyList
      client(driver.deleteGroupOffsets(client.handle, group, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested, _))

    override def deleteConsumerGroups(groups: NonEmptySet[ConsumerGroup]): F[NonEmptyMap[ConsumerGroup, Either[KafkaException, Unit]]] =
      val requested = groups.toNonEmptyList
      client(driver.deleteGroups(client.handle, requested.toList.toVector, requestTimeoutMillis)).flatMap(answeredEach(requested, _))

    /** Whether waiting can outlast a failure: one the cluster reports while it is moving, or a topic it does not know yet, as a new topic can be for
      * a moment on a broker the controller has not yet told about it.
      */
    private def awaitable(failure: Throwable): Boolean =
      failure match
        case failure: KafkaException.BackendFailure => failure.code.exists(code => code.retriable || code == ErrorCode.UnknownTopicOrPartition)
        case _                                      => false

    /** Pairs each requested key with the backend's answer for it, which comes in request order. */
    private def answeredEach[K: Order, A](requested: NonEmptyList[K], answers: Vector[A]): F[NonEmptyMap[K, A]] =
      if answers.size == requested.size then F.pure(requested.zipWith(NonEmptyList.fromListUnsafe(answers.toList))(_ -> _).toNem)
      else F.raiseError(new KafkaException.InvalidBackendResponse(s"expected ${requested.size} answers, got ${answers.size}"))

    private val requestTimeoutMillis = AdminTimeoutMillis

  private def select(consumer: driver.Client, selection: Selection, starts: Vector[StartAt]): F[Unit] =
    selection match
      // Names the partitions to read directly, so the consumer joins no group and its assignment never changes.
      case Selection.Partitions(topicPartitions) => driver.assign(consumer, topicPartitions.toSortedSet.toVector, starts)
      case Selection.Topics(values)              => driver.subscribe(consumer, values.toNonEmptyList.map(_.value))
      case Selection.Pattern(pattern)            => driver.subscribe(consumer, NonEmptyList.one(pattern.anchored))

  /** Where the application's own offsets start `partitions`, for those it answers for. */
  private def startsFor(startingOffsets: Option[StartingOffsets[F]], partitions: Set[TopicPartition]): F[Vector[StartAt]] =
    startingOffsets.filter(_ => partitions.nonEmpty).fold(F.pure(Vector.empty[StartAt])): starting =>
      starting.offsets(partitions).timeoutTo(starting.limit, F.raiseError(new KafkaException.StartingOffsetsTimedOut(partitions, starting.limit)))
        .map(
          _.toVector.collect:
            case (partition, start) if partitions.contains(partition) => StartAt(partition, start.offset.value, start.leaderEpoch.fold(-1)(_.value))
        )

  /** Where partitions named directly start when the application gives them no starting offset: at the group's committed offset, or else where the
    * reset policy says. With offset reset set to fail, a partition without one is left to the client, which fails as that policy asks.
    *
    * The committed offsets are read here, asking again while the group's coordinator cannot answer, as the Java consumer does: librdkafka reads them
    * once for partitions named directly, and a partition whose read fails never starts.
    */
  private def committedStarts[K, V](client: NativeClient, settings: ConsumerSettings[F, K, V], partitions: Set[TopicPartition]): F[Vector[StartAt]] =
    if partitions.isEmpty then F.pure(Vector.empty)
    else
      val entries = partitions.toVector
      untilAnswered(client(driver.committed(client.handle, entries, settings.requestTimeout.toMillis.toInt)), 0).flatMap(paired(entries, _)).map:
        stored =>
          stored.flatMap: (partition, value) =>
            if value.offset >= 0L then Some(StartAt(partition, value.offset, value.leaderEpoch))
            else
              settings.autoOffsetReset match
                case AutoOffsetReset.Earliest => Some(StartAt(partition, BeginningOffset, -1))
                case AutoOffsetReset.Latest   => Some(StartAt(partition, EndOffset, -1))
                case AutoOffsetReset.Fail     => None

  /** Each of `requested` with the backend's answer for it, which comes in request order, one for each. */
  private def paired[A, B](requested: Vector[A], answers: Vector[B]): F[Vector[(A, B)]] =
    if answers.size == requested.size then F.pure(requested.zip(answers))
    else F.raiseError(new KafkaException.InvalidBackendResponse(s"expected ${requested.size} answers, got ${answers.size}"))

  /** Refuses times before 1970, which Kafka cannot hold: the Java client refuses them, and librdkafka would take -1 and -2 for the latest and
    * earliest offsets.
    */
  private def before1970(times: List[Timestamp]): F[Unit] = earlierThan1970(times).traverse_(F.raiseError)

  private def earlierThan1970(times: List[Timestamp]): Option[IllegalArgumentException] =
    times.find(_.epochMillis < 0L).map(time => new IllegalArgumentException(s"Kafka holds no time before 1970, was $time"))

  /** Why a record cannot be written as it is, checked before it is serialized: a time before 1970; a time of 1970-01-01T00:00:00Z itself, which
    * librdkafka takes for none and writes as the time it sends the record at, so no backend writes a time another would write otherwise, though the
    * streams engine's producers write it, as the time a record of their input carried; or a header name holding NUL, since librdkafka gives names
    * back only up to it.
    */
  private def refusal(time: Option[Timestamp], headers: Headers): Option[IllegalArgumentException] =
    def atEpoch =
      time.filter(_.epochMillis == 0L && !forStreams)
        .map(at => new IllegalArgumentException(s"a record's time must be after 1970-01-01T00:00:00Z, was $at"))
    def nulInName =
      headers.values.find(_.key.contains('\u0000')).map: header =>
        // Written out char by char, and only once refused: String.replace of a NUL throws on Scala Native on Linux, as CI found.
        val shown = header.key.flatMap(char => if char == '\u0000' then "\\u0000" else char.toString)
        new IllegalArgumentException(s"a header name cannot hold the character NUL, was '$shown'")
    earlierThan1970(time.toList).orElse(atEpoch).orElse(nulInName)

  /** Asks again after a failure the broker may get over, waiting 100 ms and twice as long each time up to a second, as the Java consumer does. */
  private def untilAnswered[A](request: F[A], attempt: Int): F[A] =
    request.handleErrorWith:
      case failure: KafkaException.BackendFailure if failure.retriable.contains(true) =>
        F.sleep((CoordinatorBackoff * (1L << attempt.min(4))).min(CoordinatorMaxBackoff)) *> untilAnswered(request, attempt + 1)
      case other => F.raiseError(other)

  private def initialAssignment(selection: Selection): Set[TopicPartition] =
    selection match
      case Selection.Partitions(topicPartitions) => topicPartitions.toSortedSet.toSet
      case _: Selection.Subscription             => Set.empty

  private def readTopicMetadata(handle: driver.Client, requestTimeoutMillis: Int, requestedTopic: Option[Topic]): F[Map[Topic, Set[Partition]]] =
    driver.metadata(handle, requestedTopic.map(_.value), requestTimeoutMillis).flatMap: topics =>
      F.delay:
        topics.map: (topicValue, partitionValues) =>
          val topic      = Topic.from(topicValue).fold(error => throw invalidBackendValue("metadata topic", topicValue, error), identity)
          val partitions =
            partitionValues.map(value => Partition.from(value).fold(error => throw invalidBackendValue("metadata partition", value, error), identity))
          topic -> partitions.toSet
        .toMap

  /** Every topic has a partition, so the Java client's answer of none for a topic it does not know is the same answer as librdkafka's. */
  private def readPartitionsFor(handle: driver.Client, requestTimeoutMillis: Int, topic: Topic): F[NonEmptySet[Partition]] =
    readTopicMetadata(handle, requestTimeoutMillis, Some(topic)).flatMap: topics =>
      F.fromOption(topics.get(topic).flatMap(partitions => NonEmptyList.fromList(partitions.toList)).map(_.toNes), unknownTopic(topic))

  /** Kafka makes no topic without a partition, so a listing that has one is not an answer to trust. */
  private def readTopics(handle: driver.Client, requestTimeoutMillis: Int): F[Map[Topic, NonEmptySet[Partition]]] =
    readTopicMetadata(handle, requestTimeoutMillis, None).flatMap: topics =>
      topics.toList.traverse: (topic, partitions) =>
        F.fromOption(
          NonEmptyList.fromList(partitions.toList).map(listed => topic -> listed.toNes),
          new KafkaException.InvalidBackendResponse(s"topic '${topic.value}' was listed without partitions")
        )
      .map(_.toMap)

  private def unknownTopic(topic: Topic): KafkaException.BackendFailure =
    new KafkaException.BackendFailure(
      s"the cluster has no topic '${topic.value}'",
      Some(ErrorCode.UnknownTopicOrPartition),
      retriable = Some(ErrorCode.UnknownTopicOrPartition.retriable)
    )

  private def invalidBackendValue(field: String, value: Any, error: ValidationError): KafkaException.InvalidBackendResponse =
    new KafkaException.InvalidBackendResponse(s"$field '$value': $error")

  private def leaseKey(topicPartition: TopicPartition): LeaseKey = LeaseKey(topicPartition.topic.value, topicPartition.partition.value)

  private def leaseKeyOf(record: PolledRecord): LeaseKey = LeaseKey(record.topic, record.partition)

  /** A partition the backend named, which is only absent where the backend named one no topic or partition can have. */
  private def topicPartition(key: LeaseKey): Option[TopicPartition] =
    (Topic.from(key.topic).toOption, Partition.from(key.partition).toOption).mapN(TopicPartition(_, _))

  /** Throws where the backend stored a value no offset or epoch can hold, so call it inside an effect. */
  private def stored(value: StoredOffset): OffsetAndMetadata =
    OffsetAndMetadata(offset("committed offset", value.offset), epoch("committed leader epoch", value.leaderEpoch), value.metadata)

  private def offset(field: String, value: Long): Offset = Offset.from(value).fold(error => throw invalidBackendValue(field, value, error), identity)

  /** A negative epoch is one the backend did not report. */
  private def epoch(field: String, value: Int): Option[LeaderEpoch] =
    Option.when(value >= 0)(LeaderEpoch.from(value).fold(error => throw invalidBackendValue(field, value, error), identity))

  /** A record whose timestamp is of neither kind has none. */
  private def recordTimestamp(kind: Int, millis: Long): Option[RecordTimestamp] =
    kind match
      case 1 => Some(RecordTimestamp.CreateTime(Timestamp.fromEpochMillis(millis)))
      case 2 => Some(RecordTimestamp.LogAppendTime(Timestamp.fromEpochMillis(millis)))
      case _ => None

  private final class DriverProducer[K, V](handle: NativeProducerHandle, settings: ProducerSettings[F, K, V]) extends KafkaProducer[F, K, V]:
    import handle.*

    private val TopicCreationPoll = 100.millis

    /** A metadata lookup is a round trip against the cluster, so it is bounded the way the administration calls are. */
    private val metadataTimeoutMillis = settings.client.metadataRefreshInterval.toMillis.toInt.min(AdminTimeoutMillis)

    /** Asking about a topic makes the broker create it, which the Java client waits for and librdkafka does not, answering that the topic is unknown
      * while it is being made. So the lookup is made again until the topic is there or its time is up.
      */
    override def partitionsFor(topic: Topic): F[NonEmptySet[Partition]] =
      F.monotonic.flatMap: started =>
        def lookUp: F[NonEmptySet[Partition]] =
          client(readPartitionsFor(client.handle, metadataTimeoutMillis, topic)).recoverWith:
            case failure: KafkaException.BackendFailure
                if failure.code.exists(code => code == ErrorCode.UnknownTopicOrPartition || code == ErrorCode.LeaderNotAvailable) =>
              F.monotonic.flatMap: now =>
                if now - started < metadataTimeoutMillis.millis then F.sleep(TopicCreationPoll) *> lookUp else F.raiseError(failure)
        lookUp

    /** Waits for the batches numbered before the call, flushing the backend in short rounds meanwhile, so it can be cancelled between rounds.
      *
      * A round on a shared queue may serve its reports, so each one counts as a serving and the batches waiting on it look again.
      */
    override def flush: F[Unit] =
      outstanding.get.flatMap: current =>
        val sent   = outstanding.discrete.find(_.open.forall(_ >= current.next)).compile.drain
        val served = if driver.deliveriesShareQueue then deliveries.served.update(_ + 1) else F.unit
        val rounds = (client(driver.flush(client.handle, DeliveryPollTimeoutMillis)) *> served).foreverM[Unit]
        F.whenA(current.open.nonEmpty)(F.race(rounds, sent).void)

    override def produce(records: NonEmptyList[ProducerRecord[K, V]]): F[F[NonEmptyList[Produced[K, V]]]] =
      send(records).flatMap: (refused, reported) =>
        // The caller learns that the complete batch was not accepted, while the prefix accepted before it keeps its supervised cleanup.
        refused.fold(
          F.pure(reported.flatMap(outcomes => attempts(records, outcomes, None).flatMap(each => F.fromEither(each.traverse(_.produced)))))
        )(F.raiseError)

    override def produceAttemptEach(records: NonEmptyList[ProducerRecord[K, V]]): F[F[NonEmptyList[Attempted[K, V]]]] =
      send(records).flatMap: (refused, reported) =>
        refused.traverse:
          case failure: KafkaException => F.pure(failure)
          case other                   => F.raiseError[KafkaException](other)
        .map(refusal => reported.flatMap(attempts(records, _, refusal)))

    /** Enqueues the whole batch in one pass and serves its delivery reports once, so a batch of any size costs a single round trip.
      *
      * It answers why the backend refused a record, where it did, and the effect that reports the records it accepted before that one. The records it
      * found no room for are reported as timed out.
      */
    private def send(records: NonEmptyList[ProducerRecord[K, V]]): F[(Option[Throwable], F[Vector[Either[KafkaException, RecordMetadata]]])] =
      encodeAll(records).flatMap: encoded =>
        F.uncancelable: poll =>
          for
            batch  <- client(driver.batch(encoded.size))
            _      <- owned.update(_ + batch)
            ticket <- outstanding.modify(current => (current.copy(next = current.next + 1, open = current.open + current.next), current.next))
            done = outstanding.update(current => current.copy(open = current.open - ticket))
            // A wait for room that is cancelled leaves the records already enqueued to be delivered and the batch to be released.
            enqueued <- enqueueWaitingForRoom(batch, encoded, poll).attempt.onCancel(superviseBatch(batch, awaitDelivery(batch).guarantee(done)).void)
            unplaced  = enqueued.getOrElse(0)
            delivered = awaitDelivery(batch).guarantee(done) *> client(outcomes(batch, records))
            reported <- superviseBatch(batch, delivered.map(_ ++ Vector.fill(unplaced)(Left(noRoom)))).onError(_ => done)
          yield (enqueued.left.toOption, reported)

    /** Enqueues the records, waiting while the producer has no room for the next one, and answers how many it gave up on.
      *
      * Room opens as the records ahead are delivered, so where deliveries share a queue the wait has it served. Each record waits up to the enqueue
      * timeout, which the Java client waits itself; where it gives up on a record, the ones after it are given up on too. The wait can be cancelled.
      */
    private def enqueueWaitingForRoom(batch: driver.Batch, records: NonEmptyList[EncodedRecord], poll: Poll[F]): F[Int] =
      def from(rest: NonEmptyList[EncodedRecord], waitingSince: FiniteDuration): F[Int] =
        poll(client(driver.enqueue(client.handle, batch, rest))).flatMap: enqueued =>
          NonEmptyList.fromList(rest.toList.drop(enqueued.taken)).fold(F.pure(0)): left =>
            F.monotonic.flatMap: now =>
              val since = if enqueued.taken > 0 then now else waitingSince
              if enqueued.gaveUp || now - since >= settings.enqueueTimeout then F.pure(left.size) else poll(awaitRoom) *> from(left, since)
      F.monotonic.flatMap(from(records, _))

    private def awaitRoom: F[Unit] =
      if driver.deliveriesShareQueue then
        val servedAgain = deliveries.served.get.flatMap(count => deliveries.served.waitUntil(_ > count))
        val failed      = deliveries.failure.get.flatMap(F.raiseError[Unit])
        F.bracket(deliveries.waiting.update(_ + 1))(_ => F.race(servedAgain, failed).void)(_ => deliveries.waiting.update(_ - 1))
      else F.sleep(DeliveryPollTimeoutMillis.millis)

    private def noRoom: KafkaException =
      new KafkaException.BackendFailure(
        s"the producer had no room for the record within the enqueue timeout of ${settings.enqueueTimeout}",
        code = Some(ErrorCode.RequestTimedOut),
        retriable = Some(ErrorCode.RequestTimedOut.retriable)
      )

    private def superviseBatch[A](batch: driver.Batch, result: F[A]): F[F[A]] =
      // Releasing the producer cancels what it supervises, so a delivery waited on after that fails, as the client is closed.
      supervisor.supervise(result.guaranteeCase(_ => releaseBatchWhenComplete(batch)))
        .map(_.joinWith(F.raiseError(new IllegalStateException("the client is closed"))))

    private def releaseBatchWhenComplete(batch: driver.Batch): F[Unit] =
      driver.pending(batch).flatMap: pending =>
        if pending == 0 then owned.modify(current => (current - batch, current.contains(batch))).flatMap(F.whenA(_)(driver.freeBatch(batch)))
        else F.unit

    /** Waits until this batch has all of its delivery reports.
      *
      * Where one queue carries every batch's reports, the batch is counted as waiting, so the queue is served, and it looks again each time it has
      * been. Otherwise the reports arrive on their own and the batch waits for them directly.
      */
    private def awaitDelivery(batch: driver.Batch): F[Unit] =
      if driver.deliveriesShareQueue then
        val delivered = deliveries.served.discrete.evalMap(_ => driver.pending(batch)).find(_ == 0).compile.drain
        val failed    = deliveries.failure.get.flatMap(F.raiseError[Unit])
        F.bracket(deliveries.waiting.update(_ + 1))(_ => F.race(delivered, failed).void)(_ => deliveries.waiting.update(_ - 1))
      else client(driver.awaitDeliveries(batch, DeliveryPollTimeoutMillis)).flatMap(pending => if pending == 0 then F.unit else awaitDelivery(batch))

    /** How the serializers write without an effect, where both do. */
    private val pureSerializers = (settings.keySerializer.pureSerialize, settings.valueSerializer.pureSerialize).tupled

    /** The records encoded in order, failing with the first that cannot be. Where both serializers write without an effect, as this library's own do,
      * the whole batch is encoded in one step instead of a few for each record.
      */
    private def encodeAll(records: NonEmptyList[ProducerRecord[K, V]]): F[NonEmptyList[EncodedRecord]] =
      pureSerializers.fold(records.traverse(encodeRecord)): (keyOf, valueOf) =>
        F.delay:
          records.map: record =>
            refusal(record.timestamp, record.headers) match
              case Some(refused) => throw refused
              case None          =>
                val (topic, headers) = (record.topic, record.headers)
                EncodedRecord(
                  topic,
                  record.partition,
                  record.timestamp,
                  headers,
                  keyOf(topic, headers, record.key),
                  valueOf(topic, headers, record.value)
                )

    private def encodeRecord(record: ProducerRecord[K, V]): F[EncodedRecord] =
      F.defer(refusal(record.timestamp, record.headers).fold(F.unit)(F.raiseError)) *>
        (
          settings.keySerializer.serialize(record.topic, record.headers, record.key),
          settings.valueSerializer.serialize(record.topic, record.headers, record.value)
        ).mapN((key, value) => EncodedRecord(record.topic, record.partition, record.timestamp, record.headers, key, value))

    private def outcomes(batch: driver.Batch, records: NonEmptyList[ProducerRecord[K, V]]): F[Vector[Either[KafkaException, RecordMetadata]]] =
      driver.deliveries(client.handle, batch).flatMap: reported =>
        F.delay(reported.zip(records.toList).map((outcome, record) => outcome.map(metadataOf(_, record.topic))))

    /** Each record with its outcome, where the records past those the backend accepted fail with its refusal. */
    private def attempts(
        records: NonEmptyList[ProducerRecord[K, V]],
        outcomes: Vector[Either[KafkaException, RecordMetadata]],
        refusal: Option[KafkaException]
    ): F[NonEmptyList[Attempted[K, V]]] =
      F.delay:
        def invalid = new KafkaException.InvalidBackendResponse(s"expected ${records.size} delivery reports, got ${outcomes.size}")
        if outcomes.size > records.size then throw invalid
        records.zipWithIndex.map((record, index) => Attempted(record, outcomes.lift(index).orElse(refusal.map(Left(_))).getOrElse(throw invalid)))

    private def metadataOf(delivery: Delivery, topic: Topic): RecordMetadata =
      val partition = Partition.from(delivery.partition).fold(error => throw invalidBackendValue("partition", delivery.partition, error), identity)
      RecordMetadata(
        TopicPartition(topic, partition),
        Option.when(delivery.offset >= 0L)(offset("offset", delivery.offset)),
        Option.when(delivery.timestamp >= 0L)(delivery.timestamp).map(Timestamp.fromEpochMillis)
      )

  /** `sought` is how many seeks of the record's partition had been made when it was polled, and `number` how many times the group had assigned the
    * partition.
    */
  private final case class ReadRecord(record: PolledRecord, lease: Option[Lease], assignment: Long, sought: Long, number: Long)

  /** How many seeks of each partition have been made. A poll and a seek each hold `exclusive`, so every record a poll returns was fetched after the
    * seeks counted when it returns and before any made later.
    */
  private final case class Seeks(exclusive: Mutex[F], made: Ref[F, Map[LeaseKey, Long]])

  private final class DriverConsumer[K, V](
      client: NativeClient,
      settings: ConsumerSettings[F, K, V],
      leases: AssignmentLeases[F],
      hold: RevocationHold[F],
      polled: Channel[F, Chunk[ReadRecord]],
      unread: SignallingRef[F, Int],
      rebalances: Queue[F, Rebalance[driver.Event]],
      assignments: SignallingRef[F, AssignmentReport],
      stopping: Deferred[F, Unit],
      random: Random[F],
      failure: Deferred[F, Throwable],
      seeks: Seeks,
      numbers: Ref[F, Map[LeaseKey, Long]]
  ) extends KafkaConsumer[F, K, V]:

    private val requestTimeoutMillis = settings.requestTimeout.toMillis.toInt
    private val commitTimeoutMillis  = settings.commitTimeout.toMillis.toInt

    private val groupHandle: F[GroupHandle] = client(driver.groupMetadata(client.handle)).widen

    private val offsetCommitter: OffsetCommitter[F] =
      CommitRecovery.recovering(
        new OffsetCommitter[F]:
          /** Offsets with no lease of their own commit only for a partition this consumer holds now. */
          override def commitWithMetadata(offsets: Map[TopicPartition, OffsetAndMetadata]): F[Unit] = leases.current(offsets).flatMap(commitLeased)

          /** Each attempt holds the offsets' leases while it runs, so a revocation waits for a commit already sent. */
          override private[xkafka] def commitLeased(offsets: Map[TopicPartition, (OffsetAndMetadata, Option[Lease])]): F[Unit] =
            leases.holding(offsets.values.map(_._2).toList)(commitOffsets(offsets.view.mapValues(_._1).toMap))

          /** A group is named by the metadata its consumer hands out, which also fences a member the group has already replaced. */
          override private[xkafka] val membership: GroupMembership[F] =
            GroupMembership.Backend(groupHandle, releaseGroupMetadata, Some(committedElsewhere))
        ,
        settings.commitRecovery,
        random
      )

    /** Offsets a transaction committed, which a held revocation waits for as it does for its own commits. */
    private def committedElsewhere(offsets: Map[TopicPartition, OffsetAndMetadata]): F[Unit] =
      hold.committed(offsets.map((topicPartition, offset) => leaseKey(topicPartition) -> offset.offset.value))

    private def releaseGroupMetadata(handle: GroupHandle): F[Unit] =
      handle match
        case GroupMetadata(metadata) => driver.destroyGroupMetadata(metadata)
        case _                       => F.unit

    /** The consumer's single poll, which both its records and its rebalances come from.
      *
      * Kafka clients advance group membership only from this call, so it belongs to the consumer and not to whoever happens to be reading records.
      * Each record is labelled with the lease it was read under, and each rebalance the poll raised is handed to `rebalancing`.
      *
      * Each record is also labelled with the assignment its partition is read under once the poll returns. A partition is assigned again only after
      * its revocation is applied, which follows the poll that raised the revocation, and the records of the new assignment come only from a later
      * poll.
      */
    val pollLoop: Stream[F, Nothing] =
      // Sending outside the permit keeps a full queue from holding the handle that a close is waiting for.
      PollQueue.feed(
        Stream.repeatEval(stopping.tryGet).takeWhile(_.isEmpty)
          .evalMap(_ => (leases.reading(pollOnce)((record, _) => leaseKeyOf(record)), hold.readUnder, numbers.get).tupled)
          .map((read, assignment, assigned) =>
            Chunk.from(read.map { case ((record, sought), lease) =>
              val key = leaseKeyOf(record)
              ReadRecord(record, lease, assignment(key), sought, assigned.getOrElse(key, 0L))
            })
          ).filter(_.nonEmpty).evalTap(admitted),
        polled,
        failure
      )

    /** Waits, before a poll's records join the queue, while `maxPollRecords` records or more wait there unread, so that a consumer whose records go
      * unread stops polling, and leaves its group once its poll interval passes, as a Java consumer that is not polled does. A consumer whose records
      * are read, however slowly, or that holds only a few unread, polls on and takes its part in each rebalance.
      */
    private def admitted(reads: Chunk[ReadRecord]): F[Unit] = unread.waitUntil(_ < settings.maxPollRecords) *> unread.update(_ + reads.size)

    /** The polls in the queue as they are taken from it, their records no longer counted as unread. */
    private def taken: Stream[F, Chunk[ReadRecord]] = PollQueue.read(polled, failure).evalTap(reads => unread.update(_ - reads.size))

    /** A rebalance taken from the driver has to be applied before the consumer can close, so taking one and queueing it for `rebalancing` is never
      * cut apart by a cancellation, which costs a release at most one poll. Each record comes with how many seeks of its partition it follows.
      */
    private def pollOnce: F[List[(PolledRecord, Long)]] =
      seeks.exclusive.lock.surround:
        F.uncancelable(_ =>
          client(poll.product(driver.takeRebalances(client.handle))).flatMap((records, taken) => taken.traverse_(rebalances.offer).as(records))
        ).product(seeks.made.get).map((records, made) => records.map(record => record -> made.getOrElse(leaseKeyOf(record), 0L)))

    /** Applies each rebalance in the order the poll raised it.
      *
      * A revocation ends its leases and waits for any transaction still recording an offset under one of them before it is applied, and until then
      * the group cannot hand those partitions to another member. Polling carries on meanwhile. Whatever is cancelled or left is still applied,
      * because the close cannot finish while a rebalance is waiting: a rebalance taken from the queue is applied even when the stream is cancelled
      * before it gets to it, and the ones still queued are applied as the stream ends.
      */
    val rebalancing: Stream[F, Nothing] =
      Stream.repeatEval(F.uncancelable(poll => poll(rebalances.take).flatMap(rebalanced(poll)))).drain.onFinalize(applyQueued)

    /** Applies the rebalances still queued, with no starting offsets chosen. */
    def applyQueued: F[Unit] =
      rebalances.tryTakeN(None).flatMap(_.traverse_(taken => client(driver.applyRebalance(client.handle, taken.event, Vector.empty))))

    /** Each rebalance says how it changes the assignment, which is reported once it is applied. */
    private def rebalanced(poll: Poll[F])(taken: Rebalance[driver.Event]): F[Unit] =
      Ref.of[F, Vector[StartAt]](Vector.empty).flatMap: starts =>
        val named                                                  = taken.partitions.flatMap(topicPartition).toSet
        val leasing: F[Set[TopicPartition] => Set[TopicPartition]] =
          taken.kind match
            case 1 => assigned(taken.partitions).flatMap: cooperative =>
                starting(taken.partitions).flatMap(starts.set).as(held => if cooperative then held ++ named else named)
            case 0 => handOver(taken.partitions) *> leases.revoke(taken.partitions).as(_ -- named)
            // Partitions the group has already given away can commit nothing more, so no commit is waited for, only a transaction already sending
            // offsets for them, which its timeout bounds.
            case 2 => hold.lose(taken.partitions) *> leases.revoke(taken.partitions).as(_ -- named)
            // Anything else clears the assignment to resynchronise, which loses what is assigned, as a lost assignment does, and ends every lease.
            case _ => assignments.get.map(_.assigned.toList.map(leaseKey)).flatMap(all => hold.lose(all) *> leases.revoke(all)) *>
                leases.assign(Nil, replacing = true).as(_ => Set.empty)
        val applying = starts.get.flatMap(chosen => client(driver.applyRebalance(client.handle, taken.event, chosen)))
        // Applied and reported holding the lock a poll holds, so no poll returns the records of an assignment before it is reported.
        poll(leasing).attempt.onCancel(seeks.exclusive.lock.surround(applying)).flatMap: leased =>
          seeks.exclusive.lock.surround(applying *> leased.liftTo[F].flatMap(reported))

    /** The assignment the applied rebalances made, with the numbers they gave its partitions. Both change only here, together with the leases, so a
      * partition is reported once this consumer can commit for it, and not before: the Java consumer already reports the partitions a rebalance
      * assigns while its listener waits for this one to apply them.
      */
    private def reported(change: Set[TopicPartition] => Set[TopicPartition]): F[Unit] =
      numbers.get.flatMap: held =>
        val numbered = held.flatMap((key, number) => topicPartition(key).map(_ -> number))
        assignments.update(current => AssignmentReport(change(current.assigned), numbered))

    /** Where the application starts the partitions just assigned. Where it fails, so does the record stream, and the partitions start where they
      * would.
      */
    private def starting(partitions: List[LeaseKey]): F[Vector[StartAt]] =
      startsFor(settings.startingOffsets, partitions.flatMap(topicPartition).toSet).handleErrorWith(error => failure.complete(error).as(Vector.empty))

    /** Leases and numbers the partitions just assigned, and tells whether they join the assignment or, under the eager protocol, replace it. */
    private def assigned(partitions: List[LeaseKey]): F[Boolean] =
      client(driver.cooperative(client.handle)).flatTap(cooperative => leases.assign(partitions, replacing = !cooperative)) <*
        hold.assign(partitions) <* numbers.update(held => held ++ partitions.map(key => key -> (held.getOrElse(key, 0L) + 1L)))

    /** With rebalance-safe commits, waits for the records handed out of revoked partitions to be committed.
      *
      * The partitions are paused meanwhile, so the backend fetches none of their records only to drop them, and resumed before the revocation is
      * applied. librdkafka keeps a pause across a revocation, so a partition the group later gives back would otherwise stay paused.
      */
    private def handOver(partitions: List[LeaseKey]): F[Unit] =
      settings.rebalanceSafeCommits.traverse_ : safe =>
        val named   = partitions.flatMap(topicPartition).toVector
        val pausing = F.whenA[Unit](named.nonEmpty)
        for
          _           <- pausing(client(driver.pause(client.handle, named)))
          uncommitted <- hold.revoke(partitions).guarantee(pausing(client(driver.resume(client.handle, named))))
          _           <- hold.revoked(partitions)
          failing = safe.atLimit == RebalanceSafeCommits.AtLimit.Fail && uncommitted.nonEmpty
          _ <- F.whenA(failing)(failure.complete(new KafkaException.UncommittedRevocation(uncommitted.flatMap(topicPartition))).void)
        yield ()

    override def stopConsuming: F[Unit] = stopping.complete(()).attempt.void

    /** Each poll's records are handed out together, as the Java client hands them out, so what follows is checked when a poll's records are, not as
      * each is read. A record of a partition being revoked, or read under an assignment the group has since replaced, is dropped and not handed out,
      * where the revocation waits for what was handed out to be committed. With fencing, so is one read under a lease that has since ended, which no
      * commit could be taken for, the group having given it to another member. So is a record fetched before a seek of its partition.
      */
    override val records: Stream[F, CommittableConsumerRecord[F, K, V]] =
      taken.evalMap(reads => handedOut(reads).flatMap(decodeAll)).flatMap(Stream.chunk)

    // Counted as handed out only once the partition's stream hands them out, so one dropped before then is not waited for.
    override private[xkafka] val routedRecords: Stream[F, CommittableConsumerRecord[F, K, V]] =
      taken.evalMap(reads => stillHeldOf(reads).flatMap(decodeAll)).flatMap(Stream.chunk)

    /** The records of a poll that are still held, as [[stillHeld]] tells them, each read under the same seeks and leases. */
    private def stillHeldOf(reads: Chunk[ReadRecord]): F[Chunk[ReadRecord]] =
      (seeks.made.get, leases.held).mapN: (made, current) =>
        reads.filter: read =>
          val key = leaseKeyOf(read.record)
          made.getOrElse(key, 0L) == read.sought && (!settings.assignmentFencing || read.lease.exists(lease => current(key).contains(lease)))

    /** The records of a poll that are still held and may be handed out, recorded as handed out together, as [[handingOut]] tells them one by one. */
    private def handedOut(reads: Chunk[ReadRecord]): F[Chunk[ReadRecord]] =
      stillHeldOf(reads).flatMap: held =>
        hold.handOutAll(held.map(read => (leaseKeyOf(read.record), read.assignment, read.record.offset + 1L)))
          .map(kept => held.zip(kept).collect { case (read, true) => read })

    private def stillHeld(read: ReadRecord): F[Boolean] = (sinceLastSeek(read), leased(read)).mapN(_ && _)

    private def handingOut(read: ReadRecord): F[Boolean] =
      stillHeld(read).ifM(hold.handOut(leaseKeyOf(read.record), read.assignment, read.record.offset + 1L), F.pure(false))

    /** Whether the record's lease is still current, where fencing gives records leases. */
    private def leased(read: ReadRecord): F[Boolean] =
      if settings.assignmentFencing then leases.held.map(current => read.lease.exists(lease => current(leaseKeyOf(read.record)).contains(lease)))
      else F.pure(true)

    private def sinceLastSeek(read: ReadRecord): F[Boolean] = seeks.made.get.map(_.getOrElse(leaseKeyOf(read.record), 0L) == read.sought)

    /** What the applied rebalances assigned, as `assignmentChanges` reports it, so the partitions named are the ones this consumer can commit for.
      * Like every other call, it is refused once the consumer has closed.
      */
    override def assignment: F[Set[TopicPartition]] = client(assignments.get.map(_.assigned))

    override val assignmentChanges: Stream[F, Set[TopicPartition]] =
      assignments.discrete.map(_.assigned).changes.concurrently(Stream.exec(failure.get.flatMap(F.raiseError[Unit])))

    // Told apart by their numbers, not by the partitions alone: a partition revoked and assigned again between two looks shows only its later
    // number, in an assignment of the same partitions.
    override private[xkafka] def numbersAssignments: Boolean = true

    override private[xkafka] def assignmentReports: Stream[F, AssignmentReport] =
      assignments.discrete.changes.concurrently(Stream.exec(failure.get.flatMap(F.raiseError[Unit])))

    override def committed(topicPartitions: Set[TopicPartition]): F[Map[TopicPartition, Option[OffsetAndMetadata]]] =
      if topicPartitions.isEmpty then F.pure(Map.empty)
      else
        val entries = topicPartitions.toVector
        client(driver.committed(client.handle, entries, requestTimeoutMillis)).flatMap(paired(entries, _))
          .flatMap(values => F.delay(values.map((tp, value) => tp -> Option.when(value.offset >= 0L)(stored(value))).toMap))

    override def beginningOffsets(topicPartitions: Set[TopicPartition]): F[Map[TopicPartition, Offset]] =
      boundaryOffsets(topicPartitions, "beginning offset", (low, _) => low)

    override def endOffsets(topicPartitions: Set[TopicPartition]): F[Map[TopicPartition, Offset]] =
      boundaryOffsets(topicPartitions, "end offset", (_, high) => high)

    override def offsetsForTimes(timestampsToSearch: Map[TopicPartition, Timestamp]): F[Map[TopicPartition, Option[Offset]]] =
      if timestampsToSearch.isEmpty then F.pure(Map.empty)
      else
        val entries = timestampsToSearch.toVector
        before1970(timestampsToSearch.values.toList) *> client(driver.offsetsForTimes(client.handle, entries, requestTimeoutMillis))
          .flatMap(paired(entries, _)).flatMap: values =>
            F.delay(values.map { case ((tp, _), value) => tp -> Option.when(value >= 0L)(offset("timestamp offset", value)) }.toMap)

    override def partitionsFor(topic: Topic): F[NonEmptySet[Partition]] = client(readPartitionsFor(client.handle, requestTimeoutMillis, topic))

    override def listTopics: F[Map[Topic, NonEmptySet[Partition]]] = client(readTopics(client.handle, requestTimeoutMillis))

    override def seek(topicPartition: TopicPartition, offset: Offset): F[Unit] = seekEach(List(topicPartition), offset.value)

    override def seekToBeginning(topicPartitions: Set[TopicPartition]): F[Unit] = seekEach(topicPartitions.toList, BeginningOffset)

    override def seekToEnd(topicPartitions: Set[TopicPartition]): F[Unit] = seekEach(topicPartitions.toList, EndOffset)

    /** Each seek is counted once the driver has made it, and before any poll after it, so that the records fetched before it are dropped. Every
      * driver drops what it has fetched itself, so only the records already polled are left to drop.
      */
    private def seekEach(topicPartitions: List[TopicPartition], offset: Long): F[Unit] =
      seeks.exclusive.lock.surround:
        F.uncancelable(_ =>
          topicPartitions.traverse_ : topicPartition =>
            client(driver.seek(client.handle, topicPartition, offset, requestTimeoutMillis)) *>
              seeks.made.update(made => made.updated(leaseKey(topicPartition), made.getOrElse(leaseKey(topicPartition), 0L) + 1L))
        )

    override def position(topicPartition: TopicPartition): F[Option[Offset]] =
      client(driver.positions(client.handle, Vector(topicPartition))).flatMap: values =>
        F.delay(values.headOption.filter(_ >= 0L).map(offset("position", _)))

    private def poll: F[List[PolledRecord]] =
      driver.poll(client.handle, settings.pollTimeout.toMillis.toInt, settings.maxPollRecords).map(_.records).recover:
        // librdkafka reports a subscribed topic that does not exist yet through the poll, and the topic can still be
        // created afterwards, so this keeps polling for it.
        case failure: KafkaException.BackendFailure if failure.code.contains(ErrorCode.UnknownTopicOrPartition) => Nil

    private val pureDeserializers = (settings.keyDeserializer.pureDeserialize, settings.valueDeserializer.pureDeserialize).tupled

    /** Decodes a poll's records in order, failing with the first that cannot be. What its records share, as they share a few topics and leases, is
      * built once: each topic name checked, and each lease's membership. Where both deserializers read without an effect, as this library's own do,
      * the whole poll is decoded in one step instead of a few for each record.
      */
    private def decodeAll(reads: Chunk[ReadRecord]): F[Chunk[CommittableConsumerRecord[F, K, V]]] =
      pureDeserializers match
        case Some((keyOf, valueOf)) => F.delay:
            val (topics, memberships) = (topicsOf(reads), membershipsOf(reads))
            reads.map: read =>
              val source  = read.record
              val checked = reported(read, topics(source.topic))
              val key     = valid(keyOf(checked._1, source.headers, source.key))
              built(read, checked, memberships(read.lease), key, valid(valueOf(checked._1, source.headers, source.value)))
        case None => F.delay((topicsOf(reads), membershipsOf(reads))).flatMap: (topics, memberships) =>
            reads.traverse(read => decode(read, topics(read.record.topic), memberships(read.lease)))

    private def topicsOf(reads: Chunk[ReadRecord]): Map[String, Either[KafkaException, Topic]] =
      reads.foldLeft(Map.empty[String, Either[KafkaException, Topic]])((checked, read) =>
        val name = read.record.topic
        if checked.contains(name) then checked else checked.updated(name, Topic.from(name).leftMap(invalidBackendValue("topic", name, _)))
      )

    /** What a transaction records the offsets read under each lease against, one for all the poll's records read under it. */
    private def membershipsOf(reads: Chunk[ReadRecord]): Map[Option[Lease], GroupMembership[F]] =
      reads.foldLeft(Map.empty[Option[Lease], GroupMembership[F]])((built, read) =>
        if built.contains(read.lease) then built
        else
          built.updated(read.lease, leases.membership(DriverConsumer.this, read.lease, groupHandle, releaseGroupMetadata, Some(committedElsewhere)))
      )

    private def valid[A](result: Either[Throwable, A]): A = result.fold(error => throw error, identity)

    /** What the backend reported of `read`, which only an invalid answer fails, by throwing. */
    private def reported(read: ReadRecord, checked: Either[KafkaException, Topic]): (Topic, Partition, Offset, Offset, Option[LeaderEpoch]) =
      val source = read.record
      val offset = valid(Offset.from(source.offset).leftMap(invalidBackendValue("offset", source.offset, _)))
      (
        valid(checked),
        valid(Partition.from(source.partition).leftMap(invalidBackendValue("partition", source.partition, _))),
        offset,
        valid(offset.next.leftMap(invalidBackendValue("next offset", source.offset, _))),
        epoch("leader epoch", source.leaderEpoch)
      )

    private def decode(
        read: ReadRecord,
        checked: Either[KafkaException, Topic],
        membership: GroupMembership[F]
    ): F[CommittableConsumerRecord[F, K, V]] =
      val source = read.record
      for
        // The checks of what the backend reported in one step.
        reported <- F.delay(reported(read, checked))
        key      <- settings.keyDeserializer.deserialize(reported._1, source.headers, source.key)
        value    <- settings.valueDeserializer.deserialize(reported._1, source.headers, source.value)
      yield built(read, reported, membership, key, value)

    private def built(
        read: ReadRecord,
        reported: (Topic, Partition, Offset, Offset, Option[LeaderEpoch]),
        shared: GroupMembership[F],
        key: K,
        value: V
    ): CommittableConsumerRecord[F, K, V] =
      val (topic, partition, offset, portableNextOffset, leaderEpoch) = reported

      val source         = read.record
      val topicPartition = TopicPartition(topic, partition)
      val record         =
        ConsumerRecord(
          topicPartition,
          offset,
          source.timestamp.flatMap(recordTimestamp(source.timestampType, _)),
          key,
          value,
          source.headers,
          leaderEpoch,
          source.key.map(_.size),
          source.value.map(_.size)
        )
      val committable =
        new CommittableOffset[F]:
          override val topicPartition: TopicPartition = record.topicPartition

          override val nextOffset: Offset = portableNextOffset

          override val leaderEpoch: Option[LeaderEpoch] = record.leaderEpoch

          override val committer: OffsetCommitter[F] = offsetCommitter

          override private[xkafka] val lease: Option[Lease] = read.lease

          // Neither a lease that has ended nor a seek made since the record was fetched lets it be handed out, as `records` hands out none such.
          // Built only when asked for, by a partition's stream: the plain record stream hands out a poll's records without them.
          override private[xkafka] def stillHeld: Option[F[Boolean]] = Some(DriverConsumer.this.stillHeld(read))

          override private[xkafka] def handingOut: Option[F[Boolean]] = Some(DriverConsumer.this.handingOut(read))

          override private[xkafka] val assignment: Option[Long] = Some(read.number)

          override private[xkafka] val membership: GroupMembership[F] = shared

      CommittableConsumerRecord(record, committable)

    // A member removed from a group it alone was in may find the group gone, which the broker answers as GROUP_ID_NOT_FOUND; it is a member of no
    // group, as where others stay, so it is reported as UNKNOWN_MEMBER_ID, as the Java client reports it on every backend.
    private def commitOffsets(offsets: Map[TopicPartition, OffsetAndMetadata]): F[Unit] =
      if offsets.isEmpty then F.unit
      else
        client(driver.commit(client.handle, offsets.toVector, commitTimeoutMillis)).adaptError {
          case gone: KafkaException.BackendFailure if gone.code.contains(ErrorCode.GroupIdNotFound) =>
            new KafkaException.BackendFailure(
              gone.detail,
              Some(ErrorCode.UnknownMemberId),
              Some(ErrorCode.UnknownMemberId.retriable),
              gone.fatal,
              cause = gone
            )
        } *> committedElsewhere(offsets)

    override val pausing: PartitionPausing[F] =
      new PartitionPausing.Backend[F]:
        override def pause(topicPartitions: Set[TopicPartition]): F[Unit] =
          if topicPartitions.isEmpty then F.unit else client(driver.pause(client.handle, topicPartitions.toVector))

        override def resume(topicPartitions: Set[TopicPartition]): F[Unit] =
          if topicPartitions.isEmpty then F.unit else client(driver.resume(client.handle, topicPartitions.toVector))

    private def boundaryOffsets(topicPartitions: Set[TopicPartition], field: String, select: (Long, Long) => Long): F[Map[TopicPartition, Offset]] =
      if topicPartitions.isEmpty then F.pure(Map.empty)
      else
        client(topicPartitions.toList.traverse(tp => driver.watermarks(client.handle, tp, requestTimeoutMillis).map(tp -> _))).flatMap: bounds =>
          F.delay(bounds.map { case (tp, (low, high)) => tp -> offset(field, select(low, high)) }.toMap)
