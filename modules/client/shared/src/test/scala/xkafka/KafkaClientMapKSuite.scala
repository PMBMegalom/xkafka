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

import cats.arrow.FunctionK
import cats.data.{EitherT, NonEmptyList, NonEmptyMap, NonEmptySet}
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import cats.tagless.{FunctorK, InvariantK}
import fs2.{Chunk, Stream}
import internal.streams.{Task, TaskInput, TaskState}
import munit.CatsEffectSuite
import streams.{
  ApplicationId, Endpoint, Forward, KafkaStreams, KeyValueStore, KStream, Named, Pipeline, Processor, Query, QueryProblem, Store, StreamsPhase,
  StreamsSettings, StreamsState, Topology
}

final class KafkaClientMapKSuite extends CatsEffectSuite:
  private type ErrorIO[A] = EitherT[IO, String, A]

  private val ioToErrorIO: FunctionK[IO, ErrorIO] =
    new FunctionK[IO, ErrorIO]:
      override def apply[A](value: IO[A]): ErrorIO[A] = EitherT.liftF(value)

  private val errorIOToIO: FunctionK[ErrorIO, IO] =
    new FunctionK[ErrorIO, IO]:
      override def apply[A](value: ErrorIO[A]): IO[A] = value.value.flatMap(_.leftMap(new RuntimeException(_)).liftTo[IO])

  test("a program with processors runs in another effect through its instance, its stores coming back to the effect its handlers were written in"):
    val text    = Serde.utf8[IO]
    val topic   = Topic.from("in").toOption.get
    val tally   = KeyValueStore.of(Store("tally"), text, Serde.long[IO])
    val program =
      KStream(Named("read-1"), topic, text, text).process(
        Named("proc-1"),
        Processor.withStore(tally): kept =>
          Processor.onRecord: record =>
            kept.get(record.key).flatMap: seen =>
              val total = seen.getOrElse(0L) + 1L
              kept.put(record.key, total).as(List(record.withValue(total)))
      ).to(Named("write-1"), topic, text, Serde.long[IO])
    val mapped =
      InvariantK[Topology]
        .imapK(Topology.of(InvariantK[Pipeline].imapK(program)(FunctionK.id[IO])(FunctionK.id[IO])).orFail)(ioToErrorIO)(errorIOToIO)
    val read = TaskInput(Some(Chunk.array("a".getBytes)), Some(Chunk.array("v".getBytes)), 1000L, Headers.empty, "in", 0, 0L)
    val ran  =
      for
        task   <- Task.inMemory[ErrorIO]("app", mapped.subtopologies.head, 0)
        first  <- task.process(TaskState.empty, read, 0L)
        second <- task.process(first._1, read, 0L)
      yield second._2.filter(_.topic == topic).flatMap(_.value).map(value => BigInt(value.toArray).toLong)
    ran.value.map(assertEquals(_, Right(Vector(2L))))

  test("a running application and a serde change effect through their instances"):
    val streams =
      new KafkaStreams[IO]:
        def run: IO[Unit]                                                                     = IO.unit
        def state: Stream[IO, StreamsState]                                                   = Stream.empty
        def query[A](query: Query[IO, A], allowStandby: Boolean): IO[Either[QueryProblem, A]] = IO.pure(Left(QueryProblem.Rebalancing))
        def answer(request: Chunk[Byte]): IO[Chunk[Byte]]                                     = IO.pure(request ++ request)
    val text   = FunctorK[[F[_]] =>> Serde[F, String]].mapK(Serde.utf8[IO])(ioToErrorIO)
    val topic  = Topic.from("in").toOption.get
    val mapped = InvariantK[KafkaStreams].imapK(streams)(ioToErrorIO)(errorIOToIO)
    (mapped.run.value, mapped.answer(Chunk(1.toByte)).value, text.serializer.serialize(topic, Headers.empty, "a").value).tupled.map:
      (ran, answered, written) =>
        assertEquals(ran, Right(()))
        assertEquals(answered, Right(Chunk(1.toByte, 1.toByte)))
        assertEquals(written, Right(Some(Chunk.array("a".getBytes))))

  test("the way a client is given to reach other members changes effect with the client, back to the effect the client runs in"):
    val settings =
      StreamsSettings.from(ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get, ApplicationId.from("app").toOption.get).toOption.get
    val program =
      KStream(Named("read"), Topic.from("in").toOption.get, Serde.utf8[ErrorIO], Serde.utf8[ErrorIO])
        .to(Named("write"), Topic.from("out").toOption.get, Serde.utf8[ErrorIO], Serde.utf8[ErrorIO])
    val forward: Forward[ErrorIO] = (to, request) => EitherT.leftT(s"asked ${to.host} with ${request.size} bytes")
    sourceRecording(_ => IO.unit).imapK(ioToErrorIO)(errorIOToIO).streams(settings, Topology.of(program).orFail, forward)
      .use(_.answer(Chunk(1.toByte, 2.toByte))) // Going back to the client's effect, the forward's refusal becomes a failure there.
      .value.attempt.map(answered => assertEquals(answered.left.toOption.map(_.getMessage), Some("asked member with 2 bytes")))

  test("a transactional producer changes effect through its instance, its transaction going both ways"):
    val topic  = Topic.from("in").toOption.get
    val record = ProducerRecord(topic, "k", "v")
    val inside =
      new Transaction[IO, String, String]:
        def produce(records: NonEmptyList[ProducerRecord[String, String]]): IO[NonEmptyList[Produced[String, String]]] =
          IO.raiseError(new RuntimeException(s"produced ${records.size}"))
        def commitOffsets(batch: CommittableOffsetBatch[IO]): IO[Unit] = IO.unit
    val source =
      new KafkaTransactionalProducer[IO, String, String]:
        def transactionally[A](use: Transaction[IO, String, String] => IO[A]): IO[A] = use(inside)
    val mapped      = InvariantK[[F[_]] =>> KafkaTransactionalProducer[F, String, String]].imapK(source)(ioToErrorIO)(errorIOToIO)
    val transaction = InvariantK[[F[_]] =>> Transaction[F, String, String]].imapK(inside)(ioToErrorIO)(errorIOToIO)
    val one         = NonEmptyList.one(record)
    (mapped.transactionally(_.produce(one)).value.attempt, transaction.produce(one).value.attempt).tupled.map: (through, direct) =>
      assertEquals(through.left.map(_.getMessage).map(_ => ()), Left("produced 1"))
      assertEquals(direct.left.map(_.getMessage).map(_ => ()), Left("produced 1"))

  test("a transaction transformed between effects records offsets against the group they came from"):
    val topic           = Topic.from("events").toOption.get
    val clientSettings  = ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get
    val transactionalId = TransactionalId.from("writer").toOption.get
    val serializer      = Serializer.const[ErrorIO, String](Some(Chunk.array(Array[Byte](1))))
    val settings        = TransactionalProducerSettings.from(clientSettings, transactionalId, serializer, serializer).toOption.get
    val record          = ProducerRecord(topic, "key", "value")

    val committer =
      new OffsetCommitter[ErrorIO]:
        override def commitWithMetadata(offsets: Map[TopicPartition, OffsetAndMetadata]): ErrorIO[Unit] = EitherT.pure(())

        override private[xkafka] val membership: GroupMembership[ErrorIO] =
          GroupMembership.Backend(EitherT.pure(TestGroupHandle("workers")), _ => EitherT.pure(()))

    IO.ref(List.empty[GroupHandle]).flatMap: seen =>
      val client = sourceRecording(value => seen.update(_ :+ value)).imapK(ioToErrorIO)(errorIOToIO)
      val batch  = CommittableOffsetBatch.empty[ErrorIO].updated(committableOffset(topic, committer))

      client.transactionalProducer(settings)
        .use(producer => producer.transactionally(transaction => transaction.produce(NonEmptyList.one(record)) *> transaction.commitOffsets(batch)))
        .value.flatMap(result => seen.get.map(result -> _))
    .map: (result, recorded) =>
      assertEquals(result, Right(()))
      assertEquals(recorded, List(TestGroupHandle("workers")))

  private val broker = Broker(BrokerId.from(1).toOption.get, "localhost", 9092, None)

  private val cluster = ClusterDescription("cluster", Some(broker), NonEmptySet.one(broker))

  private val topicDescription =
    TopicDescription(
      TopicId("AAAAAAAAAAAAAAAAAAAAAQ"),
      internal = false,
      NonEmptyMap.one(Partition.from(0).toOption.get, PartitionDescription(Some(broker.id), NonEmptyList.one(broker.id), List(broker.id)))
    )

  /** Stands in for a backend's own handle, which only that backend can name. */
  private final case class TestGroupHandle(group: String) extends GroupHandle

  private def committableOffset(topic: Topic, from: OffsetCommitter[ErrorIO]): CommittableOffset[ErrorIO] =
    new CommittableOffset[ErrorIO]:
      override val topicPartition: TopicPartition      = TopicPartition(topic, Partition.from(0).toOption.get)
      override val nextOffset: Offset                  = Offset.from(1L).toOption.get
      override val committer: OffsetCommitter[ErrorIO] = from

  private val refusing: List[(String, KStream.Unkeyed[ErrorIO, String, String] => KStream.Unkeyed[ErrorIO, String, String])] =
    List(
      "evalMapValues" -> (_.evalMapValues(Named("eval-map-values-1"))(_ => EitherT.leftT[IO, String]("refused"))),
      "evalFilter"    -> (_.evalFilter(Named("eval-filter-1"))((_, _) => EitherT.leftT[IO, Boolean]("refused"))),
      "evalMap"       -> (_.evalMap(Named("eval-map-1"))((_, _) => EitherT.leftT[IO, (String, String)]("refused")))
    )

  for (name, refuse) <- refusing do
    test(s"a streams program transformed between effects runs its effects in the source effect, and its state comes back: $name"):
      streamsRefused(refuse)

  private def streamsRefused(refuse: KStream.Unkeyed[ErrorIO, String, String] => KStream.Unkeyed[ErrorIO, String, String]) =
    val text     = Serde.utf8[ErrorIO]
    val topic    = Topic.from("in").toOption.get
    val program  = refuse(KStream(Named("read-1"), topic, text, text)).to(Named("write-1"), topic, text, text)
    val settings = StreamsSettings.from(ClientSettings.from(NonEmptyList.one("localhost:9092")).orFail, ApplicationId.from("app").orFail).orFail
    val running  = source.imapK(ioToErrorIO)(errorIOToIO).streams(settings, Topology.of(program).orFail)
    val observed =
      running.use(streams =>
        EitherT.liftF[IO, String, (Either[Throwable, Either[String, Unit]], Either[String, List[StreamsState]])](
          (streams.run.value.attempt, streams.state.compile.toList.value).tupled
        )
      )
    observed.value.map: result =>
      val (ran, states) = result.toOption.get
      assertEquals(ran.left.toOption.map(_.getMessage), Some("refused"))
      assertEquals(states, Right(List(StreamsState(StreamsPhase.Running, Nil))))

  test("KafkaClient transforms settings, resources, and returned algebras between effects"):
    val topic            = Topic.from("events").toOption.get
    val group            = ConsumerGroup.from("workers").toOption.get
    val client           = source.imapK(ioToErrorIO)(errorIOToIO)
    val serializer       = Serializer.const[ErrorIO, String](Some(Chunk.array(Array[Byte](1))))
    val deserializer     = Deserializer.instance[ErrorIO, String]((_, _, _) => EitherT.rightT("value"))
    val clientSettings   = ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get
    val producerSettings = ProducerSettings.from(clientSettings, serializer, serializer).toOption.get
    val consumerSettings = ConsumerSettings.from(clientSettings, group, deserializer, deserializer).toOption.get
    val record           = ProducerRecord(topic, "key", "value")
    val partition        = TopicPartition(topic, Partition.from(0).toOption.get)
    val offset           = Offset.from(3L).toOption.get
    val cut              = NonEmptyMap.one(partition, offset)

    for
      produced  <- client.producer(producerSettings).use(_.produceAndAwait(NonEmptyList.one(record))).value
      consumed  <- client.consumer(consumerSettings, Selection.Topics(NonEmptySet.one(topic))).use(_.records.compile.drain).value
      described <- client.admin(clientSettings).use(admin => admin.describeCluster.product(admin.describeTopics(NonEmptySet.one(topic)))).value
      deleted   <- client.admin(clientSettings).use(_.deleteRecords(cut)).value
      inspected <- client.admin(clientSettings).use(_.describeTopicConfigurations(NonEmptySet.one(topic))).value
      changed   <-
        client.admin(clientSettings).use: admin =>
          admin.alterTopicConfigurations(NonEmptyMap.one(topic, NonEmptyMap.one("retention.ms", ConfigurationChange.Set("1000"))))
            .product(admin.electPreferredLeaders(NonEmptySet.one(partition)))
        .value
      groups <-
        client.admin(clientSettings).use: admin =>
          (
            admin.listConsumerGroups,
            admin.describeConsumerGroups(NonEmptySet.one(group)),
            admin.listConsumerGroupOffsets(group),
            admin.listConsumerGroupOffsets(group, NonEmptySet.one(partition)),
            admin.alterConsumerGroupOffsets(group, NonEmptyMap.one(partition, OffsetAndMetadata(offset))),
            admin.deleteConsumerGroupOffsets(group, NonEmptySet.one(partition)),
            admin.deleteConsumerGroups(NonEmptySet.one(group))
          ).tupled
        .value
    yield
      assertEquals(produced, Right(NonEmptyList.one(Produced(record, metadataOf(record)))))
      assertEquals(consumed, Right(()))
      assertEquals(described, Right((cluster, NonEmptyMap.one(topic, Right(topicDescription)))))
      assertEquals(deleted, Right(cut.map(Right(_))))
      assertEquals(inspected, Right(NonEmptyMap.one(topic, Right(TopicConfiguration(Map.empty)))))
      assertEquals(changed, Right((NonEmptyMap.one(topic, Right(())), NonEmptyMap.one(partition, Right(())))))
      assertEquals(
        groups,
        Right((
          Map(group -> ConsumerGroupState.Stable),
          NonEmptyMap.one(group, Right(ConsumerGroupDescription(ConsumerGroupState.Empty, true, None, None, Nil))),
          Map(partition -> OffsetAndMetadata(offset)),
          NonEmptyMap.one(partition, None),
          NonEmptyMap.one(partition, Right(())),
          NonEmptyMap.one(partition, Right(())),
          NonEmptyMap.one(group, Right(()))
        ))
      )

  private val source: KafkaClient[IO] = sourceRecording(_ => IO.unit)

  private def metadataOf(record: ProducerRecord[?, ?]): RecordMetadata =
    RecordMetadata(TopicPartition(record.topic, Partition.from(0).toOption.get), None, None)

  private def sourceRecording(record: GroupHandle => IO[Unit]): KafkaClient[IO] =
    new KafkaClient[IO]:
      override def transactionalProducer[K, V](
          settings: TransactionalProducerSettings[IO, K, V]
      ): Resource[IO, KafkaTransactionalProducer[IO, K, V]] =
        Resource.pure:
          new KafkaTransactionalProducer[IO, K, V]:
            override def transactionally[A](use: Transaction[IO, K, V] => IO[A]): IO[A] =
              use:
                new Transaction[IO, K, V]:
                  override def produce(records: NonEmptyList[ProducerRecord[K, V]]): IO[NonEmptyList[Produced[K, V]]] =
                    IO.pure(records.map(record => Produced(record, metadataOf(record))))

                  override def commitOffsets(batch: CommittableOffsetBatch[IO]): IO[Unit] =
                    batch.offsets.toList.traverse_ { (committer, _) =>
                      committer.membership.handle.fold(IO.raiseError[Unit](new IllegalStateException("no membership")))(_.acquire.flatMap(record))
                    }

      override def producer[K, V](settings: ProducerSettings[IO, K, V]): Resource[IO, KafkaProducer[IO, K, V]] =
        Resource.pure:
          new KafkaProducer[IO, K, V]:
            override def produce(records: NonEmptyList[ProducerRecord[K, V]]): IO[IO[NonEmptyList[Produced[K, V]]]] =
              val first = records.head
              (
                settings.keySerializer.serialize(first.topic, first.headers, first.key),
                settings.valueSerializer.serialize(first.topic, first.headers, first.value)
              ).tupled.as(IO.pure(records.map(record => Produced(record, metadataOf(record)))))

            override def produceAttemptEach(records: NonEmptyList[ProducerRecord[K, V]]): IO[IO[NonEmptyList[Attempted[K, V]]]] =
              produce(records).map(_.map(_.map(produced => Attempted(produced.record, Right(produced.metadata)))))

            override def flush: IO[Unit] = IO.unit

            override def partitionsFor(value: Topic): IO[NonEmptySet[Partition]] = IO.pure(NonEmptySet.one(Partition.from(0).toOption.get))

      override def streams(settings: StreamsSettings, topology: Topology[IO]): Resource[IO, KafkaStreams[IO]] =
        streams(settings, topology, (_, request) => IO.pure(request))

      // Runs one record through the program's first step, so that its effects show where they run, and answers by asking `forward`.
      override def streams(settings: StreamsSettings, topology: Topology[IO], forward: Forward[IO]): Resource[IO, KafkaStreams[IO]] =
        Resource.pure:
          new KafkaStreams[IO]:
            override def query[A](query: Query[IO, A], allowStandby: Boolean): IO[Either[QueryProblem, A]] = IO.pure(Left(QueryProblem.Rebalancing))
            override def answer(request: Chunk[Byte]): IO[Chunk[Byte]] = forward(Endpoint.from("member", 1).toOption.get, request)
            override def run: IO[Unit]                                 =
              internal.streams.Task[IO](settings.applicationId.value, topology.subtopologies.head, 0).process(
                internal.streams.TaskState.empty,
                internal.streams.TaskInput(Some(Chunk.array("k".getBytes)), Some(Chunk.array("v".getBytes)), 0L, Headers.empty),
                0L
              ).void
            override def state: Stream[IO, StreamsState] = Stream.emit(StreamsState(StreamsPhase.Running, Nil))

      override def admin(settings: ClientSettings): Resource[IO, KafkaAdminClient[IO]] =
        Resource.pure:
          new KafkaAdminClient[IO]:
            override def createTopics(topics: NonEmptySet[NewTopic]): IO[Unit] = IO.unit
            override def deleteTopics(topics: NonEmptySet[Topic]): IO[Unit]    = IO.unit
            override def createPartitions(topic: Topic, count: Int): IO[Unit]  = IO.unit
            override def awaitTopics(topics: NonEmptySet[Topic]): IO[Unit]     = IO.unit
            override def describeCluster: IO[ClusterDescription]               = IO.pure(cluster)
            override def describeTopics(topics: NonEmptySet[Topic]): IO[NonEmptyMap[Topic, Either[KafkaException, TopicDescription]]] =
              IO.pure(topics.toNonEmptyList.map(_ -> Right(topicDescription)).toNem)
            override def deleteRecords(before: NonEmptyMap[TopicPartition, Offset]): IO[NonEmptyMap[TopicPartition, Either[KafkaException, Offset]]] =
              IO.pure(before.map(Right(_)))
            override def describeTopicConfigurations(topics: NonEmptySet[Topic]): IO[NonEmptyMap[Topic, Either[KafkaException, TopicConfiguration]]] =
              IO.pure(topics.toNonEmptyList.map(_ -> Right(TopicConfiguration(Map.empty))).toNem)
            override def alterTopicConfigurations(
                changes: NonEmptyMap[Topic, NonEmptyMap[String, ConfigurationChange]]
            ): IO[NonEmptyMap[Topic, Either[KafkaException, Unit]]] = IO.pure(changes.map(_ => Right(())))
            override def electPreferredLeaders(
                partitions: NonEmptySet[TopicPartition]
            ): IO[NonEmptyMap[TopicPartition, Either[KafkaException, Unit]]]            = IO.pure(partitions.toNonEmptyList.map(_ -> Right(())).toNem)
            override def listConsumerGroups: IO[Map[ConsumerGroup, ConsumerGroupState]] =
              IO.pure(Map(ConsumerGroup.from("workers").toOption.get -> ConsumerGroupState.Stable))
            override def describeConsumerGroups(
                groups: NonEmptySet[ConsumerGroup]
            ): IO[NonEmptyMap[ConsumerGroup, Either[KafkaException, ConsumerGroupDescription]]] =
              IO.pure(groups.toNonEmptyList.map(_ -> Right(ConsumerGroupDescription(ConsumerGroupState.Empty, true, None, None, Nil))).toNem)
            override def listConsumerGroupOffsets(group: ConsumerGroup): IO[Map[TopicPartition, OffsetAndMetadata]] =
              IO.pure(Map(
                TopicPartition(Topic.from("events").toOption.get, Partition.from(0).toOption.get) -> OffsetAndMetadata(Offset.from(3L).toOption.get)
              ))
            override def listConsumerGroupOffsets(
                group: ConsumerGroup,
                partitions: NonEmptySet[TopicPartition]
            ): IO[NonEmptyMap[TopicPartition, Option[OffsetAndMetadata]]] = IO.pure(partitions.toNonEmptyList.map(_ -> None).toNem)
            override def alterConsumerGroupOffsets(
                group: ConsumerGroup,
                offsets: NonEmptyMap[TopicPartition, OffsetAndMetadata]
            ): IO[NonEmptyMap[TopicPartition, Either[KafkaException, Unit]]] = IO.pure(offsets.map(_ => Right(())))
            override def deleteConsumerGroupOffsets(
                group: ConsumerGroup,
                partitions: NonEmptySet[TopicPartition]
            ): IO[NonEmptyMap[TopicPartition, Either[KafkaException, Unit]]] = IO.pure(partitions.toNonEmptyList.map(_ -> Right(())).toNem)
            override def deleteConsumerGroups(groups: NonEmptySet[ConsumerGroup]): IO[NonEmptyMap[ConsumerGroup, Either[KafkaException, Unit]]] =
              IO.pure(groups.toNonEmptyList.map(_ -> Right(())).toNem)

      override def consumer[K, V](settings: ConsumerSettings[IO, K, V], selection: Selection): Resource[IO, KafkaConsumer[IO, K, V]] =
        Resource.pure:
          new KafkaConsumer[IO, K, V]:
            override val records: Stream[IO, CommittableConsumerRecord[IO, K, V]]                                            = Stream.empty
            override def assignment: IO[Set[TopicPartition]]                                                                 = IO.pure(Set.empty)
            override val assignmentChanges: Stream[IO, Set[TopicPartition]]                                                  = Stream.empty
            override def stopConsuming: IO[Unit]                                                                             = IO.unit
            override def committed(topicPartitions: Set[TopicPartition]): IO[Map[TopicPartition, Option[OffsetAndMetadata]]] =
              IO.pure(topicPartitions.map(_ -> None).toMap)
            override def beginningOffsets(topicPartitions: Set[TopicPartition]): IO[Map[TopicPartition, Offset]] = IO.pure(Map.empty)
            override def endOffsets(topicPartitions: Set[TopicPartition]): IO[Map[TopicPartition, Offset]]       = IO.pure(Map.empty)
            override def offsetsForTimes(timestampsToSearch: Map[TopicPartition, Timestamp]): IO[Map[TopicPartition, Option[Offset]]] =
              IO.pure(Map.empty)
            override def partitionsFor(topic: Topic): IO[NonEmptySet[Partition]]         = IO.pure(NonEmptySet.one(Partition.from(0).toOption.get))
            override def listTopics: IO[Map[Topic, NonEmptySet[Partition]]]              = IO.pure(Map.empty)
            override def seek(topicPartition: TopicPartition, offset: Offset): IO[Unit]  = IO.unit
            override def seekToBeginning(topicPartitions: Set[TopicPartition]): IO[Unit] = IO.unit
            override def seekToEnd(topicPartitions: Set[TopicPartition]): IO[Unit]       = IO.unit
            override def position(topicPartition: TopicPartition): IO[Option[Offset]]    = IO.pure(None)
