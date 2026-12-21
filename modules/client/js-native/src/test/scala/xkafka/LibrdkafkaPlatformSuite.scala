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

import java.util.concurrent.TimeoutException

import scala.concurrent.duration.*

import cats.data.{NonEmptyList, NonEmptySet}
import cats.effect.{IO, Ref}
import fs2.Chunk
import munit.CatsEffectSuite
import internal.driver.KafkaDriver

final class LibrdkafkaPlatformSuite extends CatsEffectSuite:
  test("loads librdkafka through the shim"):
    assert(LibrdkafkaPlatform.version.nonEmpty)

  test("allocates and releases a native producer"):
    val serializer = Serializer.const[IO, String](Some(Chunk.array(Array.emptyByteArray)))
    val client     = ClientSettings.from(NonEmptyList.one("localhost:9092"), Some("native-test")).toOption.get
    val settings   = ProducerSettings.from(client, serializer, serializer).toOption.get

    KafkaClient[IO].producer(settings).use(_ => IO.unit)

  test("a consumer refuses work once its resource has closed"):
    val deserializer = Deserializer.utf8[IO]
    val client       = ClientSettings.from(NonEmptyList.one("localhost:9092"), Some("native-test")).toOption.get
    val group        = ConsumerGroup.from("native-lifecycle").toOption.get
    val settings     = ConsumerSettings.from(client, group, deserializer, deserializer).toOption.get
    val topic        = Topic.from("events").toOption.get

    // Leaking the consumer past its resource used to reach a destroyed handle.
    KafkaClient[IO].consumer(settings, Selection.Topics(NonEmptySet.one(topic))).use(IO.pure).flatMap: escaped =>
      interceptIO[IllegalStateException](escaped.assignment)

  test("the fetch wait reaches librdkafka as fetch.wait.max.ms, which takes the longest the settings accept"):
    val deserializer = Deserializer.utf8[IO]
    val client       = ClientSettings.from(NonEmptyList.one("localhost:9092"), Some("native-test")).toOption.get
    val group        = ConsumerGroup.from("native-fetch-wait").toOption.get
    val settings     = ConsumerSettings.from(client, group, deserializer, deserializer, fetchWait = ConsumerSettings.FetchWaitLimit).toOption.get
    val topic        = Topic.from("events").toOption.get

    assertEquals(internal.ClientProperties.consumer(settings), Map("fetch.wait.max.ms" -> "300000"))
    KafkaClient[IO].consumer(settings, Selection.Topics(NonEmptySet.one(topic))).use(_ => IO.unit)

  test("a consumer fetches again 50 ms after librdkafka's queue was full, unless the client's or the consumer's properties say otherwise"):
    val deserializer = Deserializer.utf8[IO]
    val group        = ConsumerGroup.from("native-fetch-backoff").toOption.get
    val topic        = Topic.from("events").toOption.get
    def backoff(client: Map[String, String], consumer: Map[String, String]): IO[List[Option[String]]] =
      val settings = ClientSettings.from(NonEmptyList.one("localhost:9092"), properties = client).toOption.get
      val consumed = ConsumerSettings.from(settings, group, deserializer, deserializer, properties = consumer).toOption.get
      // The consumer is made by librdkafka itself, which refuses a value it does not take.
      LibrdkafkaPlatformSuite.recording(forward = true).flatMap: (driver, created) =>
        new DriverClient[IO](driver).consumer(consumed, Selection.Topics(NonEmptySet.one(topic))).use(_ => IO.unit) *>
          created.get.map(_.map(_.get("fetch.queue.backoff.ms")))
    for
      byDefault  <- backoff(Map.empty, Map.empty)
      byClient   <- backoff(Map("fetch.queue.backoff.ms" -> "7"), Map.empty)
      byConsumer <- backoff(Map("fetch.queue.backoff.ms" -> "7"), Map("fetch.queue.backoff.ms" -> "8"))
    yield assertEquals((byDefault, byClient, byConsumer), (List(Some("50")), List(Some("7")), List(Some("8"))))

  test("a streams application's consumers fetch again 50 ms after librdkafka's queue was full, unless the client's properties say otherwise"):
    import streams.{ApplicationId, GlobalKTable, KStream, Named, Store, StreamsSettings, Topology}
    val text = Serde.utf8[IO]
    // A global table is read before the member joins its group, so its consumer is the first the application creates, before it reaches a broker.
    val global  = GlobalKTable(Named("catalog"), Topic.from("catalog").toOption.get, text, text, Store("catalog"))
    val program =
      KStream(Named("read"), Topic.from("in").toOption.get, text, text).join(Named("join"), global)((key, _) => key)(_ + _)
        .to(Named("write"), Topic.from("out").toOption.get, text, text)
    def backoff(properties: Map[String, String]): IO[List[Option[String]]] =
      val client   = ClientSettings.from(NonEmptyList.one("127.0.0.1:1"), properties = properties).toOption.get
      val settings = StreamsSettings.from(client, ApplicationId.from("app").toOption.get).toOption.get
      LibrdkafkaPlatformSuite.recording(forward = false).flatMap: (driver, created) =>
        new DriverClient[IO](driver, forStreams = true).streams(settings, Topology.of(program).toOption.get).use(_ => IO.unit).attempt.flatMap:
          outcome =>
            assertEquals(outcome.left.map(_.getMessage), Left("created"))
            created.get.map(_.map(_.get("fetch.queue.backoff.ms")))
    for
      byDefault <- backoff(Map.empty)
      byClient  <- backoff(Map("fetch.queue.backoff.ms" -> "7"))
    yield assertEquals((byDefault, byClient), (List(Some("50")), List(Some("7"))))

  test("a producer refuses work once its resource has closed"):
    val serializer = Serializer.const[IO, String](Some(Chunk.array(Array.emptyByteArray)))
    val client     = ClientSettings.from(NonEmptyList.one("localhost:9092"), Some("native-test")).toOption.get
    val settings   = ProducerSettings.from(client, serializer, serializer).toOption.get
    val topic      = Topic.from("events").toOption.get

    KafkaClient[IO].producer(settings).use(IO.pure).flatMap: escaped =>
      interceptIO[IllegalStateException](escaped.produce(NonEmptyList.one(ProducerRecord(topic, "key", "value"))))

  test("passes custom producer properties to librdkafka"):
    val serializer = Serializer.const[IO, String](None)
    val client     = ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get
    val settings   = ProducerSettings.from(client, serializer, serializer, Map("message.timeout.ms" -> "not-a-duration")).toOption.get

    interceptIO[KafkaException.BackendFailure](KafkaClient[IO].producer(settings).use(_ => IO.unit))

  test("a partitioner passed as a property replaces the one that follows Java's"):
    val serializer = Serializer.const[IO, String](None)
    val client     = ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get
    val settings   = ProducerSettings.from(client, serializer, serializer, Map("partitioner" -> "not-a-partitioner")).toOption.get

    interceptIO[KafkaException.BackendFailure](KafkaClient[IO].producer(settings).use(_ => IO.unit))

  test("idempotence reaches librdkafka, which refuses more than five requests in flight with it on"):
    val serializer = Serializer.const[IO, String](None)
    val client     = ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get
    val settings   = ProducerSettings.from(client, serializer, serializer, Map("max.in.flight.requests.per.connection" -> "6")).toOption.get

    for
      idempotent <- KafkaClient[IO].producer(settings).use_.attempt
      plain      <- KafkaClient[IO].producer(settings.withoutIdempotence).use_.attempt
    yield
      assert(refusedForIdempotence(idempotent), s"librdkafka should refuse the idempotent producer, got $idempotent")
      assertEquals(plain, Right(()))

  test("a transactional producer reaches librdkafka idempotent, which refuses more than five requests in flight"):
    val serializer = Serializer.const[IO, String](None)
    val client     = ClientSettings.from(NonEmptyList.one("localhost:9092")).toOption.get
    val settings   =
      TransactionalProducerSettings.from(
        client,
        TransactionalId.from("native-idempotence").toOption.get,
        serializer,
        serializer,
        properties = Map("max.in.flight.requests.per.connection" -> "6")
      ).toOption.get

    // librdkafka checks its configuration when the client is created, before the transactions it would need a broker for.
    KafkaClient[IO].transactionalProducer(settings).use_.attempt.timeout(5.seconds).map: outcome =>
      assert(refusedForIdempotence(outcome), s"librdkafka should refuse the transactional producer as idempotent, got $outcome")

  test("producer release bounds an unavailable record by its close timeout"):
    val serializer = Serializer.const[IO, String](Some(Chunk.array(Array.emptyByteArray)))
    val client     = ClientSettings.from(NonEmptyList.one("127.0.0.1:1")).toOption.get
    val settings   =
      ProducerSettings.from(client, serializer, serializer, Map("message.timeout.ms" -> "60000", "socket.timeout.ms" -> "1000")).toOption.get
        .withCloseTimeout(100.millis).toOption.get
    val record = ProducerRecord(Topic.from("events").toOption.get, "key", "value")

    KafkaClient[IO].producer(settings).use(_.produce(NonEmptyList.one(record)).void).timeout(5.seconds)

  test("a partially enqueued batch waiting for room can be cancelled, and remains owned through release"):
    val serializer = Serializer.const[IO, String](Some(Chunk.array(Array.emptyByteArray)))
    val client     = ClientSettings.from(NonEmptyList.one("127.0.0.1:1")).toOption.get
    val settings   =
      ProducerSettings.from(
        client,
        serializer,
        serializer,
        Map("message.timeout.ms" -> "60000", "socket.timeout.ms" -> "1000", "queue.buffering.max.messages" -> "1")
      ).toOption.get.withCloseTimeout(100.millis).toOption.get
    val record = ProducerRecord(Topic.from("events").toOption.get, "key", "value")

    // A wait that cannot be cancelled holds up any timeout until it gives up, so the time it took is what tells.
    KafkaClient[IO].producer(settings).use(_.produce(NonEmptyList.of(record, record)).timeout(1.second).attempt).timed.map: (took, outcome) =>
      assert(outcome.left.exists(_.isInstanceOf[TimeoutException]), s"the second record should wait for room in the one-message queue, got $outcome")
      assert(took < 10.seconds, s"cancelling the wait took $took")

  /** librdkafka names idempotence as the reason it refuses too many requests in flight. */
  private def refusedForIdempotence(outcome: Either[Throwable, Unit]): Boolean =
    outcome.left.exists:
      case failure: KafkaException.BackendFailure => failure.getMessage.contains("enable.idempotence")
      case _                                      => false

object LibrdkafkaPlatformSuite:
  /** The platform's driver, keeping the properties each consumer is made with; with `forward` it then makes the consumer, and otherwise fails. */
  def recording(forward: Boolean): IO[(KafkaDriver[IO], Ref[IO, List[Map[String, String]]])] =
    Ref.of[IO, List[Map[String, String]]](Nil).map: created =>
      val underlying = KafkaClientPlatform.driver[IO]
      val driver     =
        new KafkaDriver[IO]:
          export underlying.{consumer as _, *}
          override def consumer(
              bootstrapServers: String,
              clientId: Option[String],
              groupId: String,
              autoOffsetReset: String,
              properties: Map[String, String],
              reportEnds: Boolean,
              maxPollRecords: Int
          ): IO[Client] =
            created.update(_ :+ properties) *>
              (if forward then underlying.consumer(bootstrapServers, clientId, groupId, autoOffsetReset, properties, reportEnds, maxPollRecords)
               else IO.raiseError(new IllegalStateException("created")))
      (driver, created)
