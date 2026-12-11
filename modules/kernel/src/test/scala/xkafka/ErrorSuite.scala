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

import cats.data.NonEmptyList
import munit.FunSuite

final class ErrorSuite extends FunSuite:
  test("backend failures retain portable classification and their cause"):
    val cause = new RuntimeException("boom")
    val error =
      new KafkaException.BackendFailure(
        "request failed",
        code = Some(ErrorCode.RequestTimedOut),
        retriable = Some(true),
        fatal = Some(false),
        transactionAbortRequired = Some(true),
        cause = cause
      )

    assertEquals(error.detail, "request failed")
    assertEquals(error.code, Some(ErrorCode.RequestTimedOut))
    assertEquals(error.retriable, Some(true))
    assertEquals(error.fatal, Some(false))
    assertEquals(error.transactionAbortRequired, Some(true))
    assertEquals(error.getCause, cause)
    assertEquals(error.getMessage, "Kafka backend failure [RequestTimedOut]: request failed")

  test("protocol codes classify the same on every backend"):
    assertEquals(ErrorCode.fromProtocol(3), ErrorCode.UnknownTopicOrPartition)
    assertEquals(ErrorCode.fromProtocol(1), ErrorCode.OffsetOutOfRange)
    assertEquals(ErrorCode.fromProtocol(27), ErrorCode.RebalanceInProgress)
    assertEquals(ErrorCode.fromProtocol(999), ErrorCode.Other(999))
    assertEquals(ErrorCode.fromProtocol(47), ErrorCode.InvalidProducerEpoch)
    assertEquals(ErrorCode.fromProtocol(113), ErrorCode.StaleMemberEpoch)
    assertEquals(ErrorCode.fromLibrdkafka(113), ErrorCode.StaleMemberEpoch)
    assert(!ErrorCode.StaleMemberEpoch.retriable)
    // PRODUCER_FENCED and FENCED_INSTANCE_ID both say a newer client with the same identity took over.
    assertEquals(ErrorCode.fromProtocol(90), ErrorCode.Fenced)
    assertEquals(ErrorCode.fromProtocol(82), ErrorCode.Fenced)
    assert(!ErrorCode.Fenced.retriable && !ErrorCode.Purged.retriable && !ErrorCode.InvalidProducerEpoch.retriable)
    assertEquals(ErrorCode.fromProtocol(40), ErrorCode.InvalidConfiguration)
    assertEquals(ErrorCode.fromProtocol(12), ErrorCode.OffsetMetadataTooLarge)
    assert(!ErrorCode.OffsetMetadataTooLarge.retriable)
    assert(!ErrorCode.InvalidConfiguration.retriable)
    assertEquals(ErrorCode.fromProtocol(69), ErrorCode.GroupIdNotFound)
    assert(!ErrorCode.GroupIdNotFound.retriable)
    assertEquals(ErrorCode.fromProtocol(68), ErrorCode.NonEmptyGroup)
    assertEquals(ErrorCode.fromProtocol(86), ErrorCode.GroupSubscribedToTopic)
    assert(!ErrorCode.NonEmptyGroup.retriable && !ErrorCode.GroupSubscribedToTopic.retriable)
    // Leader epochs the client and broker do not agree on yet, which Kafka retries, as librdkafka's ListOffsets meets just after a topic is created.
    assertEquals(ErrorCode.fromProtocol(75), ErrorCode.UnknownLeaderEpoch)
    assertEquals(ErrorCode.fromLibrdkafka(75), ErrorCode.UnknownLeaderEpoch)
    assertEquals(ErrorCode.fromProtocol(74), ErrorCode.FencedLeaderEpoch)
    assert(ErrorCode.UnknownLeaderEpoch.retriable && ErrorCode.FencedLeaderEpoch.retriable)

  test("librdkafka client-side codes map onto the portable ones"):
    assertEquals(ErrorCode.fromLibrdkafka(-195), ErrorCode.NetworkException)
    assertEquals(ErrorCode.fromLibrdkafka(-187), ErrorCode.NetworkException)
    assertEquals(ErrorCode.fromLibrdkafka(-185), ErrorCode.RequestTimedOut)
    assertEquals(ErrorCode.fromLibrdkafka(-193), ErrorCode.NetworkException)
    assertEquals(ErrorCode.fromLibrdkafka(-192), ErrorCode.RequestTimedOut)
    assertEquals(ErrorCode.fromLibrdkafka(-169), ErrorCode.SaslAuthenticationFailed)
    assertEquals(ErrorCode.fromLibrdkafka(-181), ErrorCode.SslAuthenticationFailed)
    assertEquals(ErrorCode.fromLibrdkafka(-188), ErrorCode.UnknownTopicOrPartition)
    assertEquals(ErrorCode.fromLibrdkafka(-190), ErrorCode.UnknownTopicOrPartition)
    assertEquals(ErrorCode.fromLibrdkafka(-144), ErrorCode.Fenced)
    assertEquals(ErrorCode.fromLibrdkafka(-152), ErrorCode.Purged)
    assertEquals(ErrorCode.fromLibrdkafka(-151), ErrorCode.Purged)
    assertEquals(ErrorCode.fromLibrdkafka(-140), ErrorCode.OffsetResetRequired)
    assert(!ErrorCode.OffsetResetRequired.retriable)
    // _OUTDATED and _FAIL have no portable meaning, so they stay raw.
    assertEquals(ErrorCode.fromLibrdkafka(-167), ErrorCode.Other(-167))
    assertEquals(ErrorCode.fromLibrdkafka(-196), ErrorCode.Other(-196))
    // Positive librdkafka codes are protocol codes, so they classify identically.
    assertEquals(ErrorCode.fromLibrdkafka(3), ErrorCode.UnknownTopicOrPartition)
    assertEquals(ErrorCode.fromLibrdkafka(-1), ErrorCode.Other(-1))

  test("a reported configuration entry withholds a sensitive value and keeps an absent one absent"):
    assertEquals(
      ConfigurationEntry.reported(Some("x"), sensitive = true, ConfigurationSource.Default, readOnly = false).value,
      ConfigurationValue.Redacted
    )
    assertEquals(
      ConfigurationEntry.reported(None, sensitive = true, ConfigurationSource.Default, readOnly = false).value,
      ConfigurationValue.Redacted
    )
    assertEquals(ConfigurationEntry.reported(None, sensitive = false, ConfigurationSource.Default, readOnly = false).value, ConfigurationValue.Absent)
    assertEquals(
      ConfigurationEntry.reported(Some("x"), sensitive = false, ConfigurationSource.TopicOverride, readOnly = true),
      ConfigurationEntry(ConfigurationValue.Present("x"), ConfigurationSource.TopicOverride, readOnly = true)
    )

  test("librdkafka configuration sources map onto the portable ones"):
    assertEquals(
      List(0, 1, 2, 3, 4, 5, 8).map(ConfigurationSource.fromLibrdkafka),
      List(
        ConfigurationSource.Unknown,
        ConfigurationSource.TopicOverride,
        ConfigurationSource.DynamicBroker,
        ConfigurationSource.DynamicClusterDefault,
        ConfigurationSource.StaticBroker,
        ConfigurationSource.Default,
        ConfigurationSource.Unknown
      )
    )

  test("a rejected value carries its reason into the effect"):
    val raised = Topic.from("").liftTo[Either[Throwable, *]].swap.toOption

    assertEquals(raised.map(_.getMessage), Some(ValidationError.EmptyTopic.message))
    assertEquals(raised.collect { case error: KafkaException.InvalidValue => error.error }, Some(ValidationError.EmptyTopic))
    assertEquals(Topic.from("events").liftTo[Either[Throwable, *]].map(_.value), Right("events"))

  test("rejected settings carry every reason into the effect"):
    val raised = ClientSettings.from(NonEmptyList.of("", " ")).liftTo[Either[Throwable, *]].swap.toOption
    val errors = raised.collect { case error: KafkaException.InvalidSettings => error.errors.toList }

    assertEquals(errors.map(_.size), Some(2))
    assert(raised.exists(_.getMessage.contains("must not be blank")), raised.map(_.getMessage))

  test("invalid backend responses retain their detail"):
    val error = new KafkaException.InvalidBackendResponse("negative offset")

    assertEquals(error.detail, "negative offset")
    assertEquals(error.getMessage, "Kafka backend returned an invalid response: negative offset")

  test("topics not served say why in their message, as well as in their cause"):
    val refused = new KafkaException.BackendFailure("Broker: Leader epoch is newer than broker epoch", Some(ErrorCode.UnknownLeaderEpoch))
    val error   = new KafkaException.TopicsNotServed(Set(Topic.from("events").toOption.get), refused)

    assertEquals(
      error.getMessage,
      "1 topics are not yet served by the leaders of their partitions: Kafka backend failure [UnknownLeaderEpoch]: Broker: Leader epoch is newer than broker epoch"
    )
    assertEquals(error.getCause, refused)

  test("a commit that failed every attempt says why in its message, as well as in its cause"):
    val refused = new KafkaException.BackendFailure("Broker: Request timed out", Some(ErrorCode.RequestTimedOut))
    val error   =
      new KafkaException.CommitFailed(
        3,
        Map(TopicPartition(Topic.from("events").toOption.get, Partition.from(0).toOption.get) -> Offset.from(5L).toOption.get),
        refused
      )

    assertEquals(error.getMessage, "committing 1 offsets failed after 3 attempts: Kafka backend failure [RequestTimedOut]: Broker: Request timed out")
    assertEquals(error.getCause, refused)
