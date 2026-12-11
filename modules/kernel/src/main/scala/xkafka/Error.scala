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

import scala.concurrent.duration.FiniteDuration

import cats.ApplicativeThrow
import cats.data.{NonEmptyList, ValidatedNel}
import cats.syntax.all.*

/** What went wrong, classified the same way on every platform.
  *
  * The named cases are Kafka protocol errors, which every broker reports with the same code, plus client-side conditions such as a timed out request.
  * `Other` carries a code none of them names, whose value can differ between platforms.
  */
enum ErrorCode derives CanEqual:
  /** The requested offset is outside the partition's log. */
  case OffsetOutOfRange

  /** The topic or partition does not exist. */
  case UnknownTopicOrPartition

  /** The partition has no leader right now, such as during an election. */
  case LeaderNotAvailable

  /** The broker no longer leads or follows the partition. */
  case NotLeaderOrFollower

  /** A request got no answer in time. */
  case RequestTimedOut

  /** The broker cannot be reached. */
  case BrokerNotAvailable

  /** A record is larger than the broker or topic accepts. */
  case MessageTooLarge

  /** The connection to the broker failed. */
  case NetworkException

  /** The group or transaction coordinator is still loading its state. */
  case CoordinatorLoadInProgress

  /** The group or transaction coordinator is not available. */
  case CoordinatorNotAvailable

  /** The broker is not the coordinator for this group or transaction. */
  case NotCoordinator

  /** The group has moved on to a newer generation. */
  case IllegalGeneration

  /** The group does not know this member. */
  case UnknownMemberId

  /** The member's epoch in its group is out of date: it learns the current one from its next heartbeat. */
  case StaleMemberEpoch

  /** The broker has no group of this id, such as one it removed once its last member left and no committed offset kept it. */
  case GroupIdNotFound

  /** The group still has members, so it cannot be deleted. */
  case NonEmptyGroup

  /** The group is subscribed to the topic, so its offsets for that topic cannot be deleted. */
  case GroupSubscribedToTopic

  /** The group is rebalancing. */
  case RebalanceInProgress

  /** The group id is not valid. */
  case InvalidGroupId

  /** The topic name is not valid. */
  case InvalidTopic

  /** The client is not authorized for the topic. */
  case TopicAuthorizationFailed

  /** The client is not authorized for the group. */
  case GroupAuthorizationFailed

  /** The client is not authorized for the cluster operation. */
  case ClusterAuthorizationFailed

  /** The broker does not support the request. */
  case UnsupportedVersion

  /** SASL authentication failed. */
  case SaslAuthenticationFailed

  /** The TLS handshake failed. */
  case SslAuthenticationFailed

  /** The broker refuses the producer's epoch as out of date. */
  case InvalidProducerEpoch

  /** A newer client with the same identity, such as the same transactional id, has taken over. */
  case Fenced

  /** The client discarded a record before sending it, such as one waiting when its transaction aborted. */
  case Purged

  /** A consumer has no committed offset for a partition, or one outside its log, and its `AutoOffsetReset` is `Fail`. */
  case OffsetResetRequired

  /** A committed offset's metadata is longer than the broker keeps, which its `offset.metadata.max.bytes` sets. */
  case OffsetMetadataTooLarge

  /** A configuration was refused: the client's own, such as a client key that its password does not decrypt, or a change to a topic's, such as one to
    * a property Kafka does not have.
    */
  case InvalidConfiguration

  /** The broker does not know the partition's leader epoch the client asked with yet, as for a moment after a new leader is elected or a topic is
    * created.
    */
  case UnknownLeaderEpoch

  /** The client asked with a leader epoch older than the broker's, so what it knows of the partition's leader is out of date. */
  case FencedLeaderEpoch

  /** A code none of the other cases names, as the platform's client reported it. */
  case Other(value: Int)

object ErrorCode:
  /** Whether trying the same request again can succeed, because the broker or group is moving and not refusing. Commit recovery retries exactly
    * these.
    */
  extension (code: ErrorCode)
    def retriable: Boolean =
      code match
        case NetworkException | RequestTimedOut | LeaderNotAvailable | NotLeaderOrFollower | BrokerNotAvailable | CoordinatorNotAvailable |
            NotCoordinator | CoordinatorLoadInProgress | RebalanceInProgress | UnknownLeaderEpoch | FencedLeaderEpoch => true
        case _ => false

  private val protocol: Map[Int, ErrorCode] =
    Map(
      1   -> OffsetOutOfRange,           // OFFSET_OUT_OF_RANGE
      3   -> UnknownTopicOrPartition,    // UNKNOWN_TOPIC_OR_PARTITION
      5   -> LeaderNotAvailable,         // LEADER_NOT_AVAILABLE
      6   -> NotLeaderOrFollower,        // NOT_LEADER_OR_FOLLOWER
      7   -> RequestTimedOut,            // REQUEST_TIMED_OUT
      8   -> BrokerNotAvailable,         // BROKER_NOT_AVAILABLE
      10  -> MessageTooLarge,            // MESSAGE_TOO_LARGE
      12  -> OffsetMetadataTooLarge,     // OFFSET_METADATA_TOO_LARGE
      13  -> NetworkException,           // NETWORK_EXCEPTION
      14  -> CoordinatorLoadInProgress,  // COORDINATOR_LOAD_IN_PROGRESS
      15  -> CoordinatorNotAvailable,    // COORDINATOR_NOT_AVAILABLE
      16  -> NotCoordinator,             // NOT_COORDINATOR
      17  -> InvalidTopic,               // INVALID_TOPIC_EXCEPTION
      22  -> IllegalGeneration,          // ILLEGAL_GENERATION
      24  -> InvalidGroupId,             // INVALID_GROUP_ID
      25  -> UnknownMemberId,            // UNKNOWN_MEMBER_ID
      27  -> RebalanceInProgress,        // REBALANCE_IN_PROGRESS
      29  -> TopicAuthorizationFailed,   // TOPIC_AUTHORIZATION_FAILED
      30  -> GroupAuthorizationFailed,   // GROUP_AUTHORIZATION_FAILED
      31  -> ClusterAuthorizationFailed, // CLUSTER_AUTHORIZATION_FAILED
      35  -> UnsupportedVersion,         // UNSUPPORTED_VERSION
      40  -> InvalidConfiguration,       // INVALID_CONFIG
      68  -> NonEmptyGroup,              // NON_EMPTY_GROUP
      74  -> FencedLeaderEpoch,          // FENCED_LEADER_EPOCH
      75  -> UnknownLeaderEpoch,         // UNKNOWN_LEADER_EPOCH
      69  -> GroupIdNotFound,            // GROUP_ID_NOT_FOUND
      86  -> GroupSubscribedToTopic,     // GROUP_SUBSCRIBED_TO_TOPIC
      47  -> InvalidProducerEpoch,       // INVALID_PRODUCER_EPOCH
      58  -> SaslAuthenticationFailed,   // SASL_AUTHENTICATION_FAILED
      82  -> Fenced,                     // FENCED_INSTANCE_ID
      90  -> Fenced,                     // PRODUCER_FENCED
      113 -> StaleMemberEpoch            // STALE_MEMBER_EPOCH
    )

  /** Classifies a Kafka protocol error code. */
  private[xkafka] def fromProtocol(value: Int): ErrorCode = protocol.getOrElse(value, Other(value))

  /** Classifies a librdkafka error code. */
  private[xkafka] def fromLibrdkafka(value: Int): ErrorCode =
    value match
      case -195 | -187 | -193 => NetworkException         // _TRANSPORT, _ALL_BROKERS_DOWN, _RESOLVE
      case -185 | -192        => RequestTimedOut          // _TIMED_OUT, _MSG_TIMED_OUT
      case -169               => SaslAuthenticationFailed // _AUTHENTICATION
      case -181               => SslAuthenticationFailed  // _SSL
      case -144               => Fenced                   // _FENCED
      case -152 | -151        => Purged                   // _PURGE_QUEUE, _PURGE_INFLIGHT
      case -140               => OffsetResetRequired      // _AUTO_OFFSET_RESET
      case -188 | -190        => UnknownTopicOrPartition  // _UNKNOWN_TOPIC, _UNKNOWN_PARTITION
      case other              => fromProtocol(other)

sealed abstract class KafkaException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)

object KafkaException:
  /** A failure Kafka or the platform's client reported.
    *
    * `retriable` is what `code` says through `ErrorCode.retriable`, the same on every platform, and `None` only where there is no code. `code`,
    * `fatal`, and `transactionAbortRequired` are `None` where the platform's client does not report them.
    */
  final class BackendFailure(
      val detail: String,
      val code: Option[ErrorCode] = None,
      val retriable: Option[Boolean] = None,
      val fatal: Option[Boolean] = None,
      val transactionAbortRequired: Option[Boolean] = None,
      cause: Throwable = null
  ) extends KafkaException(BackendFailure.message(detail, code), cause)

  object BackendFailure:
    private def message(detail: String, code: Option[ErrorCode]): String = s"Kafka backend failure${code.fold("")(value => s" [$value]")}: $detail"

  /** A value that does not meet the rules of the type it was to become. */
  final class InvalidValue(val error: ValidationError) extends KafkaException(error.message)

  /** Settings that could not be constructed, carrying every reason they could not. */
  final class InvalidSettings(val errors: NonEmptyList[SettingsError]) extends KafkaException(errors.toList.map(_.message).mkString("; "))

  /** Offsets that could not be committed, after every attempt the recovery policy allowed. */
  final class CommitFailed(val attempts: Int, val offsets: Map[TopicPartition, Offset], cause: Throwable)
      extends KafkaException(s"committing ${offsets.size} offsets failed after $attempts attempts: ${cause.getMessage}", cause)

  /** Partitions revoked while records a consumer handed out from them were still uncommitted, after the rebalance-safe commit limit passed. */
  final class UncommittedRevocation(val topicPartitions: Set[TopicPartition])
      extends KafkaException(s"${topicPartitions.size} partitions were revoked with records still uncommitted")

  /** Starting offsets that were not supplied within their limit, for the partitions they were asked for. */
  final class StartingOffsetsTimedOut(val topicPartitions: Set[TopicPartition], val limit: FiniteDuration)
      extends KafkaException(s"the starting offsets of ${topicPartitions.size} partitions were not supplied within $limit")

  /** Topics whose partitions were not all served by their leaders within the request timeout, with the failure that ended the wait.
    *
    * Creating topics or partitions fails with this only once they are created, so awaiting the topics again is the way to retry, not creating them
    * again.
    */
  final class TopicsNotServed(val topics: Set[Topic], cause: Throwable)
      extends KafkaException(s"${topics.size} topics are not yet served by the leaders of their partitions: ${cause.getMessage}", cause)

  /** An operation the portable API cannot carry out with what it was given. */
  final class Unsupported(val detail: String) extends KafkaException(detail)

  /** A backend response that cannot be represented by the portable API. */
  final class InvalidBackendResponse(val detail: String, cause: Throwable = null)
      extends KafkaException(s"Kafka backend returned an invalid response: $detail", cause)

/** Carries the reason a value was rejected into `F`, so a validated value composes with the effects around it. */
extension [A](result: Either[ValidationError, A])
  def liftTo[F[_]](using F: ApplicativeThrow[F]): F[A] = F.fromEither(result.leftMap(KafkaException.InvalidValue(_)))

/** Carries every reason settings were rejected into `F`. */
extension [A](result: ValidatedNel[SettingsError, A])
  def liftTo[F[_]](using F: ApplicativeThrow[F]): F[A] = F.fromEither(result.toEither.leftMap(KafkaException.InvalidSettings(_)))
