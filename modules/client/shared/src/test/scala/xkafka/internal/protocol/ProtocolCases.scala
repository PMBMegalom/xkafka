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
package internal.protocol

import scodec.bits.ByteVector

/** The requests this codec writes and the answers it reads that [[ProtocolFixtures]] holds the Java client's bytes for, each in every version this
  * codec writes unless it says otherwise. The JVM's golden suite checks the fixtures against the Java client; every platform checks this codec
  * against the fixtures.
  */
object ProtocolCases:
  val CorrelationId = 7
  val ClientId      = "xkafka-golden"

  /** A request, which is written as the Java client writes it. */
  final case class Written(name: String, api: Api, request: Short => Request[?]):
    def versions: List[Short] = ProtocolCases.versions(api)

  /** An answer to `request`, which reads as `read`, or is refused where `read` is none. */
  final case class Read(name: String, api: Api, request: Short => Request[?], read: Short => Option[Any], only: Option[List[Short]] = None):
    def versions: List[Short] = only.getOrElse(ProtocolCases.versions(api))

  def versions(api: Api): List[Short] = (api.lowest.toInt to api.highest.toInt).map(_.toShort).toList

  def key(name: String, version: Short): String = s"$name $version"

  private val apiVersions  = ApiVersionsRequest("xkafka", "0.6.0")
  private val coordinators = FindCoordinatorRequest(FindCoordinatorRequest.GroupKey, List("app", "other"))
  private val handshake    = SaslHandshakeRequest("SCRAM-SHA-512")
  private val token        = ByteVector("n,,n=user,r=nonce".getBytes("UTF-8"))

  val heartbeat: StreamsGroupHeartbeatRequest =
    import StreamsGroup.*
    StreamsGroupHeartbeatRequest(
      groupId = "app",
      memberId = "member",
      memberEpoch = 3,
      endpointInformationEpoch = 2,
      instanceId = Some("instance"),
      rackId = Some("rack"),
      rebalanceTimeoutMs = 300000,
      topology =
        Some(Topology(
          1,
          List(Subtopology(
            "0",
            List("input"),
            List("in-.*"),
            List(TopicInfo("app-counts-changelog", 0, 1, List("cleanup.policy" -> "compact"))),
            List("app-by-key-repartition"),
            List(TopicInfo("app-other-repartition", 4, 3, Nil)),
            List(CopartitionGroup(List(0), List(0), List(0)))
          ))
        )),
      activeTasks = Some(List(Tasks("0", List(0, 2)))),
      standbyTasks = Some(List(Tasks("1", List(1)))),
      warmupTasks = Some(Nil),
      processId = Some("process"),
      userEndpoint = Some(Endpoint("host", 65000)),
      clientTags = Some(List("zone" -> "a")),
      taskOffsets = Some(List(TaskOffset("0", 0, 5L))),
      taskEndOffsets = Some(List(TaskOffset("0", 0, 6000000000L))),
      shutdownApplication = true
    )

  /** A heartbeat that changes nothing since the last one, every field that may be left out left out. */
  val quietHeartbeat: StreamsGroupHeartbeatRequest =
    StreamsGroupHeartbeatRequest("app", "member", 3, 2, None, None, -1, None, None, None, None, None, None, None, None, None, false)

  /** The answers differ between versions only in the recovery lag, 32 bits in version 0 and 64 after, and in the request to describe the topology. */
  def heartbeatAnswer(version: Short): StreamsGroupHeartbeatResponse =
    import StreamsGroup.*
    StreamsGroupHeartbeatResponse(
      throttleTimeMs = 1,
      errorCode = 0,
      errorMessage = None,
      memberId = "member",
      memberEpoch = 4,
      heartbeatIntervalMs = 5000,
      acceptableRecoveryLag = if version == 0 then 7L else 7000000000L,
      taskOffsetIntervalMs = 60000,
      statuses = Some(List(Status(3, "missing"))),
      activeTasks = Some(List(Tasks("0", List(0, 2)))),
      standbyTasks = Some(List(Tasks("1", List(1)))),
      warmupTasks = Some(Nil),
      topologyDescriptionRequired = version > 0,
      endpointInformationEpoch = 6,
      partitionsByUserEndpoint = Some(List(EndpointPartitions(Endpoint("host", 65000), List(TopicPartitions("input", List(0, 2))), Nil)))
    )

  val commit: OffsetCommitRequest =
    import OffsetCommitRequest.*
    OffsetCommitRequest(
      "app",
      "member",
      3,
      Some("instance"),
      List(
        Topic("input", List(Partition(0, 5L, 2, Some("meta")), Partition(1, 6000000000L, -1, None))),
        Topic("other", List(Partition(3, 0L, 1, Some(""))))
      )
    )

  val fetch: OffsetFetchRequest =
    OffsetFetchRequest("app", Some("member"), 3, List(OffsetFetchRequest.Topic("input", List(0, 1)), OffsetFetchRequest.Topic("other", Nil)), true)

  val anonymousFetch: OffsetFetchRequest = OffsetFetchRequest("app", None, -1, List(OffsetFetchRequest.Topic("input", List(0))), false)

  /** A small request and its answer for each request, in any version the Java client defines, which the golden suite also compares in the versions
    * this codec does not write.
    */
  def sample(api: Api, version: Short): (Request[?], Any) =
    api match
      case Api.ApiVersions     => (apiVersions, ApiVersionsResponse(0, List(ApiVersion(18, 0, 4))))
      case Api.FindCoordinator =>
        (FindCoordinatorRequest(FindCoordinatorRequest.GroupKey, List("app")), List(Coordinator("app", 1, "broker", 9092, 0, None)))
      case Api.SaslHandshake                         => (SaslHandshakeRequest("PLAIN"), SaslHandshakeResponse(0, List("PLAIN")))
      case Api.StreamsGroupHeartbeat                 => (heartbeat, heartbeatAnswer(version))
      case Api.StreamsGroupTopologyDescriptionUpdate =>
        import StreamsGroup.{DescribedNode, DescribedSubtopology, Description}
        val described =
          Description(List(DescribedSubtopology(
            "0",
            List(
              DescribedNode("count", 2, Nil, None, List("counts"), List("write")),
              DescribedNode("read", 1, List("in"), None, Nil, List("count")),
              DescribedNode("write", 3, Nil, Some("out"), Nil, Nil)
            )
          )))
        (StreamsGroupTopologyDescriptionUpdateRequest("app", "member", 3, described), StreamsGroupTopologyDescriptionUpdateResponse(5, 0, None))
      case Api.OffsetCommit =>
        val one = List(OffsetCommitRequest.Topic("input", List(OffsetCommitRequest.Partition(0, 5L, 2, Some("meta")))))
        (OffsetCommitRequest("app", "member", 3, None, one), List(OffsetCommitRequest.Answer("input", 0, 0)))
      case Api.OffsetFetch => (
          OffsetFetchRequest("app", Some("member"), 3, List(OffsetFetchRequest.Topic("input", List(0))), version >= 7),
          OffsetFetchRequest.Answer(List(OffsetFetchRequest.Stored("input", 0, 5L, 2, Some("meta"), 0)), 0)
        )
      case Api.SaslAuthenticate => (SaslAuthenticateRequest(token), SaslAuthenticateResponse(0, None, ByteVector(9, 8), 0L))

  val written: List[Written] =
    List(
      Written("ApiVersions", Api.ApiVersions, _ => apiVersions),
      Written("FindCoordinator", Api.FindCoordinator, _ => coordinators),
      Written("SaslHandshake", Api.SaslHandshake, _ => handshake),
      Written("SaslAuthenticate", Api.SaslAuthenticate, _ => SaslAuthenticateRequest(token)),
      Written("StreamsGroupHeartbeat", Api.StreamsGroupHeartbeat, _ => heartbeat),
      Written("StreamsGroupHeartbeat quiet", Api.StreamsGroupHeartbeat, _ => quietHeartbeat),
      Written("OffsetCommit", Api.OffsetCommit, _ => commit),
      Written("OffsetFetch", Api.OffsetFetch, _ => fetch),
      Written("OffsetFetch anonymous", Api.OffsetFetch, _ => anonymousFetch)
    ) ++ Api.values.toList.map(api => Written(s"$api sample", api, sample(api, _)._1))

  val read: List[Read] =
    List(
      Read("ApiVersions", Api.ApiVersions, _ => apiVersions, _ => Some(ApiVersionsResponse(0, List(ApiVersion(10, 0, 6), ApiVersion(18, 0, 5))))),
      // A broker that does not read the version asked for answers in version 0, listing what it reads.
      Read(
        "ApiVersions in version 0",
        Api.ApiVersions,
        _ => apiVersions,
        _ => Some(ApiVersionsResponse(35, List(ApiVersion(18, 0, 2)))),
        Some(List(3))
      ),
      Read(
        "FindCoordinator",
        Api.FindCoordinator,
        _ => coordinators,
        _ => Some(List(Coordinator("app", 1, "broker", 9092, 0, None), Coordinator("other", -1, "", -1, 15, Some("not available"))))
      ),
      Read("SaslHandshake", Api.SaslHandshake, _ => handshake, _ => Some(SaslHandshakeResponse(33, List("PLAIN", "SCRAM-SHA-256")))),
      Read(
        "SaslAuthenticate",
        Api.SaslAuthenticate,
        _ => SaslAuthenticateRequest(token),
        _ => Some(SaslAuthenticateResponse(58, Some("wrong"), ByteVector(9, 8), 1234L))
      ),
      Read("StreamsGroupHeartbeat", Api.StreamsGroupHeartbeat, _ => heartbeat, version => Some(heartbeatAnswer(version))),
      Read(
        "StreamsGroupHeartbeat unchanged",
        Api.StreamsGroupHeartbeat,
        _ => heartbeat,
        version =>
          Some(StreamsGroupHeartbeatResponse(
            0,
            22,
            Some("fenced"),
            "member",
            4,
            0,
            if version == 0 then 0L else -1L,
            0,
            None,
            None,
            None,
            None,
            false,
            0,
            None
          ))
      ),
      Read(
        "OffsetCommit",
        Api.OffsetCommit,
        _ => commit,
        _ =>
          Some(
            List(OffsetCommitRequest.Answer("input", 0, 0), OffsetCommitRequest.Answer("input", 1, 113), OffsetCommitRequest.Answer("other", 3, 25))
          )
      ),
      Read(
        "OffsetFetch",
        Api.OffsetFetch,
        _ => fetch,
        _ =>
          import OffsetFetchRequest.{Answer, Stored}
          Some(Answer(
            List(Stored("input", 0, 5L, 2, Some("meta"), 0), Stored("input", 1, -1L, -1, None, 88), Stored("other", 3, 6000000000L, 1, Some(""), 0)),
            0
          ))
      ),
      Read("OffsetFetch refused", Api.OffsetFetch, _ => fetch, _ => Some(OffsetFetchRequest.Answer(Nil, 113))),
      // An answer for two groups, when one was asked about.
      Read("OffsetFetch two groups", Api.OffsetFetch, _ => fetch, _ => None)
    ) ++ Api.values.toList.map(api => Read(s"$api sample", api, sample(api, _)._1, version => Some(sample(api, version)._2)))
