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

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import munit.FunSuite
import org.apache.kafka.common.message.*
import org.apache.kafka.common.protocol.{ApiKeys, Message, MessageUtil}
import org.apache.kafka.common.protocol.types.RawTaggedField
import scodec.bits.ByteVector
import ProtocolCases.{ClientId, CorrelationId}

/** The bytes the Java client writes for each of [[ProtocolCases]], against the fixtures every platform reads them from, and the versions this codec
  * does not write, against the ones it does.
  */
final class ProtocolGoldenSuite extends FunSuite:
  private def bytes(message: Message, version: Short): ByteVector = ByteVector(MessageUtil.toByteBufferAccessor(message, version).buffer())

  private def framed(header: ByteVector, body: ByteVector): ByteVector =
    ByteVector(ByteBuffer.allocate(4).putInt((header ++ body).size.toInt).array()) ++ header ++ body

  private def javaRequest(key: ApiKeys, version: Short, body: Message): ByteVector =
    val header = new RequestHeaderData().setRequestApiKey(key.id).setRequestApiVersion(version).setCorrelationId(CorrelationId).setClientId(ClientId)
    // The heartbeat goes through the Java client's builder, which leaves out what an older version cannot carry.
    val built =
      body match
        case heartbeat: StreamsGroupHeartbeatRequestData =>
          new org.apache.kafka.common.requests.StreamsGroupHeartbeatRequest.Builder(heartbeat.duplicate()).build(version).data()
        case other => other
    framed(bytes(header, key.requestHeaderVersion(version)), bytes(built, version))

  /** An answer as the broker sends it, with a tagged field this codec does not know in every flexible structure that has room for one. */
  private def javaResponse(key: ApiKeys, version: Short, body: Message): ByteVector =
    val headerVersion = key.responseHeaderVersion(version)
    val header        = new ResponseHeaderData().setCorrelationId(CorrelationId)
    bytes(if headerVersion >= 1 then tagged(header) else header, headerVersion) ++ bytes(body, version)

  private def tagged[M <: Message](message: M): M =
    val _ = message.unknownTaggedFields().add(new RawTaggedField(90, Array[Byte](1, 2, 3)))
    message

  test("every version this codec writes is one the Java client writes, under the same key"):
    assertEquals(keys.map(_._1).toSet, Api.values.toSet)
    keys.foreach: (api, key) =>
      assertEquals(api.key, key.id)
      ProtocolCases.versions(api).foreach: version =>
        assert(key.isVersionSupported(version), s"$api $version")
        assertEquals(api.flexible, key.requestHeaderVersion(version) == 2.toShort, s"$api $version")

  /** What the Java client writes for each request of [[ProtocolCases]]. */
  private def javaWritten(name: String, api: Api, version: Short): ByteVector =
    val key = keys.toMap.apply(api)
    name match
      case "ApiVersions" => javaRequest(key, version, new ApiVersionsRequestData().setClientSoftwareName("xkafka").setClientSoftwareVersion("0.6.0"))
      case "FindCoordinator" =>
        javaRequest(key, version, new FindCoordinatorRequestData().setKeyType(0).setCoordinatorKeys(List("app", "other").asJava))
      case "SaslHandshake"         => javaRequest(key, version, new SaslHandshakeRequestData().setMechanism("SCRAM-SHA-512"))
      case "SaslAuthenticate"      => javaRequest(key, version, new SaslAuthenticateRequestData().setAuthBytes("n,,n=user,r=nonce".getBytes("UTF-8")))
      case "StreamsGroupHeartbeat" => javaRequest(key, version, javaHeartbeatRequest)
      case "StreamsGroupHeartbeat quiet" => javaRequest(key, version, javaQuietHeartbeat)
      case "OffsetCommit"                => javaRequest(key, version, javaCommitRequest)
      case "OffsetFetch"                 => javaRequest(key, version, javaFetchRequest)
      case "OffsetFetch anonymous"       =>
        val anonymous =
          new OffsetFetchRequestData().setGroups(
            List(new OffsetFetchRequestData.OffsetFetchRequestGroup().setGroupId("app").setMemberId(null).setMemberEpoch(-1).setTopics(
              List(new OffsetFetchRequestData.OffsetFetchRequestTopics().setName("input").setPartitionIndexes(List[Integer](0).asJava)).asJava
            )).asJava
          )
        javaRequest(key, version, anonymous)
      case sampled => javaRequest(key, version, javaSample(api, version)._1).ensuring(sampled == s"$api sample", sampled)

  /** What the broker writes for each answer of [[ProtocolCases]]. */
  private def javaRead(name: String, api: Api, version: Short): ByteVector =
    val key = keys.toMap.apply(api)
    name match
      case "ApiVersions" =>
        val listed = new ApiVersionsResponseData.ApiVersionCollection()
        listed.add(new ApiVersionsResponseData.ApiVersion().setApiKey(10).setMinVersion(0).setMaxVersion(6))
        listed.add(new ApiVersionsResponseData.ApiVersion().setApiKey(18).setMinVersion(0).setMaxVersion(5))
        listed.iterator().asScala.foreach(tagged)
        val features = new ApiVersionsResponseData.SupportedFeatureKeyCollection()
        features.add(new ApiVersionsResponseData.SupportedFeatureKey().setName("metadata.version").setMinVersion(1).setMaxVersion(27))
        javaResponse(
          key,
          version,
          tagged(
            new ApiVersionsResponseData().setErrorCode(0).setApiKeys(listed).setThrottleTimeMs(5).setSupportedFeatures(features)
              .setFinalizedFeaturesEpoch(3)
          )
        )
      case "ApiVersions in version 0" =>
        val listed = new ApiVersionsResponseData.ApiVersionCollection()
        listed.add(new ApiVersionsResponseData.ApiVersion().setApiKey(18).setMinVersion(0).setMaxVersion(2))
        javaResponse(key, 0, new ApiVersionsResponseData().setErrorCode(35).setApiKeys(listed))
      case "FindCoordinator" =>
        val found =
          tagged(
            new FindCoordinatorResponseData.Coordinator().setKey("app").setNodeId(1).setHost("broker").setPort(9092).setErrorCode(0)
              .setErrorMessage(null)
          )
        val missing =
          new FindCoordinatorResponseData.Coordinator().setKey("other").setNodeId(-1).setHost("").setPort(-1).setErrorCode(15)
            .setErrorMessage("not available")
        javaResponse(key, version, tagged(new FindCoordinatorResponseData().setThrottleTimeMs(0).setCoordinators(List(found, missing).asJava)))
      case "SaslHandshake" =>
        javaResponse(key, version, new SaslHandshakeResponseData().setErrorCode(33).setMechanisms(List("PLAIN", "SCRAM-SHA-256").asJava))
      case "SaslAuthenticate" => javaResponse(
          key,
          version,
          tagged(
            new SaslAuthenticateResponseData().setErrorCode(58).setErrorMessage("wrong").setAuthBytes(Array[Byte](9, 8)).setSessionLifetimeMs(1234L)
          )
        )
      case "StreamsGroupHeartbeat"           => javaResponse(key, version, javaHeartbeatAnswer(version))
      case "StreamsGroupHeartbeat unchanged" => javaResponse(
          key,
          version,
          new StreamsGroupHeartbeatResponseData().setErrorCode(22).setErrorMessage("fenced").setMemberId("member").setMemberEpoch(4).setStatus(null)
        )
      case "OffsetCommit" =>
        import OffsetCommitResponseData as J
        def partition(index: Int, code: Int) = tagged(new J.OffsetCommitResponsePartition().setPartitionIndex(index).setErrorCode(code.toShort))
        javaResponse(
          key,
          version,
          tagged(new J().setThrottleTimeMs(4).setTopics(
            List(
              tagged(new J.OffsetCommitResponseTopic().setName("input").setPartitions(List(partition(0, 0), partition(1, 113)).asJava)),
              new J.OffsetCommitResponseTopic().setName("other").setPartitions(List(partition(3, 25)).asJava)
            ).asJava
          ))
        )
      case "OffsetFetch" =>
        import OffsetFetchResponseData as J
        def partition(index: Int, offset: Long, leaderEpoch: Int, metadata: String, code: Int) =
          tagged(
            new J.OffsetFetchResponsePartitions().setPartitionIndex(index).setCommittedOffset(offset).setCommittedLeaderEpoch(leaderEpoch)
              .setMetadata(metadata).setErrorCode(code.toShort)
          )
        javaResponse(
          key,
          version,
          tagged(new J().setThrottleTimeMs(4).setGroups(
            List(tagged(new J.OffsetFetchResponseGroup().setGroupId("app").setErrorCode(0).setTopics(
              List(
                tagged(
                  new J.OffsetFetchResponseTopics().setName("input")
                    .setPartitions(List(partition(0, 5L, 2, "meta", 0), partition(1, -1L, -1, null, 88)).asJava)
                ),
                new J.OffsetFetchResponseTopics().setName("other").setPartitions(List(partition(3, 6000000000L, 1, "", 0)).asJava)
              ).asJava
            ))).asJava
          ))
        )
      case "OffsetFetch refused" =>
        import OffsetFetchResponseData as J
        javaResponse(key, version, new J().setGroups(List(new J.OffsetFetchResponseGroup().setGroupId("app").setErrorCode(113)).asJava))
      case "OffsetFetch two groups" =>
        import OffsetFetchResponseData as J
        javaResponse(
          key,
          version,
          new J().setGroups(List(new J.OffsetFetchResponseGroup().setGroupId("app"), new J.OffsetFetchResponseGroup().setGroupId("b")).asJava)
        )
      case sampled => javaResponse(key, version, javaSample(api, version)._2).ensuring(sampled == s"$api sample", sampled)

  /** The fixtures as Scala source, as `ProtocolFixtures.scala` holds them. */
  private def fixtures(requests: Map[String, String], answers: Map[String, String]): String =
    def entries(of: Map[String, String]) = of.toList.sorted.map((key, hex) => s"""    "$key" -> "$hex"""").mkString(",\n")
    s"""object ProtocolFixtures:
       |  val requests: Map[String, String] = Map(
       |${entries(requests)}
       |  )
       |
       |  val answers: Map[String, String] = Map(
       |${entries(answers)}
       |  )
       |""".stripMargin

  test("the fixtures hold the bytes the Java client writes for each case, in every version this codec writes"):
    val requests = ProtocolCases.written.flatMap(w => w.versions.map(v => ProtocolCases.key(w.name, v) -> javaWritten(w.name, w.api, v).toHex)).toMap
    val answers  = ProtocolCases.read.flatMap(r => r.versions.map(v => ProtocolCases.key(r.name, v) -> javaRead(r.name, r.api, v).toHex)).toMap
    if requests != ProtocolFixtures.requests || answers != ProtocolFixtures.answers then
      val recorded = Path.of("target", "ProtocolFixtures.scala")
      val _        = Files.writeString(recorded, fixtures(requests, answers))
      fail(s"The fixtures differ from what the Java client writes; $recorded holds what it writes now")

  private def javaHeartbeatRequest: StreamsGroupHeartbeatRequestData =
    import StreamsGroupHeartbeatRequestData as J
    val subtopology =
      new J.Subtopology().setSubtopologyId("0").setSourceTopics(List("input").asJava).setSourceTopicRegex(List("in-.*").asJava)
        .setStateChangelogTopics(
          List(
            new J.TopicInfo().setName("app-counts-changelog").setPartitions(0).setReplicationFactor(1)
              .setTopicConfigs(List(new J.KeyValue().setKey("cleanup.policy").setValue("compact")).asJava)
          ).asJava
        ).setRepartitionSinkTopics(List("app-by-key-repartition").asJava)
        .setRepartitionSourceTopics(List(new J.TopicInfo().setName("app-other-repartition").setPartitions(4).setReplicationFactor(3)).asJava)
        .setCopartitionGroups(
          List(
            new J.CopartitionGroup().setSourceTopics(List[java.lang.Short](0.toShort).asJava)
              .setSourceTopicRegex(List[java.lang.Short](0.toShort).asJava).setRepartitionSourceTopics(List[java.lang.Short](0.toShort).asJava)
          ).asJava
        )
    new J().setGroupId("app").setMemberId("member").setMemberEpoch(3).setEndpointInformationEpoch(2).setInstanceId("instance").setRackId("rack")
      .setRebalanceTimeoutMs(300000).setTopology(new J.Topology().setEpoch(1).setSubtopologies(List(subtopology).asJava))
      .setActiveTasks(List(new J.TaskIds().setSubtopologyId("0").setPartitions(List[Integer](0, 2).asJava)).asJava)
      .setStandbyTasks(List(new J.TaskIds().setSubtopologyId("1").setPartitions(List[Integer](1).asJava)).asJava)
      .setWarmupTasks(List.empty[J.TaskIds].asJava).setProcessId("process").setUserEndpoint(new J.Endpoint().setHost("host").setPort(65000))
      .setClientTags(List(new J.KeyValue().setKey("zone").setValue("a")).asJava)
      .setTaskOffsets(List(new J.TaskOffset().setSubtopologyId("0").setPartition(0).setOffset(5L)).asJava)
      .setTaskEndOffsets(List(new J.TaskOffset().setSubtopologyId("0").setPartition(0).setOffset(6000000000L)).asJava).setShutdownApplication(true)

  private def javaQuietHeartbeat: StreamsGroupHeartbeatRequestData =
    new StreamsGroupHeartbeatRequestData().setGroupId("app").setMemberId("member").setMemberEpoch(3).setEndpointInformationEpoch(2)

  /** The answers differ between versions only in the recovery lag, 32 bits in version 0 and 64 after, and in the request to describe the topology. */
  private def javaHeartbeatAnswer(version: Short): StreamsGroupHeartbeatResponseData =
    import StreamsGroupHeartbeatResponseData as J
    val endpoint =
      tagged(
        new J.EndpointToPartitions().setUserEndpoint(tagged(new J.Endpoint().setHost("host").setPort(65000)))
          .setActivePartitions(List(tagged(new J.TopicPartition().setTopic("input").setPartitions(List[Integer](0, 2).asJava))).asJava)
          .setStandbyPartitions(List.empty[J.TopicPartition].asJava)
      )
    val answer =
      new J().setThrottleTimeMs(1).setErrorCode(0).setErrorMessage(null).setMemberId("member").setMemberEpoch(4).setHeartbeatIntervalMs(5000)
        .setTaskOffsetIntervalMs(60000).setStatus(List(tagged(new J.Status().setStatusCode(3).setStatusDetail("missing"))).asJava)
        .setActiveTasks(List(tagged(new J.TaskIds().setSubtopologyId("0").setPartitions(List[Integer](0, 2).asJava))).asJava)
        .setStandbyTasks(List(new J.TaskIds().setSubtopologyId("1").setPartitions(List[Integer](1).asJava)).asJava)
        .setWarmupTasks(List.empty[J.TaskIds].asJava).setEndpointInformationEpoch(6).setPartitionsByUserEndpoint(List(endpoint).asJava)
    tagged(
      if version == 0 then answer.setAcceptableRecoveryLagLegacy(7)
      else answer.setAcceptableRecoveryLag(7000000000L).setTopologyDescriptionRequired(true)
    )

  private def javaCommitRequest: OffsetCommitRequestData =
    import OffsetCommitRequestData as J
    def partition(index: Int, offset: Long, leaderEpoch: Int, metadata: String) =
      new J.OffsetCommitRequestPartition().setPartitionIndex(index).setCommittedOffset(offset).setCommittedLeaderEpoch(leaderEpoch)
        .setCommittedMetadata(metadata)
    new J().setGroupId("app").setGenerationIdOrMemberEpoch(3).setMemberId("member").setGroupInstanceId("instance").setTopics(
      List(
        new J.OffsetCommitRequestTopic().setName("input")
          .setPartitions(List(partition(0, 5L, 2, "meta"), partition(1, 6000000000L, -1, null)).asJava),
        new J.OffsetCommitRequestTopic().setName("other").setPartitions(List(partition(3, 0L, 1, "")).asJava)
      ).asJava
    )

  private def javaFetchRequest: OffsetFetchRequestData =
    import OffsetFetchRequestData as J
    new J().setRequireStable(true).setGroups(
      List(new J.OffsetFetchRequestGroup().setGroupId("app").setMemberId("member").setMemberEpoch(3).setTopics(
        List(
          new J.OffsetFetchRequestTopics().setName("input").setPartitionIndexes(List[Integer](0, 1).asJava),
          new J.OffsetFetchRequestTopics().setName("other").setPartitionIndexes(List.empty[Integer].asJava)
        ).asJava
      )).asJava
    )

  private val keys: List[(Api, ApiKeys)] =
    List(
      Api.OffsetCommit                          -> ApiKeys.OFFSET_COMMIT,
      Api.OffsetFetch                           -> ApiKeys.OFFSET_FETCH,
      Api.ApiVersions                           -> ApiKeys.API_VERSIONS,
      Api.FindCoordinator                       -> ApiKeys.FIND_COORDINATOR,
      Api.SaslHandshake                         -> ApiKeys.SASL_HANDSHAKE,
      Api.SaslAuthenticate                      -> ApiKeys.SASL_AUTHENTICATE,
      Api.StreamsGroupHeartbeat                 -> ApiKeys.STREAMS_GROUP_HEARTBEAT,
      Api.StreamsGroupTopologyDescriptionUpdate -> ApiKeys.STREAMS_GROUP_TOPOLOGY_DESCRIPTION_UPDATE
    )

  /** How each version this codec does not write compares with the versions it does: whether its request, and then its answer, has the same bytes. */
  private val outside: Map[(Api, Int), (Boolean, Boolean)] =
    Map(
      // Versions 0 to 2 have no body and answer without tagged fields.
      (Api.ApiVersions, 0) -> (false, false),
      (Api.ApiVersions, 1) -> (false, false),
      (Api.ApiVersions, 2) -> (false, false),
      // Version 5 asks the broker to check the cluster and node it is (KIP-1242); its answer is laid out as version 4's.
      (Api.ApiVersions, 5) -> (false, true),
      // Versions 0 to 3 find one coordinator at a time.
      (Api.FindCoordinator, 0) -> (false, false),
      (Api.FindCoordinator, 1) -> (false, false),
      (Api.FindCoordinator, 2) -> (false, false),
      (Api.FindCoordinator, 3) -> (false, false),
      // Version 0 has version 1's bytes, but after it the client sends bare SASL tokens instead of SaslAuthenticate requests.
      (Api.SaslHandshake, 0) -> (true, true),
      // Versions 0 and 1 are not flexible, and version 0 answers without the session lifetime.
      (Api.SaslAuthenticate, 0) -> (false, false),
      (Api.SaslAuthenticate, 1) -> (false, false),
      // Versions 2 to 7 are not flexible.
      (Api.OffsetCommit, 2) -> (false, false),
      (Api.OffsetCommit, 3) -> (false, false),
      (Api.OffsetCommit, 4) -> (false, false),
      (Api.OffsetCommit, 5) -> (false, false),
      (Api.OffsetCommit, 6) -> (false, false),
      (Api.OffsetCommit, 7) -> (false, false),
      // Version 8 has version 9's bytes; version 9 is the first a member of a group under KIP-848 may send.
      (Api.OffsetCommit, 8) -> (true, true),
      // Version 10 names topics by id (KIP-848).
      (Api.OffsetCommit, 10) -> (false, false),
      // Versions 1 to 5 are not flexible, and versions 1 to 7 ask about one group.
      (Api.OffsetFetch, 1) -> (false, false),
      (Api.OffsetFetch, 2) -> (false, false),
      (Api.OffsetFetch, 3) -> (false, false),
      (Api.OffsetFetch, 4) -> (false, false),
      (Api.OffsetFetch, 5) -> (false, false),
      (Api.OffsetFetch, 6) -> (false, false),
      (Api.OffsetFetch, 7) -> (false, false),
      // Version 8 asks without the member's id and epoch; its answer is laid out as version 9's.
      (Api.OffsetFetch, 8) -> (false, true),
      // Version 10 names topics by id (KIP-848).
      (Api.OffsetFetch, 10) -> (false, false)
    )

  private def every(key: ApiKeys): List[Short] = (key.oldestVersion.toInt to key.latestVersion(true).toInt).map(_.toShort).toList

  test("every version the Java client defines is one this codec writes or one whose difference is recorded here"):
    keys.foreach: (api, key) =>
      every(key).foreach: version =>
        val written = version >= api.lowest && version <= api.highest
        assert(written != outside.contains((api, version.toInt)), s"$api $version: written by the codec, or its difference recorded, but not both")
    outside.keys.foreach: (api, version) =>
      assert(
        keys.toMap.get(api).exists(key => every(key).contains(version.toShort)),
        s"$api $version is recorded but the Java client does not define it"
      )

  /** The Java client's request and the broker's answer for [[ProtocolCases.sample]], in a given version. */
  private def javaSample(api: Api, version: Short): (Message, Message) =
    api match
      case Api.ApiVersions =>
        val listed = new ApiVersionsResponseData.ApiVersionCollection()
        listed.add(new ApiVersionsResponseData.ApiVersion().setApiKey(18).setMinVersion(0).setMaxVersion(4))
        (
          if version < 3 then new ApiVersionsRequestData()
          else new ApiVersionsRequestData().setClientSoftwareName("xkafka").setClientSoftwareVersion("0.6.0"),
          new ApiVersionsResponseData().setErrorCode(0).setApiKeys(listed)
        )
      case Api.FindCoordinator => (
          if version < 4 then new FindCoordinatorRequestData().setKey("app")
          else new FindCoordinatorRequestData().setCoordinatorKeys(List("app").asJava),
          if version < 4 then new FindCoordinatorResponseData().setErrorCode(0).setErrorMessage(null).setNodeId(1).setHost("broker").setPort(9092)
          else
            new FindCoordinatorResponseData().setCoordinators(
              List(new FindCoordinatorResponseData.Coordinator().setKey("app").setNodeId(1).setHost("broker").setPort(9092).setErrorMessage(null))
                .asJava
            )
        )
      case Api.SaslHandshake =>
        (new SaslHandshakeRequestData().setMechanism("PLAIN"), new SaslHandshakeResponseData().setErrorCode(0).setMechanisms(List("PLAIN").asJava))
      case Api.StreamsGroupHeartbeat                 => (javaHeartbeatRequest, javaHeartbeatAnswer(version))
      case Api.StreamsGroupTopologyDescriptionUpdate =>
        import StreamsGroupTopologyDescriptionUpdateRequestData as J
        def node(name: String, kind: Int, topics: List[String], sink: String, stores: List[String], successors: List[String]) =
          new J.TopologyDescriptionNode().setName(name).setNodeType(kind.toByte).setSourceTopics(topics.asJava).setSinkTopic(sink)
            .setStores(stores.asJava).setSuccessors(successors.asJava)
        (
          new J().setGroupId("app").setMemberId("member").setTopologyEpoch(3).setTopologyDescription(new J.TopologyDescription().setSubtopologies(
            List(new J.TopologyDescriptionSubtopology().setSubtopologyId("0").setNodes(
              List(
                node("count", 2, Nil, null, List("counts"), List("write")),
                node("read", 1, List("in"), null, Nil, List("count")),
                node("write", 3, Nil, "out", Nil, Nil)
              ).asJava
            )).asJava
          )),
          new StreamsGroupTopologyDescriptionUpdateResponseData().setThrottleTimeMs(5).setErrorCode(0).setErrorMessage(null)
        )
      case Api.OffsetCommit =>
        import OffsetCommitRequestData as J
        import OffsetCommitResponseData as A
        (
          new J().setGroupId("app").setGenerationIdOrMemberEpoch(3).setMemberId("member").setTopics(
            List(new J.OffsetCommitRequestTopic().setName("input").setPartitions(
              List(
                new J.OffsetCommitRequestPartition().setPartitionIndex(0).setCommittedOffset(5L).setCommittedLeaderEpoch(2)
                  .setCommittedMetadata("meta")
              ).asJava
            )).asJava
          ),
          new A().setTopics(
            List(
              new A.OffsetCommitResponseTopic().setName("input")
                .setPartitions(List(new A.OffsetCommitResponsePartition().setPartitionIndex(0)).asJava)
            ).asJava
          )
        )
      case Api.OffsetFetch =>
        import OffsetFetchRequestData as J
        import OffsetFetchResponseData as A
        val grouped = version >= 8
        (
          if grouped then
            new J().setRequireStable(true).setGroups(
              List(
                new J.OffsetFetchRequestGroup().setGroupId("app").setMemberId("member").setMemberEpoch(3)
                  .setTopics(List(new J.OffsetFetchRequestTopics().setName("input").setPartitionIndexes(List[Integer](0).asJava)).asJava)
              ).asJava
            )
          else
            new J().setGroupId("app").setRequireStable(version >= 7)
              .setTopics(List(new J.OffsetFetchRequestTopic().setName("input").setPartitionIndexes(List[Integer](0).asJava)).asJava)
          ,
          if grouped then
            new A().setGroups(
              List(new A.OffsetFetchResponseGroup().setGroupId("app").setTopics(
                List(new A.OffsetFetchResponseTopics().setName("input").setPartitions(
                  List(
                    new A.OffsetFetchResponsePartitions().setPartitionIndex(0).setCommittedOffset(5L).setCommittedLeaderEpoch(2).setMetadata("meta")
                  ).asJava
                )).asJava
              )).asJava
            )
          else
            new A().setTopics(
              List(new A.OffsetFetchResponseTopic().setName("input").setPartitions(
                List(new A.OffsetFetchResponsePartition().setPartitionIndex(0).setCommittedOffset(5L).setCommittedLeaderEpoch(2).setMetadata("meta"))
                  .asJava
              )).asJava
            )
        )
      case Api.SaslAuthenticate => (
          new SaslAuthenticateRequestData().setAuthBytes("n,,n=user,r=nonce".getBytes("UTF-8")),
          new SaslAuthenticateResponseData().setErrorCode(0).setErrorMessage(null).setAuthBytes(Array[Byte](9, 8))
        )

  test("each version this codec does not write differs from the ones it writes as recorded"):
    keys.foreach: (api, key) =>
      every(key).filterNot(version => version >= api.lowest && version <= api.highest).foreach: version =>
        val (request, read)           = ProtocolCases.sample(api, version)
        val (javaWrites, javaAnswers) = javaSample(api, version)
        val (sameRequest, sameAnswer) = outside((api, version.toInt))
        val written                   = Frame.request(request, version, CorrelationId, ClientId)
        assertEquals(written == javaRequest(key, version, javaWrites), sameRequest, s"$api $version request")
        val answered = Frame.response(request, version, CorrelationId)(javaResponse(key, version, javaAnswers))
        assertEquals(answered == Right(read), sameAnswer, s"$api $version answer: $answered")
