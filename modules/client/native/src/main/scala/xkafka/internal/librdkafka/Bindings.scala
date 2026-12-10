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

package xkafka.internal.librdkafka

import scala.scalanative.unsafe.*

// The glue code holds the shim's cryptography and sockets too, which call OpenSSL directly, so every program that links the glue code links
// libssl and libcrypto.
// Each call that can wait, for the broker or for librdkafka to finish, is marked `@blocking`, so that the garbage collector does not wait for the
// thread making it to reach a safepoint before it collects.
@link("rdkafka") @link("ssl") @link("crypto") @extern
private[xkafka] object Bindings:
  def xkafka_version_str(): CString = extern

  def xkafka_producer_new(
      brokers: CString,
      clientId: CString,
      propertyNames: Ptr[CString],
      propertyValues: Ptr[CString],
      propertyCount: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  @blocking
  def xkafka_producer_destroy(producer: CVoidPtr, timeoutMs: CInt): Unit = extern

  def xkafka_mock_bootstraps(client: CVoidPtr, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CString = extern

  def xkafka_mock_topic_create(client: CVoidPtr, topic: CString, partitions: CInt, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CInt =
    extern

  def xkafka_mock_request_errors(
      client: CVoidPtr,
      apiKey: CShort,
      codes: Ptr[CInt],
      count: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_headers_new(count: CSize): CVoidPtr = extern

  def xkafka_headers_destroy(headers: CVoidPtr): Unit = extern

  def xkafka_headers_add(
      headers: CVoidPtr,
      name: CString,
      value: CVoidPtr,
      valueSize: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_batch_new(capacity: CSize): CVoidPtr = extern

  def xkafka_batch_add(
      producer: CVoidPtr,
      batch: CVoidPtr,
      topic: CString,
      partition: CInt,
      timestamp: CLongLong,
      key: CVoidPtr,
      keySize: CSize,
      value: CVoidPtr,
      valueSize: CSize,
      headers: CVoidPtr,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_producer_poll(producer: CVoidPtr, timeoutMs: CInt): Unit = extern
  @blocking
  def xkafka_producer_flush(producer: CVoidPtr, timeoutMs: CInt): Unit = extern

  def xkafka_batch_pending(batch: CVoidPtr): CSize = extern

  def xkafka_batch_error_at(producer: CVoidPtr, batch: CVoidPtr, index: CSize, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CInt = extern

  def xkafka_batch_count(batch: CVoidPtr): CSize = extern

  def xkafka_batch_partition_at(batch: CVoidPtr, index: CSize): CInt = extern

  def xkafka_batch_offset_at(batch: CVoidPtr, index: CSize): CLongLong = extern

  def xkafka_batch_timestamp_at(batch: CVoidPtr, index: CSize): CLongLong = extern

  def xkafka_batch_free(batch: CVoidPtr): Unit = extern

  def xkafka_consumer_new(
      brokers: CString,
      clientId: CString,
      groupId: CString,
      autoOffsetReset: CString,
      propertyNames: Ptr[CString],
      propertyValues: Ptr[CString],
      propertyCount: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  @blocking
  def xkafka_consumer_destroy(consumer: CVoidPtr): Unit = extern

  def xkafka_consumer_take_rebalance(consumer: CVoidPtr): CVoidPtr = extern

  def xkafka_rebalance_kind(event: CVoidPtr): CInt = extern

  def xkafka_rebalance_partitions(event: CVoidPtr): CVoidPtr = extern

  def xkafka_consumer_cooperative(consumer: CVoidPtr): CInt = extern

  def xkafka_consumer_apply_rebalance(
      consumer: CVoidPtr,
      event: CVoidPtr,
      startTopics: Ptr[CString],
      startPartitions: Ptr[CInt],
      startOffsets: Ptr[CLongLong],
      startLeaderEpochs: Ptr[CInt],
      startCount: CSize
  ): Unit = extern

  def xkafka_subscription_new(count: CSize): CVoidPtr = extern

  def xkafka_subscription_destroy(subscription: CVoidPtr): Unit = extern

  def xkafka_subscription_add(subscription: CVoidPtr, topic: CString): Unit = extern

  def xkafka_consumer_subscribe(consumer: CVoidPtr, subscription: CVoidPtr, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CInt = extern

  @blocking
  def xkafka_consumer_poll(consumer: CVoidPtr, timeoutMs: CInt, status: Ptr[CInt], error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CVoidPtr =
    extern

  def xkafka_consumer_poll_batch(
      consumer: CVoidPtr,
      timeoutMs: CInt,
      capacity: CInt,
      messages: Ptr[CVoidPtr],
      kinds: Ptr[CInt],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_message_destroy(message: CVoidPtr): Unit = extern

  def xkafka_message_topic(message: CVoidPtr): CString = extern

  def xkafka_message_partition(message: CVoidPtr): CInt = extern

  def xkafka_message_offset(message: CVoidPtr): CLongLong = extern

  def xkafka_message_timestamp(message: CVoidPtr): CLongLong = extern

  def xkafka_message_timestamp_type(message: CVoidPtr): CInt = extern

  def xkafka_message_leader_epoch(message: CVoidPtr): CInt = extern

  def xkafka_message_key(message: CVoidPtr): CVoidPtr = extern

  def xkafka_message_key_size(message: CVoidPtr): CSize = extern

  def xkafka_message_value(message: CVoidPtr): CVoidPtr = extern

  def xkafka_message_value_size(message: CVoidPtr): CSize = extern

  def xkafka_message_header_count(message: CVoidPtr): CSize = extern

  def xkafka_message_header_at(
      message: CVoidPtr,
      index: CSize,
      name: Ptr[CString],
      value: Ptr[Ptr[Byte]],
      valueSize: Ptr[CSize],
      hasValue: Ptr[CInt]
  ): CInt = extern

  def xkafka_consumer_assignment(consumer: CVoidPtr, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CVoidPtr = extern

  def xkafka_assignment_destroy(assignment: CVoidPtr): Unit = extern

  def xkafka_assignment_count(assignment: CVoidPtr): CSize = extern

  def xkafka_assignment_topic_at(assignment: CVoidPtr, index: CSize): CString = extern

  def xkafka_assignment_partition_at(assignment: CVoidPtr, index: CSize): CInt = extern

  @blocking
  def xkafka_consumer_committed(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  def xkafka_committed_offset_at(committed: CVoidPtr, index: CSize): CLongLong = extern

  def xkafka_committed_leader_epoch_at(committed: CVoidPtr, index: CSize): CInt = extern

  def xkafka_committed_metadata_at(committed: CVoidPtr, index: CSize, size: Ptr[CSize]): CVoidPtr = extern

  def xkafka_committed_destroy(committed: CVoidPtr): Unit = extern

  def xkafka_consumer_position(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      offsets: Ptr[CLongLong],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_consumer_watermark_offsets(
      consumer: CVoidPtr,
      topic: CString,
      partition: CInt,
      low: Ptr[CLongLong],
      high: Ptr[CLongLong],
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_consumer_offsets_for_times(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      timestamps: Ptr[CLongLong],
      count: CSize,
      offsets: Ptr[CLongLong],
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_consumer_metadata(
      consumer: CVoidPtr,
      topic: CString,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  def xkafka_metadata_destroy(metadata: CVoidPtr): Unit = extern

  def xkafka_metadata_topic_count(metadata: CVoidPtr): CSize = extern

  def xkafka_metadata_topic_at(metadata: CVoidPtr, topicIndex: CSize): CString = extern

  def xkafka_metadata_partition_count_at(metadata: CVoidPtr, topicIndex: CSize): CSize = extern

  def xkafka_metadata_partition_at(metadata: CVoidPtr, topicIndex: CSize, partitionIndex: CSize): CInt = extern

  def xkafka_admin_new(
      brokers: CString,
      clientId: CString,
      propertyNames: Ptr[CString],
      propertyValues: Ptr[CString],
      propertyCount: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  @blocking
  def xkafka_admin_destroy(client: CVoidPtr): Unit = extern

  @blocking
  def xkafka_admin_create_topics(
      client: CVoidPtr,
      names: Ptr[CString],
      partitions: Ptr[CInt],
      replication: Ptr[CInt],
      configNames: Ptr[CString],
      configValues: Ptr[CString],
      configCounts: Ptr[CSize],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_admin_delete_topics(
      client: CVoidPtr,
      names: Ptr[CString],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_admin_create_partitions(
      client: CVoidPtr,
      topic: CString,
      count: CInt,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_admin_delete_records(
      client: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      offsets: Ptr[CLongLong],
      count: CSize,
      timeoutMs: CInt,
      codes: Ptr[CInt],
      lowWatermarks: Ptr[CLongLong],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_admin_list_offsets(
      client: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      codes: Ptr[CInt],
      offsets: Ptr[CLongLong],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_error_string(code: CInt): CString = extern

  @blocking
  def xkafka_admin_describe_topic_configs(
      client: CVoidPtr,
      names: Ptr[CString],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  @blocking
  def xkafka_admin_alter_topic_configs(
      client: CVoidPtr,
      topics: Ptr[CString],
      names: Ptr[CString],
      values: Ptr[CString],
      operations: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  @blocking
  def xkafka_admin_elect_preferred_leaders(
      client: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      codes: Ptr[CInt],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_configs_resource_count(configs: CVoidPtr): CSize = extern

  def xkafka_configs_resource_name(configs: CVoidPtr, resourceIndex: CSize): CString = extern

  def xkafka_configs_resource_error(configs: CVoidPtr, resourceIndex: CSize): CInt = extern

  def xkafka_configs_resource_error_string(configs: CVoidPtr, resourceIndex: CSize): CString = extern

  def xkafka_configs_entry_count(configs: CVoidPtr, resourceIndex: CSize): CSize = extern

  def xkafka_configs_entry_name(configs: CVoidPtr, resourceIndex: CSize, entryIndex: CSize): CString = extern

  def xkafka_configs_entry_value(configs: CVoidPtr, resourceIndex: CSize, entryIndex: CSize): CString = extern

  def xkafka_configs_entry_source(configs: CVoidPtr, resourceIndex: CSize, entryIndex: CSize): CInt = extern

  def xkafka_configs_entry_is_sensitive(configs: CVoidPtr, resourceIndex: CSize, entryIndex: CSize): CInt = extern

  def xkafka_configs_entry_is_read_only(configs: CVoidPtr, resourceIndex: CSize, entryIndex: CSize): CInt = extern

  def xkafka_configs_destroy(configs: CVoidPtr): Unit = extern

  @blocking
  def xkafka_admin_describe_cluster(client: CVoidPtr, timeoutMs: CInt, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CVoidPtr = extern

  def xkafka_cluster_id(cluster: CVoidPtr): CString = extern

  def xkafka_cluster_controller(cluster: CVoidPtr): CVoidPtr = extern

  def xkafka_cluster_broker_count(cluster: CVoidPtr): CSize = extern

  def xkafka_cluster_broker_at(cluster: CVoidPtr, index: CSize): CVoidPtr = extern

  def xkafka_cluster_destroy(cluster: CVoidPtr): Unit = extern

  def xkafka_node_id(node: CVoidPtr): CInt = extern

  def xkafka_node_host(node: CVoidPtr): CString = extern

  def xkafka_node_port(node: CVoidPtr): CInt = extern

  def xkafka_node_rack(node: CVoidPtr): CString = extern

  @blocking
  def xkafka_admin_describe_topics(
      client: CVoidPtr,
      names: Ptr[CString],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  def xkafka_topics_count(topics: CVoidPtr): CSize = extern

  def xkafka_topic_name(topics: CVoidPtr, topic: CSize): CString = extern

  def xkafka_topic_error(topics: CVoidPtr, topic: CSize): CInt = extern

  def xkafka_topic_error_string(topics: CVoidPtr, topic: CSize): CString = extern

  def xkafka_topic_id_most(topics: CVoidPtr, topic: CSize): CLongLong = extern

  def xkafka_topic_id_least(topics: CVoidPtr, topic: CSize): CLongLong = extern

  def xkafka_topic_internal(topics: CVoidPtr, topic: CSize): CInt = extern

  def xkafka_topic_partition_count(topics: CVoidPtr, topic: CSize): CSize = extern

  def xkafka_topic_partition_at(topics: CVoidPtr, topic: CSize, partition: CSize): CInt = extern

  def xkafka_topic_partition_leader(topics: CVoidPtr, topic: CSize, partition: CSize): CInt = extern

  def xkafka_topic_replica_count(topics: CVoidPtr, topic: CSize, partition: CSize): CSize = extern

  def xkafka_topic_replica_at(topics: CVoidPtr, topic: CSize, partition: CSize, replica: CSize): CInt = extern

  def xkafka_topic_in_sync_count(topics: CVoidPtr, topic: CSize, partition: CSize): CSize = extern

  def xkafka_topic_in_sync_at(topics: CVoidPtr, topic: CSize, partition: CSize, replica: CSize): CInt = extern

  def xkafka_topics_destroy(topics: CVoidPtr): Unit = extern

  @blocking
  def xkafka_admin_list_groups(client: CVoidPtr, timeoutMs: CInt, error: CString, errorSize: CSize, errorCode: Ptr[CInt]): CVoidPtr = extern

  def xkafka_groups_count(groups: CVoidPtr): CSize = extern

  def xkafka_groups_id_at(groups: CVoidPtr, index: CSize): CString = extern

  def xkafka_groups_state_at(groups: CVoidPtr, index: CSize): CInt = extern

  def xkafka_groups_destroy(groups: CVoidPtr): Unit = extern

  @blocking
  def xkafka_admin_describe_groups(
      client: CVoidPtr,
      groups: Ptr[CString],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  def xkafka_descriptions_count(descriptions: CVoidPtr): CSize = extern

  def xkafka_description_group(descriptions: CVoidPtr, group: CSize): CString = extern

  def xkafka_description_error(descriptions: CVoidPtr, group: CSize): CInt = extern

  def xkafka_description_error_string(descriptions: CVoidPtr, group: CSize): CString = extern

  def xkafka_description_simple(descriptions: CVoidPtr, group: CSize): CInt = extern

  def xkafka_description_state(descriptions: CVoidPtr, group: CSize): CInt = extern

  def xkafka_description_assignor(descriptions: CVoidPtr, group: CSize): CString = extern

  def xkafka_description_coordinator_id(descriptions: CVoidPtr, group: CSize): CInt = extern

  def xkafka_description_coordinator_host(descriptions: CVoidPtr, group: CSize): CString = extern

  def xkafka_description_coordinator_port(descriptions: CVoidPtr, group: CSize): CInt = extern

  def xkafka_description_coordinator_rack(descriptions: CVoidPtr, group: CSize): CString = extern

  def xkafka_description_member_count(descriptions: CVoidPtr, group: CSize): CSize = extern

  def xkafka_member_id(descriptions: CVoidPtr, group: CSize, member: CSize): CString = extern

  def xkafka_member_instance_id(descriptions: CVoidPtr, group: CSize, member: CSize): CString = extern

  def xkafka_member_client_id(descriptions: CVoidPtr, group: CSize, member: CSize): CString = extern

  def xkafka_member_host(descriptions: CVoidPtr, group: CSize, member: CSize): CString = extern

  def xkafka_member_partition_count(descriptions: CVoidPtr, group: CSize, member: CSize): CSize = extern

  def xkafka_member_topic_at(descriptions: CVoidPtr, group: CSize, member: CSize, index: CSize): CString = extern

  def xkafka_member_partition_at(descriptions: CVoidPtr, group: CSize, member: CSize, index: CSize): CInt = extern

  def xkafka_descriptions_destroy(descriptions: CVoidPtr): Unit = extern

  @blocking
  def xkafka_admin_list_group_offsets(
      client: CVoidPtr,
      group: CString,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CVoidPtr = extern

  @blocking
  def xkafka_admin_alter_group_offsets(
      client: CVoidPtr,
      group: CString,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      offsets: Ptr[CLongLong],
      leaderEpochs: Ptr[CInt],
      metadata: CString,
      metadataSizes: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      codes: Ptr[CInt],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_admin_delete_group_offsets(
      client: CVoidPtr,
      group: CString,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      codes: Ptr[CInt],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_admin_delete_groups(
      client: CVoidPtr,
      groups: Ptr[CString],
      count: CSize,
      timeoutMs: CInt,
      codes: Ptr[CInt],
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_consumer_assign(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      startTopics: Ptr[CString],
      startPartitions: Ptr[CInt],
      startOffsets: Ptr[CLongLong],
      startLeaderEpochs: Ptr[CInt],
      startCount: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_consumer_pause(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  def xkafka_consumer_resume(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      count: CSize,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_consumer_seek(
      consumer: CVoidPtr,
      topic: CString,
      partition: CInt,
      offset: CLongLong,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_producer_init_transactions(
      producer: CVoidPtr,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt],
      fatal: Ptr[CInt],
      retriable: Ptr[CInt],
      transactionAbortRequired: Ptr[CInt]
  ): CInt = extern

  def xkafka_producer_begin_transaction(
      producer: CVoidPtr,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt],
      fatal: Ptr[CInt],
      retriable: Ptr[CInt],
      transactionAbortRequired: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_producer_commit_transaction(
      producer: CVoidPtr,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt],
      fatal: Ptr[CInt],
      retriable: Ptr[CInt],
      transactionAbortRequired: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_producer_abort_transaction(
      producer: CVoidPtr,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt],
      fatal: Ptr[CInt],
      retriable: Ptr[CInt],
      transactionAbortRequired: Ptr[CInt]
  ): CInt = extern

  def xkafka_consumer_group_metadata(consumer: CVoidPtr): CVoidPtr = extern

  def xkafka_group_metadata_new(groupId: CString, generationId: CInt, memberId: CString): CVoidPtr = extern

  def xkafka_consumer_group_metadata_destroy(metadata: CVoidPtr): Unit = extern

  @blocking
  def xkafka_producer_send_offsets(
      producer: CVoidPtr,
      metadata: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      offsets: Ptr[CLongLong],
      leaderEpochs: Ptr[CInt],
      offsetMetadata: CString,
      offsetMetadataSizes: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt],
      fatal: Ptr[CInt],
      retriable: Ptr[CInt],
      transactionAbortRequired: Ptr[CInt]
  ): CInt = extern

  @blocking
  def xkafka_consumer_commit(
      consumer: CVoidPtr,
      topics: Ptr[CString],
      partitions: Ptr[CInt],
      offsets: Ptr[CLongLong],
      leaderEpochs: Ptr[CInt],
      metadata: CString,
      metadataSizes: Ptr[CInt],
      count: CSize,
      timeoutMs: CInt,
      error: CString,
      errorSize: CSize,
      errorCode: Ptr[CInt]
  ): CInt = extern
