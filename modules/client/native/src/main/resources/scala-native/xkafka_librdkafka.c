#ifdef SCALANATIVE_LINK_RDKAFKA

#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafka_mock.h>

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct xkafka_batch_s;

typedef struct xkafka_delivery_s {
        int complete;
        rd_kafka_resp_err_t error;
        int32_t partition;
        int64_t offset;
        int64_t timestamp;
        struct xkafka_batch_s *owner;
} xkafka_delivery_t;

/* Delivery reports arrive after the enqueue returns, so the slots they write
 * into are heap allocated and outlive the call that produced them. A report
 * can arrive on the polling thread while the batch is still being enqueued on
 * another, so `pending` is only touched atomically. A report writes its slot
 * before releasing its count, and the slots are read only once `pending` has
 * been seen at zero, so the slots themselves need no lock. */
typedef struct xkafka_batch_s {
        size_t capacity;
        size_t count;
        size_t pending;
        xkafka_delivery_t *slots;
        /* The security failure behind the batch's failed deliveries, taken from
         * the producer once, when the first of them is read. */
        int security_read;
        int32_t security_error;
        char security_message[512];
} xkafka_batch_t;

/* A rebalance the callback received and left for the consumer to apply. */
typedef struct xkafka_rebalance_s {
        rd_kafka_resp_err_t err;
        /* A revocation of partitions the group already gave away, which only
         * the callback can still tell. */
        int lost;
        rd_kafka_topic_partition_list_t *partitions;
        struct xkafka_rebalance_s *next;
} xkafka_rebalance_t;

/* Per-client state reached through the librdkafka opaque.
 *
 * A refused certificate or a rejected credential is reported to the error
 * callback and never reaches a delivery report, which only ever sees the
 * retries ending. The last such failure is recorded here so the call that was
 * waiting can report the cause. librdkafka runs the callback on its own
 * thread, so the slot is guarded. */
typedef struct xkafka_client_s {
        /* Rebalances waiting to be taken, oldest first. The callback that adds
         * them and the call that takes them both run under the consumer's
         * permit, so they are never touched at once. */
        xkafka_rebalance_t *pending;
        xkafka_rebalance_t *last;
        int closing;
        pthread_mutex_t lock;
        int32_t security_error;
        char security_message[512];
        /* A consumer's error met after a batch of messages, which the next poll
         * reports, so that the messages before it are not lost with it. Only
         * the consumer's polls touch it, and they run one at a time. */
        rd_kafka_message_t *held;
} xkafka_client_t;

static xkafka_client_t *xkafka_client_new(void) {
        xkafka_client_t *state = (xkafka_client_t *)calloc(1, sizeof(xkafka_client_t));
        if (state == NULL)
                return NULL;
        if (pthread_mutex_init(&state->lock, NULL) != 0) {
                free(state);
                return NULL;
        }
        return state;
}

static void xkafka_client_free(xkafka_client_t *state) {
        if (state == NULL)
                return;
        pthread_mutex_destroy(&state->lock);
        free(state);
}

const char *xkafka_version_str(void) { return rd_kafka_version_str(); }

/* The build's identity, which the JavaScript backend compares with the one it
 * was compiled against, so a library built from other shim sources is refused
 * when it loads. Builds that do not set it have none. */
#ifndef XKAFKA_SHIM_ID
#define XKAFKA_SHIM_ID ""
#endif
const char *xkafka_shim_id(void) { return XKAFKA_SHIM_ID; }

/* Failures report their librdkafka code alongside their text, both written
 * through the caller's own out-parameters. Nothing is shared between clients,
 * so concurrent failures on separate handles cannot overwrite each other. */
static void xkafka_set_error_at(char *error,
                                size_t error_size,
                                int32_t *error_code,
                                const char *value,
                                int32_t code) {
        if (error_code != NULL)
                *error_code = code;
        if (error != NULL && error_size > 0)
                snprintf(error, error_size, "%s", value);
}

/* RD_KAFKA_RESP_ERR_UNKNOWN, for failures the shim raises itself. */
static void xkafka_set_error(char *error, size_t error_size, int32_t *error_code, const char *value) {
        xkafka_set_error_at(error, error_size, error_code, value, -1);
}

/* A failure as librdkafka reports it, where _FATAL, which only says the client is done, is reported as the failure that made it so,
 * so it is classified by its cause, as the Java client classifies it. So is a record purged because the client is done, which
 * librdkafka gives up once a failure is fatal. */
static void xkafka_set_failure(rd_kafka_t *client, char *error, size_t error_size, int32_t *error_code, const char *value,
                               rd_kafka_resp_err_t code) {
        char reason[512];
        rd_kafka_resp_err_t cause;

        if ((code == RD_KAFKA_RESP_ERR__FATAL || code == RD_KAFKA_RESP_ERR__PURGE_QUEUE || code == RD_KAFKA_RESP_ERR__PURGE_INFLIGHT) &&
            client != NULL) {
                cause = rd_kafka_fatal_error(client, reason, sizeof(reason));
                if (cause != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code, reason, cause);
                        return;
                }
        }
        xkafka_set_error_at(error, error_size, error_code, value, code);
}

/* Whether the client has met a failure librdkafka holds fatal. */
static int xkafka_fatal(rd_kafka_t *client) {
        char reason[8];

        return client != NULL && rd_kafka_fatal_error(client, reason, sizeof(reason)) != RD_KAFKA_RESP_ERR_NO_ERROR;
}

/* Only the two failures that a waiting call cannot otherwise explain are kept. */
static void xkafka_error_callback(rd_kafka_t *client,
                                  int err,
                                  const char *reason,
                                  void *opaque) {
        xkafka_client_t *state = (xkafka_client_t *)opaque;

        (void)client;
        if (state == NULL)
                return;
        /* Under TLS 1.3 a broker refuses a client certificate after the handshake, so the
         * alert arrives as a failed receive. OpenSSL names every alert it receives this way. */
        if (err == RD_KAFKA_RESP_ERR__TRANSPORT && reason != NULL && strstr(reason, "SSL alert number") != NULL)
                err = RD_KAFKA_RESP_ERR__SSL;
        if (err != RD_KAFKA_RESP_ERR__AUTHENTICATION && err != RD_KAFKA_RESP_ERR__SSL)
                return;

        pthread_mutex_lock(&state->lock);
        state->security_error = (int32_t)err;
        snprintf(state->security_message, sizeof(state->security_message), "%s",
                 reason == NULL ? rd_kafka_err2str((rd_kafka_resp_err_t)err) : reason);
        pthread_mutex_unlock(&state->lock);
}

/* Reports the recorded failure and clears it, so a later unrelated error is
 * never attributed to a connection that has since been repaired. */
static int xkafka_take_security_error(rd_kafka_t *client,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code) {
        xkafka_client_t *state = (xkafka_client_t *)rd_kafka_opaque(client);
        int found = 0;

        if (state == NULL)
                return 0;

        pthread_mutex_lock(&state->lock);
        if (state->security_error != 0) {
                xkafka_set_error_at(error, error_size, error_code,
                                    state->security_message, state->security_error);
                state->security_error = 0;
                found = 1;
        }
        pthread_mutex_unlock(&state->lock);
        return found;
}

/* Whether a failure is the client giving up on reaching the brokers, which a
 * recorded security failure explains. Any other failure is its own, however
 * long ago a handshake or login failed. */
static int xkafka_unreached(rd_kafka_resp_err_t err) {
        switch (err) {
        case RD_KAFKA_RESP_ERR__MSG_TIMED_OUT:
        case RD_KAFKA_RESP_ERR__TIMED_OUT:
        case RD_KAFKA_RESP_ERR__TRANSPORT:
        case RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN:
        case RD_KAFKA_RESP_ERR__AUTHENTICATION:
        case RD_KAFKA_RESP_ERR__SSL:
                return 1;
        default:
                return 0;
        }
}

static int xkafka_conf_set(rd_kafka_conf_t *conf,
                           const char *name,
                           const char *value,
                           char *error,
                           size_t error_size,
                           int32_t *error_code) {
        /* rd_kafka_conf_set writes its own message, so only the code is set here. */
        if (rd_kafka_conf_set(conf, name, value, error, error_size) !=
            RD_KAFKA_CONF_OK) {
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR__INVALID_ARG;
                return -1;
        }
        return 0;
}

static int xkafka_conf_set_all(rd_kafka_conf_t *conf,
                               const char *const *names,
                               const char *const *values,
                               size_t count,
                               char *error,
                               size_t error_size,
                               int32_t *error_code) {
        size_t index;

        for (index = 0; index < count; index++) {
                if (xkafka_conf_set(conf, names[index], values[index], error,
                                    error_size, error_code) != 0)
                        return -1;
        }
        return 0;
}

static void xkafka_delivery_callback(rd_kafka_t *client,
                                     const rd_kafka_message_t *message,
                                     void *opaque) {
        xkafka_delivery_t *delivery =
            (xkafka_delivery_t *)message->_private;
        (void)client;
        (void)opaque;

        if (delivery == NULL)
                return;

        delivery->error = message->err;
        delivery->partition = message->partition;
        delivery->offset = message->offset;
        delivery->timestamp = rd_kafka_message_timestamp(message, NULL);
        delivery->complete = 1;

        if (delivery->owner != NULL)
                __atomic_sub_fetch(&delivery->owner->pending, 1, __ATOMIC_RELEASE);
}

rd_kafka_t *xkafka_producer_new(const char *brokers,
                                const char *client_id,
                                const char *const *property_names,
                                const char *const *property_values,
                                size_t property_count,
                                char *error,
                                size_t error_size,
                                int32_t *error_code) {
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        rd_kafka_t *producer;
        xkafka_client_t *state = xkafka_client_new();

        if (state == NULL) {
                rd_kafka_conf_destroy(conf);
                xkafka_set_error(error, error_size, error_code,
                                 "could not allocate the client state");
                return NULL;
        }

        /* The opaque travels with the client, so the error callback and the calls
         * that read it reach the same state. */
        rd_kafka_conf_set_opaque(conf, state);
        rd_kafka_conf_set_error_cb(conf, xkafka_error_callback);
        rd_kafka_conf_set_dr_msg_cb(conf, xkafka_delivery_callback);

        if (xkafka_conf_set_all(conf, property_names, property_values,
                                property_count, error, error_size, error_code) != 0 ||
            xkafka_conf_set(conf, "bootstrap.servers", brokers, error,
                            error_size, error_code) != 0) {
                rd_kafka_conf_destroy(conf);
                xkafka_client_free(state);
                return NULL;
        }
        if (client_id != NULL &&
            xkafka_conf_set(conf, "client.id", client_id, error, error_size, error_code) !=
                0) {
                rd_kafka_conf_destroy(conf);
                xkafka_client_free(state);
                return NULL;
        }

        producer =
            rd_kafka_new(RD_KAFKA_PRODUCER, conf, error, error_size);
        if (producer == NULL) {
                /* rd_kafka_new owns conf only on success, and the opaque with it. */
                /* It wrote its own message; every way it fails is a setting it cannot use. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR_INVALID_CONFIG;
                rd_kafka_conf_destroy(conf);
                xkafka_client_free(state);
                return NULL;
        }
        return producer;
}

void xkafka_producer_destroy(rd_kafka_t *producer, int timeout_ms) {
        xkafka_client_t *state;

        if (producer == NULL)
                return;

        /* Read before destroying, since the opaque is unreachable afterwards. */
        state = (xkafka_client_t *)rd_kafka_opaque(producer);
        /* Records already accepted are delivered first, for as long as the caller
         * allows. Whatever is still outstanding afterwards is dropped. */
        rd_kafka_flush(producer, timeout_ms);
        rd_kafka_destroy(producer);
        xkafka_client_free(state);
}

rd_kafka_headers_t *xkafka_headers_new(size_t count) {
        return rd_kafka_headers_new(count);
}

void xkafka_headers_destroy(rd_kafka_headers_t *headers) {
        if (headers != NULL)
                rd_kafka_headers_destroy(headers);
}

int xkafka_headers_add(rd_kafka_headers_t *headers,
                       const char *name,
                       const void *value,
                       size_t value_size,
                       char *error,
                       size_t error_size,
                       int32_t *error_code) {
        rd_kafka_resp_err_t result =
            rd_kafka_header_add(headers, name, -1, value, value_size);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return -1;
        }
        return 0;
}

xkafka_batch_t *xkafka_batch_new(size_t capacity) {
        xkafka_batch_t *batch;

        if (capacity == 0)
                return NULL;

        batch = (xkafka_batch_t *)calloc(1, sizeof(xkafka_batch_t));
        if (batch == NULL)
                return NULL;

        batch->slots =
            (xkafka_delivery_t *)calloc(capacity, sizeof(xkafka_delivery_t));
        if (batch->slots == NULL) {
                free(batch);
                return NULL;
        }

        batch->capacity = capacity;
        return batch;
}

/* Enqueues one message, returning 0 where the batch took it, 1 where the
 * producer has no room for it yet, -2 where it was refused because the
 * producer met a fatal failure, and -1 where it was refused otherwise. The message
 * owns a copy of its payload, so the caller's buffers may be released as soon
 * as this returns. */
int xkafka_batch_add(rd_kafka_t *producer,
                     xkafka_batch_t *batch,
                     const char *topic,
                     int32_t partition,
                     int64_t timestamp,
                     const void *key,
                     size_t key_size,
                     const void *value,
                     size_t value_size,
                     rd_kafka_headers_t *headers,
                     char *error,
                     size_t error_size,
                     int32_t *error_code) {
        xkafka_delivery_t *slot;
        rd_kafka_resp_err_t result;

        if (batch == NULL || batch->count >= batch->capacity) {
                if (headers != NULL)
                        rd_kafka_headers_destroy(headers);
                xkafka_set_error(error, error_size, error_code, "batch is full");
                return -1;
        }

        slot = &batch->slots[batch->count];
        slot->owner = batch;
        slot->partition = RD_KAFKA_PARTITION_UA;
        slot->offset = -1;
        slot->timestamp = -1;
        /* Counted before librdkafka has the message, since its report can arrive before producev returns. */
        __atomic_add_fetch(&batch->pending, 1, __ATOMIC_RELAXED);

        if (timestamp >= 0) {
                result = rd_kafka_producev(
                    producer, RD_KAFKA_V_TOPIC(topic),
                    RD_KAFKA_V_PARTITION(partition),
                    RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                    RD_KAFKA_V_TIMESTAMP(timestamp),
                    RD_KAFKA_V_KEY((void *)key, key_size),
                    RD_KAFKA_V_VALUE((void *)value, value_size),
                    RD_KAFKA_V_HEADERS(headers), RD_KAFKA_V_OPAQUE(slot),
                    RD_KAFKA_V_END);
        } else {
                result = rd_kafka_producev(
                    producer, RD_KAFKA_V_TOPIC(topic),
                    RD_KAFKA_V_PARTITION(partition),
                    RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
                    RD_KAFKA_V_KEY((void *)key, key_size),
                    RD_KAFKA_V_VALUE((void *)value, value_size),
                    RD_KAFKA_V_HEADERS(headers), RD_KAFKA_V_OPAQUE(slot),
                    RD_KAFKA_V_END);
        }

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                /* librdkafka only takes ownership of the headers on success. */
                if (headers != NULL)
                        rd_kafka_headers_destroy(headers);
                __atomic_sub_fetch(&batch->pending, 1, __ATOMIC_RELAXED);
        }

        switch (result) {
        case RD_KAFKA_RESP_ERR_NO_ERROR:
                break;
        case RD_KAFKA_RESP_ERR__QUEUE_FULL:
                return 1;
        /* A record too large for the producer is answered as its delivery, as
         * the Java client answers it. */
        case RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE:
                slot->error = result;
                slot->complete = 1;
                break;
        default:
                xkafka_set_failure(producer, error, error_size, error_code, rd_kafka_err2str(result), result);
                return xkafka_fatal(producer) ? -2 : -1;
        }

        batch->count++;
        return 0;
}

/* When a producer fails fatally, librdkafka purges its queues once, without
 * waiting for its broker threads, and sends nothing more. A record that reaches
 * a queue as that happens is missed, and its report would wait out the
 * record's message timeout. Purging again, and waiting for it, whenever the
 * producer is found fatal reports such a record at once. */
static void xkafka_purge_if_fatal(rd_kafka_t *producer) {
        if (xkafka_fatal(producer))
                rd_kafka_purge(producer, RD_KAFKA_PURGE_F_QUEUE);
}

/* Serves whatever delivery reports are ready, for up to the timeout. Enqueues may run alongside it. */
void xkafka_producer_poll(rd_kafka_t *producer, int timeout_ms) {
        xkafka_purge_if_fatal(producer);
        rd_kafka_poll(producer, timeout_ms);
}

/* Sends what the producer holds without waiting out its linger, and serves delivery reports, until nothing is
 * outstanding or the timeout passes. */
void xkafka_producer_flush(rd_kafka_t *producer, int timeout_ms) {
        xkafka_purge_if_fatal(producer);
        rd_kafka_flush(producer, timeout_ms);
}

size_t xkafka_batch_pending(const xkafka_batch_t *batch) {
        return batch == NULL ? 0 : __atomic_load_n(&batch->pending, __ATOMIC_ACQUIRE);
}

/* Reads the outcome of one delivery of a batch whose reports have all arrived,
 * returning 0 where it was delivered, -2 where it failed once the producer met a fatal failure, and -1 where it failed otherwise. */
int xkafka_batch_error_at(rd_kafka_t *producer,
                          xkafka_batch_t *batch,
                          size_t index,
                          char *error,
                          size_t error_size,
                          int32_t *error_code) {
        rd_kafka_resp_err_t err;

        if (batch == NULL || index >= batch->count) {
                xkafka_set_error(error, error_size, error_code, "no such delivery in the batch");
                return -1;
        }

        err = batch->slots[index].error;
        if (err == RD_KAFKA_RESP_ERR_NO_ERROR)
                return 0;

        /* Any failure but the client giving up on the brokers is the delivery's own. */
        if (!xkafka_unreached(err)) {
                xkafka_set_failure(producer, error, error_size, error_code, rd_kafka_err2str(err), err);
                return xkafka_fatal(producer) ? -2 : -1;
        }
        /* One that timed out once the producer met a fatal failure is reported as that failure, which made it fatal too, as
         * librdkafka retries nothing after it: a fenced producer's deliveries then say it was fenced. */
        if (xkafka_fatal(producer)) {
                xkafka_set_failure(producer, error, error_size, error_code, rd_kafka_err2str(RD_KAFKA_RESP_ERR__FATAL), RD_KAFKA_RESP_ERR__FATAL);
                return -2;
        }
        /* A delivery report that never reached a broker reports the retries
         * ending, so a recorded security failure is the cause. */
        if (!batch->security_read) {
                batch->security_read = 1;
                xkafka_take_security_error(producer, batch->security_message, sizeof(batch->security_message), &batch->security_error);
        }
        if (batch->security_error != 0)
                xkafka_set_error_at(error, error_size, error_code, batch->security_message, batch->security_error);
        else
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(err), err);
        return -1;
}

size_t xkafka_batch_count(const xkafka_batch_t *batch) {
        return batch == NULL ? 0 : batch->count;
}

int32_t xkafka_batch_partition_at(const xkafka_batch_t *batch, size_t index) {
        return batch->slots[index].partition;
}

int64_t xkafka_batch_offset_at(const xkafka_batch_t *batch, size_t index) {
        return batch->slots[index].offset;
}

int64_t xkafka_batch_timestamp_at(const xkafka_batch_t *batch, size_t index) {
        return batch->slots[index].timestamp;
}

/* Called only once every report has arrived, or after the producer has been destroyed and can no
 * longer reach the slots. */
void xkafka_batch_free(xkafka_batch_t *batch) {
        if (batch == NULL)
                return;

        free(batch->slots);
        free(batch);
}

/* Registering a rebalance callback turns off librdkafka's own assignment, so this
 * has to reproduce it, including the split between the eager and cooperative
 * protocols. */
static void xkafka_rebalance_apply(rd_kafka_t *client,
                                   rd_kafka_resp_err_t err,
                                   rd_kafka_topic_partition_list_t *partitions) {
        int cooperative =
            strcmp(rd_kafka_rebalance_protocol(client), "COOPERATIVE") == 0;

        switch (err) {
        case RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS:
                if (cooperative)
                        rd_kafka_error_destroy(rd_kafka_incremental_assign(client, partitions));
                else
                        rd_kafka_assign(client, partitions);
                break;
        case RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS:
                if (cooperative)
                        rd_kafka_error_destroy(rd_kafka_incremental_unassign(client, partitions));
                else
                        rd_kafka_assign(client, NULL);
                break;
        default:
                /* Any other outcome needs the assignment cleared to resynchronise. */
                rd_kafka_assign(client, NULL);
                break;
        }
}

static void xkafka_rebalance_free(xkafka_rebalance_t *event) {
        rd_kafka_topic_partition_list_destroy(event->partitions);
        free(event);
}

/* librdkafka waits for the assignment to change before it lets the group move
 * on, so leaving a revocation queued here holds its partitions until the
 * consumer applies it. While the consumer closes, nothing is left to take it,
 * so it applies at once. */
static void xkafka_rebalance_callback(rd_kafka_t *client,
                                      rd_kafka_resp_err_t err,
                                      rd_kafka_topic_partition_list_t *partitions,
                                      void *opaque) {
        xkafka_client_t *state = (xkafka_client_t *)opaque;
        xkafka_rebalance_t *event;

        if (state == NULL || state->closing) {
                xkafka_rebalance_apply(client, err, partitions);
                return;
        }
        event = (xkafka_rebalance_t *)calloc(1, sizeof(xkafka_rebalance_t));
        if (event == NULL) {
                xkafka_rebalance_apply(client, err, partitions);
                return;
        }
        event->err = err;
        event->lost = err == RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS && rd_kafka_assignment_lost(client);
        event->partitions = rd_kafka_topic_partition_list_copy(partitions);
        if (state->last == NULL)
                state->pending = event;
        else
                state->last->next = event;
        state->last = event;
}

/* The oldest rebalance the callback left, or NULL. The caller owns it until it
 * is applied. */
void *xkafka_consumer_take_rebalance(rd_kafka_t *consumer) {
        xkafka_client_t *state = (xkafka_client_t *)rd_kafka_opaque(consumer);
        xkafka_rebalance_t *event;

        if (state == NULL || state->pending == NULL)
                return NULL;
        event = state->pending;
        state->pending = event->next;
        if (state->pending == NULL)
                state->last = NULL;
        event->next = NULL;
        return event;
}

/* 1 for an assignment, 0 for a revocation, 2 for a revocation of partitions
 * already lost, and -1 for anything else. */
int xkafka_rebalance_kind(const void *event) {
        const xkafka_rebalance_t *taken = (const xkafka_rebalance_t *)event;

        switch (taken->err) {
        case RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS:
                return 1;
        case RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS:
                return taken->lost ? 2 : 0;
        default:
                return -1;
        }
}

/* Read with the xkafka_assignment accessors, and freed with the rebalance. */
const void *xkafka_rebalance_partitions(const void *event) {
        return ((const xkafka_rebalance_t *)event)->partitions;
}

/* Whether the group hands over only the partitions a rebalance names, rather
 * than replacing the whole assignment. */
int xkafka_consumer_cooperative(rd_kafka_t *consumer) {
        return strcmp(rd_kafka_rebalance_protocol(consumer), "COOPERATIVE") == 0;
}

/* Sets where the named partitions of a list about to be assigned start, with a
 * negative leader epoch for none. A partition the list does not hold is left out. */
static void xkafka_set_starts(rd_kafka_topic_partition_list_t *list,
                              const char *const *topics,
                              const int32_t *partitions,
                              const int64_t *offsets,
                              const int32_t *leader_epochs,
                              size_t count) {
        size_t index;

        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_t *entry =
                    rd_kafka_topic_partition_list_find(list, topics[index], partitions[index]);
                if (entry == NULL)
                        continue;
                entry->offset = offsets[index];
                if (leader_epochs[index] >= 0)
                        rd_kafka_topic_partition_set_leader_epoch(entry, leader_epochs[index]);
        }
}

/* Applies a taken rebalance, starting the named partitions of an assignment
 * where they are given, and frees it. */
void xkafka_consumer_apply_rebalance(rd_kafka_t *consumer,
                                     void *event,
                                     const char *const *start_topics,
                                     const int32_t *start_partitions,
                                     const int64_t *start_offsets,
                                     const int32_t *start_leader_epochs,
                                     size_t start_count) {
        xkafka_rebalance_t *taken = (xkafka_rebalance_t *)event;

        if (taken->err == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS && taken->partitions != NULL)
                xkafka_set_starts(taken->partitions, start_topics, start_partitions, start_offsets,
                                  start_leader_epochs, start_count);
        xkafka_rebalance_apply(consumer, taken->err, taken->partitions);
        xkafka_rebalance_free(taken);
}

rd_kafka_t *xkafka_consumer_new(const char *brokers,
                                const char *client_id,
                                const char *group_id,
                                const char *auto_offset_reset,
                                const char *const *property_names,
                                const char *const *property_values,
                                size_t property_count,
                                char *error,
                                size_t error_size,
                                int32_t *error_code) {
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        rd_kafka_t *consumer;
        rd_kafka_resp_err_t result;
        xkafka_client_t *state = xkafka_client_new();

        if (state == NULL) {
                rd_kafka_conf_destroy(conf);
                xkafka_set_error(error, error_size, error_code,
                                 "could not allocate the client state");
                return NULL;
        }

        /* The opaque travels with the client, so the callbacks, the queued
         * rebalances and the calls that report a security failure all reach the
         * same state. */
        rd_kafka_conf_set_opaque(conf, state);
        rd_kafka_conf_set_error_cb(conf, xkafka_error_callback);
        rd_kafka_conf_set_rebalance_cb(conf, xkafka_rebalance_callback);

        if (xkafka_conf_set_all(conf, property_names, property_values,
                                property_count, error, error_size, error_code) != 0 ||
            xkafka_conf_set(conf, "bootstrap.servers", brokers, error,
                            error_size, error_code) != 0 ||
            xkafka_conf_set(conf, "group.id", group_id, error, error_size, error_code) !=
                0 ||
            xkafka_conf_set(conf, "auto.offset.reset", auto_offset_reset, error,
                            error_size, error_code) != 0 ||
            xkafka_conf_set(conf, "enable.auto.commit", "false", error,
                            error_size, error_code) != 0 ||
            xkafka_conf_set(conf, "enable.auto.offset.store", "false", error,
                            error_size, error_code) != 0) {
                rd_kafka_conf_destroy(conf);
                xkafka_client_free(state);
                return NULL;
        }
        if (client_id != NULL &&
            xkafka_conf_set(conf, "client.id", client_id, error, error_size, error_code) !=
                0) {
                rd_kafka_conf_destroy(conf);
                xkafka_client_free(state);
                return NULL;
        }

        consumer =
            rd_kafka_new(RD_KAFKA_CONSUMER, conf, error, error_size);
        if (consumer == NULL) {
                /* rd_kafka_new owns conf only on success, and the opaque with it. */
                /* It wrote its own message; every way it fails is a setting it cannot use. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR_INVALID_CONFIG;
                rd_kafka_conf_destroy(conf);
                xkafka_client_free(state);
                return NULL;
        }

        result = rd_kafka_poll_set_consumer(consumer);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                rd_kafka_destroy(consumer);
                xkafka_client_free(state);
                return NULL;
        }
        return consumer;
}

/* Bounded by librdkafka's own group machinery rather than by the caller. Starting
 * the close on a queue would let a timeout apply, but the close only advances
 * while librdkafka's consumer queue is served, which this is not. */
void xkafka_consumer_destroy(rd_kafka_t *consumer) {
        xkafka_client_t *state;

        if (consumer == NULL)
                return;

        /* Read before destroying, since the opaque is unreachable afterwards. */
        state = (xkafka_client_t *)rd_kafka_opaque(consumer);
        /* librdkafka waits for every message it handed out before a client is destroyed. */
        if (state != NULL && state->held != NULL) {
                rd_kafka_message_destroy(state->held);
                state->held = NULL;
        }
        /* A rebalance nobody took is applied before the close, which cannot
         * finish while one is still waiting. */
        if (state != NULL) {
                state->closing = 1;
                for (xkafka_rebalance_t *event = (xkafka_rebalance_t *)xkafka_consumer_take_rebalance(consumer); event != NULL;
                     event = (xkafka_rebalance_t *)xkafka_consumer_take_rebalance(consumer))
                        xkafka_consumer_apply_rebalance(consumer, event, NULL, NULL, NULL, NULL, 0);
        }
        rd_kafka_consumer_close(consumer);
        rd_kafka_destroy(consumer);
        xkafka_client_free(state);
}

rd_kafka_topic_partition_list_t *xkafka_subscription_new(size_t count) {
        return rd_kafka_topic_partition_list_new((int)count);
}

void xkafka_subscription_destroy(
    rd_kafka_topic_partition_list_t *subscription) {
        if (subscription != NULL)
                rd_kafka_topic_partition_list_destroy(subscription);
}

void xkafka_subscription_add(rd_kafka_topic_partition_list_t *subscription,
                             const char *topic) {
        rd_kafka_topic_partition_list_add(subscription, topic,
                                          RD_KAFKA_PARTITION_UA);
}

int xkafka_consumer_subscribe(
    rd_kafka_t *consumer,
    const rd_kafka_topic_partition_list_t *subscription,
    char *error,
    size_t error_size,
    int32_t *error_code) {
        rd_kafka_resp_err_t result = rd_kafka_subscribe(consumer, subscription);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return -1;
        }
        return 0;
}

/* What a message the consumer took is: 1 a record, 2 the end of a partition, which only a consumer with enable.partition.eof reports, and
 * whose offset is the end reached, 0 nothing to report, which destroys it, and -1 a failure, set in the error slots, which destroys it too. */
static int xkafka_consumer_message(rd_kafka_t *consumer,
                                   rd_kafka_message_t *message,
                                   char *error,
                                   size_t error_size,
                                   int32_t *error_code) {
        if (message->err == RD_KAFKA_RESP_ERR_NO_ERROR)
                return 1;
        if (message->err == RD_KAFKA_RESP_ERR__PARTITION_EOF)
                return 2;
        /* librdkafka leaves the group when the poll interval is exceeded and rejoins on a later poll, after handing over the lost partitions,
         * so the notice it queues first is not a failure of the consumer. */
        if (message->err == RD_KAFKA_RESP_ERR__MAX_POLL_EXCEEDED) {
                rd_kafka_message_destroy(message);
                return 0;
        }
        if (!xkafka_unreached(message->err) || !xkafka_take_security_error(consumer, error, error_size, error_code))
                xkafka_set_failure(consumer, error, error_size, error_code, rd_kafka_message_errstr(message), message->err);
        rd_kafka_message_destroy(message);
        return -1;
}

/* The next message: one a batch held back, or else one librdkafka has within the timeout. */
static rd_kafka_message_t *xkafka_consumer_next(rd_kafka_t *consumer, int timeout_ms) {
        xkafka_client_t *state = (xkafka_client_t *)rd_kafka_opaque(consumer);
        rd_kafka_message_t *message;

        if (state != NULL && state->held != NULL) {
                message = state->held;
                state->held = NULL;
                return message;
        }
        return rd_kafka_consumer_poll(consumer, timeout_ms);
}

rd_kafka_message_t *xkafka_consumer_poll(rd_kafka_t *consumer,
                                         int timeout_ms,
                                         int *status,
                                         char *error,
                                         size_t error_size,
                                         int32_t *error_code) {
        rd_kafka_message_t *message = xkafka_consumer_next(consumer, timeout_ms);

        if (message == NULL) {
                *status = 0;
                return NULL;
        }
        *status = xkafka_consumer_message(consumer, message, error, error_size, error_code);
        return *status > 0 ? message : NULL;
}

/* Takes up to `capacity` messages into `messages`, each one's kind in `kinds` as xkafka_consumer_poll gives its status, and answers how many,
 * or -1 for a failure, set in the error slots. It waits up to the timeout for the first message and takes those librdkafka already has without
 * waiting. A batch keeps librdkafka's order: it ends with the end of a partition, and an error met after messages is held for the next call. */
int xkafka_consumer_poll_batch(rd_kafka_t *consumer,
                               int timeout_ms,
                               int capacity,
                               rd_kafka_message_t **messages,
                               int *kinds,
                               char *error,
                               size_t error_size,
                               int32_t *error_code) {
        xkafka_client_t *state = (xkafka_client_t *)rd_kafka_opaque(consumer);
        int count = 0;

        while (count < capacity) {
                rd_kafka_message_t *message = xkafka_consumer_next(consumer, count == 0 ? timeout_ms : 0);
                int kind;

                if (message == NULL)
                        break;
                if (count > 0 && state != NULL && message->err != RD_KAFKA_RESP_ERR_NO_ERROR &&
                    message->err != RD_KAFKA_RESP_ERR__PARTITION_EOF && message->err != RD_KAFKA_RESP_ERR__MAX_POLL_EXCEEDED) {
                        state->held = message;
                        break;
                }
                kind = xkafka_consumer_message(consumer, message, error, error_size, error_code);
                if (kind < 0)
                        return -1;
                if (kind == 0)
                        break;
                messages[count] = message;
                kinds[count] = kind;
                count++;
                if (kind == 2)
                        break;
        }
        return count;
}

/* ---- Test hooks ----
 * xkafka's own tests drive librdkafka's in-process mock cluster through these. Each acts only on the mock cluster librdkafka
 * made for a client created with test.mock.num.brokers, and refuses any other client, so none of them can reach a real cluster. */

static rd_kafka_mock_cluster_t *xkafka_mock_cluster_of(rd_kafka_t *client, char *error, size_t error_size, int32_t *error_code) {
        rd_kafka_mock_cluster_t *cluster = client != NULL ? rd_kafka_handle_mock_cluster(client) : NULL;

        if (cluster == NULL)
                xkafka_set_error(error, error_size, error_code, "the client is not one librdkafka made a mock cluster for");
        return cluster;
}

/* The mock cluster's bootstrap servers, which librdkafka owns, or NULL for a client without one. */
const char *xkafka_mock_bootstraps(rd_kafka_t *client, char *error, size_t error_size, int32_t *error_code) {
        rd_kafka_mock_cluster_t *cluster = xkafka_mock_cluster_of(client, error, error_size, error_code);

        return cluster != NULL ? rd_kafka_mock_cluster_bootstraps(cluster) : NULL;
}

int xkafka_mock_topic_create(rd_kafka_t *client, const char *topic, int partitions, char *error, size_t error_size, int32_t *error_code) {
        rd_kafka_mock_cluster_t *cluster = xkafka_mock_cluster_of(client, error, error_size, error_code);
        rd_kafka_resp_err_t result;

        if (cluster == NULL)
                return -1;
        result = rd_kafka_mock_topic_create(cluster, topic, partitions, 1);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return -1;
        }
        return 0;
}

/* The mock cluster answers the next `count` requests of API `api_key` with these error codes, one each. */
int xkafka_mock_request_errors(rd_kafka_t *client, int16_t api_key, const int32_t *codes, size_t count, char *error,
                               size_t error_size, int32_t *error_code) {
        rd_kafka_mock_cluster_t *cluster = xkafka_mock_cluster_of(client, error, error_size, error_code);
        rd_kafka_resp_err_t *errors;
        size_t index;

        if (cluster == NULL)
                return -1;
        errors = (rd_kafka_resp_err_t *)calloc(count > 0 ? count : 1, sizeof(*errors));
        if (errors == NULL) {
                xkafka_set_error(error, error_size, error_code, "could not allocate the request errors");
                return -1;
        }
        for (index = 0; index < count; index++)
                errors[index] = (rd_kafka_resp_err_t)codes[index];
        rd_kafka_mock_push_request_errors_array(cluster, api_key, count, errors);
        free(errors);
        return 0;
}

void xkafka_message_destroy(rd_kafka_message_t *message) {
        if (message != NULL)
                rd_kafka_message_destroy(message);
}

const char *xkafka_message_topic(const rd_kafka_message_t *message) {
        return rd_kafka_topic_name(message->rkt);
}

int32_t xkafka_message_partition(const rd_kafka_message_t *message) {
        return message->partition;
}

int64_t xkafka_message_offset(const rd_kafka_message_t *message) {
        return message->offset;
}

int64_t xkafka_message_timestamp(const rd_kafka_message_t *message) {
        return rd_kafka_message_timestamp(message, NULL);
}

/* 1 for a creation time, 2 for a log append time, 0 where there is none. */
int32_t xkafka_message_timestamp_type(const rd_kafka_message_t *message) {
        rd_kafka_timestamp_type_t type = RD_KAFKA_TIMESTAMP_NOT_AVAILABLE;

        rd_kafka_message_timestamp(message, &type);
        return (int32_t)type;
}

/* -1 where the broker reported none. */
int32_t xkafka_message_leader_epoch(const rd_kafka_message_t *message) {
        return rd_kafka_message_leader_epoch(message);
}

const void *xkafka_message_key(const rd_kafka_message_t *message) {
        return message->key;
}

size_t xkafka_message_key_size(const rd_kafka_message_t *message) {
        return message->key_len;
}

const void *xkafka_message_value(const rd_kafka_message_t *message) {
        return message->payload;
}

size_t xkafka_message_value_size(const rd_kafka_message_t *message) {
        return message->len;
}

size_t xkafka_message_header_count(const rd_kafka_message_t *message) {
        rd_kafka_headers_t *headers = NULL;
        if (rd_kafka_message_headers(message, &headers) !=
                RD_KAFKA_RESP_ERR_NO_ERROR ||
            headers == NULL)
                return 0;
        return rd_kafka_header_cnt(headers);
}

int xkafka_message_header_at(const rd_kafka_message_t *message,
                             size_t index,
                             const char **name,
                             const void **value,
                             size_t *value_size,
                             int *has_value) {
        rd_kafka_headers_t *headers = NULL;
        rd_kafka_resp_err_t result =
            rd_kafka_message_headers(message, &headers);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR)
                return -1;

        result = rd_kafka_header_get_all(headers, index, name, value,
                                         value_size);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR)
                return -1;
        *has_value = *value != NULL;
        return 0;
}

static rd_kafka_topic_partition_list_t *
xkafka_topic_partition_list(const char *const *topics,
                            const int32_t *partitions,
                            const int64_t *offset_values,
                            size_t count) {
        rd_kafka_topic_partition_list_t *native_offsets =
            rd_kafka_topic_partition_list_new((int)count);
        size_t index;

        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_t *entry =
                    rd_kafka_topic_partition_list_add(native_offsets,
                                                      topics[index],
                                                      partitions[index]);
                if (offset_values != NULL)
                        entry->offset = offset_values[index];
        }

        return native_offsets;
}

/* Offsets to commit, each with its leader epoch, negative for none, and its
 * metadata: `metadata_sizes[index]` bytes of `metadata`, each after the one
 * before, so a metadata holding NUL is kept whole; none where the size is 0.
 * librdkafka frees the metadata with the list, so it is allocated through
 * librdkafka. */
static rd_kafka_topic_partition_list_t *
xkafka_commit_list(rd_kafka_t *client,
                   const char *const *topics,
                   const int32_t *partitions,
                   const int64_t *offset_values,
                   const int32_t *leader_epochs,
                   const char *metadata,
                   const int32_t *metadata_sizes,
                   size_t count) {
        rd_kafka_topic_partition_list_t *native_offsets =
            xkafka_topic_partition_list(topics, partitions, offset_values, count);
        size_t index;
        size_t at = 0;

        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_t *entry = &native_offsets->elems[index];
                size_t size = metadata_sizes[index] > 0 ? (size_t)metadata_sizes[index] : 0;

                if (leader_epochs[index] >= 0)
                        rd_kafka_topic_partition_set_leader_epoch(entry, leader_epochs[index]);
                if (size > 0) {
                        entry->metadata = rd_kafka_mem_malloc(client, size);
                        memcpy(entry->metadata, metadata + at, size);
                        entry->metadata_size = size;
                }
                at += size;
        }
        return native_offsets;
}

void *xkafka_consumer_assignment(rd_kafka_t *consumer,
                                 char *error,
                                 size_t error_size,
                                 int32_t *error_code) {
        rd_kafka_topic_partition_list_t *assignment = NULL;
        rd_kafka_resp_err_t result = rd_kafka_assignment(consumer, &assignment);

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return NULL;
        }
        return assignment;
}

void xkafka_assignment_destroy(void *assignment) {
        rd_kafka_topic_partition_list_destroy(assignment);
}

size_t xkafka_assignment_count(const void *assignment) {
        return (size_t)((const rd_kafka_topic_partition_list_t *)assignment)->cnt;
}

const char *xkafka_assignment_topic_at(const void *assignment, size_t index) {
        return ((const rd_kafka_topic_partition_list_t *)assignment)->elems[index].topic;
}

int32_t xkafka_assignment_partition_at(const void *assignment, size_t index) {
        return ((const rd_kafka_topic_partition_list_t *)assignment)->elems[index].partition;
}

/* What the group committed for each partition, in request order, as a list
 * that the xkafka_committed_* accessors read and xkafka_committed_destroy
 * releases; NULL where the request or any partition failed. */
void *xkafka_consumer_committed(rd_kafka_t *consumer,
                                const char *const *topics,
                                const int32_t *partitions,
                                size_t count,
                                int timeout_ms,
                                char *error,
                                size_t error_size,
                                int32_t *error_code) {
        rd_kafka_topic_partition_list_t *native_offsets =
            xkafka_topic_partition_list(topics, partitions, NULL, count);
        rd_kafka_resp_err_t result =
            rd_kafka_committed(consumer, native_offsets, timeout_ms);
        size_t index;

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                rd_kafka_topic_partition_list_destroy(native_offsets);
                return NULL;
        }
        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_t *entry = &native_offsets->elems[index];
                if (entry->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code,
                                            rd_kafka_err2str(entry->err), entry->err);
                        rd_kafka_topic_partition_list_destroy(native_offsets);
                        return NULL;
                }
        }
        return native_offsets;
}

/* -1 where nothing is committed. */
int64_t xkafka_committed_offset_at(const void *committed, size_t index) {
        int64_t offset = ((const rd_kafka_topic_partition_list_t *)committed)->elems[index].offset;

        return offset >= 0 ? offset : -1;
}

/* -1 where none was committed. */
int32_t xkafka_committed_leader_epoch_at(const void *committed, size_t index) {
        return rd_kafka_topic_partition_get_leader_epoch(&((const rd_kafka_topic_partition_list_t *)committed)->elems[index]);
}

/* The metadata's bytes, which last as long as the list; size 0 where none was committed. */
const void *xkafka_committed_metadata_at(const void *committed, size_t index, size_t *size) {
        const rd_kafka_topic_partition_t *entry = &((const rd_kafka_topic_partition_list_t *)committed)->elems[index];

        *size = entry->metadata == NULL ? 0 : entry->metadata_size;
        return entry->metadata;
}

void xkafka_committed_destroy(void *committed) {
        rd_kafka_topic_partition_list_destroy(committed);
}

int xkafka_consumer_position(rd_kafka_t *consumer,
                             const char *const *topics,
                             const int32_t *partitions,
                             size_t count,
                             int64_t *offset_values,
                             char *error,
                             size_t error_size,
                             int32_t *error_code) {
        rd_kafka_topic_partition_list_t *native_offsets =
            xkafka_topic_partition_list(topics, partitions, NULL, count);
        rd_kafka_resp_err_t result = rd_kafka_position(consumer, native_offsets);
        size_t index;

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                rd_kafka_topic_partition_list_destroy(native_offsets);
                return -1;
        }
        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_t *entry = &native_offsets->elems[index];
                if (entry->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code,
                                            rd_kafka_err2str(entry->err), entry->err);
                        rd_kafka_topic_partition_list_destroy(native_offsets);
                        return -1;
                }
                offset_values[index] = entry->offset >= 0 ? entry->offset : -1;
        }
        rd_kafka_topic_partition_list_destroy(native_offsets);
        return 0;
}

int xkafka_consumer_watermark_offsets(rd_kafka_t *consumer,
                                      const char *topic,
                                      int32_t partition,
                                      int64_t *low,
                                      int64_t *high,
                                  int timeout_ms,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code) {
        rd_kafka_resp_err_t result = rd_kafka_query_watermark_offsets(
            consumer, topic, partition, low, high, timeout_ms);

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return -1;
        }
        return 0;
}

int xkafka_consumer_offsets_for_times(rd_kafka_t *consumer,
                                      const char *const *topics,
                                      const int32_t *partitions,
                                      const int64_t *timestamps,
                                      size_t count,
                                      int64_t *offset_values,
                                  int timeout_ms,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code) {
        rd_kafka_topic_partition_list_t *native_offsets =
            xkafka_topic_partition_list(topics, partitions, timestamps, count);
        rd_kafka_resp_err_t result =
            rd_kafka_offsets_for_times(consumer, native_offsets, timeout_ms);
        size_t index;

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                rd_kafka_topic_partition_list_destroy(native_offsets);
                return -1;
        }
        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_t *entry = &native_offsets->elems[index];
                if (entry->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code,
                                            rd_kafka_err2str(entry->err), entry->err);
                        rd_kafka_topic_partition_list_destroy(native_offsets);
                        return -1;
                }
                offset_values[index] = entry->offset >= 0 ? entry->offset : -1;
        }
        rd_kafka_topic_partition_list_destroy(native_offsets);
        return 0;
}

void *xkafka_consumer_metadata(rd_kafka_t *consumer,
                               const char *topic,
                               int timeout_ms,
                               char *error,
                               size_t error_size,
                               int32_t *error_code) {
        rd_kafka_topic_t *native_topic = NULL;
        const struct rd_kafka_metadata *metadata = NULL;
        rd_kafka_resp_err_t result;
        int topic_index;

        if (topic != NULL) {
                native_topic = rd_kafka_topic_new(consumer, topic, NULL);
                if (native_topic == NULL) {
                        xkafka_set_error(error, error_size, error_code,
                                         rd_kafka_err2str(rd_kafka_last_error()));
                        return NULL;
                }
        }

        result = rd_kafka_metadata(consumer, topic == NULL, native_topic,
                                   &metadata, timeout_ms);
        if (native_topic != NULL)
                rd_kafka_topic_destroy(native_topic);
        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return NULL;
        }

        for (topic_index = 0; topic_index < metadata->topic_cnt; topic_index++) {
                const rd_kafka_metadata_topic_t *topic_metadata =
                    &metadata->topics[topic_index];

                /* Only a topic's own error fails the call: a partition whose leader is offline is listed with the others, as the Java client
                 * lists it. */
                if (topic_metadata->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(topic_metadata->err),
                                            topic_metadata->err);
                        rd_kafka_metadata_destroy(metadata);
                        return NULL;
                }
        }
        return (void *)metadata;
}

void xkafka_metadata_destroy(void *metadata) {
        if (metadata != NULL)
                rd_kafka_metadata_destroy(
                    (const struct rd_kafka_metadata *)metadata);
}

size_t xkafka_metadata_topic_count(const void *metadata) {
        return (size_t)((const struct rd_kafka_metadata *)metadata)->topic_cnt;
}

const char *xkafka_metadata_topic_at(const void *metadata, size_t topic_index) {
        return ((const struct rd_kafka_metadata *)metadata)
            ->topics[topic_index]
            .topic;
}

size_t xkafka_metadata_partition_count_at(const void *metadata,
                                          size_t topic_index) {
        return (size_t)((const struct rd_kafka_metadata *)metadata)
            ->topics[topic_index]
            .partition_cnt;
}

int32_t xkafka_metadata_partition_at(const void *metadata,
                                     size_t topic_index,
                                     size_t partition_index) {
        return ((const struct rd_kafka_metadata *)metadata)
            ->topics[topic_index]
            .partitions[partition_index]
            .id;
}

/* librdkafka's admin calls are asynchronous: the request goes on a queue and the outcome arrives as
 * an event. Each helper below submits, waits for its event, and reports the first failure it finds,
 * because the portable API reports one failure rather than an outcome for each topic. */
/* Bounds a request, and the broker's work on it, by the call's timeout, as the Java client bounds the same requests. The timeout is the
 * client's own, always one librdkafka takes, so the setters' answers need no checking. */
static void xkafka_admin_timeouts(rd_kafka_AdminOptions_t *options, int timeout_ms) {
        char ignored[128];

        rd_kafka_AdminOptions_set_request_timeout(options, timeout_ms, ignored, sizeof(ignored));
        rd_kafka_AdminOptions_set_operation_timeout(options, timeout_ms, ignored, sizeof(ignored));
}

static int xkafka_admin_await(rd_kafka_queue_t *queue,
                              rd_kafka_event_type_t expected,
                              int timeout_ms,
                              char *error,
                              size_t error_size,
                              int32_t *error_code) {
        /* librdkafka ends the request with its own timed out result, so this waits a little longer than the request may take. */
        rd_kafka_event_t *event = rd_kafka_queue_poll(queue, timeout_ms + timeout_ms / 2);
        const rd_kafka_topic_result_t **results = NULL;
        size_t count = 0, index;
        int outcome = 0;

        if (event == NULL) {
                xkafka_set_error_at(error, error_size, error_code,
                                    "timed out waiting for the admin result",
                                    RD_KAFKA_RESP_ERR__TIMED_OUT);
                return -1;
        }
        if (rd_kafka_event_error(event) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code,
                                    rd_kafka_event_error_string(event),
                                    rd_kafka_event_error(event));
                rd_kafka_event_destroy(event);
                return -1;
        }

        if (expected == RD_KAFKA_EVENT_CREATETOPICS_RESULT)
                results = rd_kafka_CreateTopics_result_topics(rd_kafka_event_CreateTopics_result(event), &count);
        else if (expected == RD_KAFKA_EVENT_DELETETOPICS_RESULT)
                results = rd_kafka_DeleteTopics_result_topics(rd_kafka_event_DeleteTopics_result(event), &count);
        else if (expected == RD_KAFKA_EVENT_CREATEPARTITIONS_RESULT)
                results = rd_kafka_CreatePartitions_result_topics(rd_kafka_event_CreatePartitions_result(event), &count);

        for (index = 0; results != NULL && index < count; index++) {
                if (rd_kafka_topic_result_error(results[index]) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code,
                                            rd_kafka_topic_result_error_string(results[index]),
                                            rd_kafka_topic_result_error(results[index]));
                        outcome = -1;
                        break;
                }
        }

        rd_kafka_event_destroy(event);
        return outcome;
}

rd_kafka_t *xkafka_admin_new(const char *brokers,
                             const char *client_id,
                             const char *const *property_names,
                             const char *const *property_values,
                             size_t property_count,
                             char *error,
                             size_t error_size,
                             int32_t *error_code) {
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        rd_kafka_t *client;

        if (xkafka_conf_set_all(conf, property_names, property_values, property_count, error, error_size, error_code) != 0 ||
            xkafka_conf_set(conf, "bootstrap.servers", brokers, error, error_size, error_code) != 0) {
                rd_kafka_conf_destroy(conf);
                return NULL;
        }
        if (client_id != NULL && xkafka_conf_set(conf, "client.id", client_id, error, error_size, error_code) != 0) {
                rd_kafka_conf_destroy(conf);
                return NULL;
        }

        client = rd_kafka_new(RD_KAFKA_PRODUCER, conf, error, error_size);
        if (client == NULL) {
                /* rd_kafka_new already wrote the detail into error. Copying that buffer onto
                 * itself through snprintf has undefined behaviour. Every way it fails is a
                 * setting it cannot use. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR_INVALID_CONFIG;
                rd_kafka_conf_destroy(conf);
                return NULL;
        }
        return client;
}

void xkafka_admin_destroy(rd_kafka_t *client) {
        if (client != NULL)
                rd_kafka_destroy(client);
}

int xkafka_admin_create_topics(rd_kafka_t *client,
                               const char *const *names,
                               const int32_t *partitions,
                               const int32_t *replication,
                               const char *const *config_names,
                               const char *const *config_values,
                               const size_t *config_counts,
                               size_t count,
                               int timeout_ms,
                               char *error,
                               size_t error_size,
                               int32_t *error_code) {
        rd_kafka_NewTopic_t **topics = (rd_kafka_NewTopic_t **)calloc(count, sizeof(rd_kafka_NewTopic_t *));
        rd_kafka_queue_t *queue = rd_kafka_queue_new(client);
        rd_kafka_AdminOptions_t *options = rd_kafka_AdminOptions_new(client, RD_KAFKA_ADMIN_OP_CREATETOPICS);
        size_t index, configured = 0;

        xkafka_admin_timeouts(options, timeout_ms);
        int outcome = 0;

        if (topics == NULL) {
                xkafka_set_error(error, error_size, error_code, "could not allocate the topics to create");
                rd_kafka_AdminOptions_destroy(options);
                rd_kafka_queue_destroy(queue);
                return -1;
        }

        for (index = 0; index < count; index++) {
                size_t entry;
                topics[index] = rd_kafka_NewTopic_new(names[index], (int)partitions[index], (int)replication[index], error, error_size);
                if (topics[index] == NULL) {
                        /* The constructor already populated error. */
                        if (error_code != NULL)
                                *error_code = RD_KAFKA_RESP_ERR__INVALID_ARG;
                        outcome = -1;
                        break;
                }
                for (entry = 0; entry < config_counts[index]; entry++, configured++) {
                        rd_kafka_resp_err_t configured_result =
                            rd_kafka_NewTopic_set_config(topics[index], config_names[configured], config_values[configured]);
                        if (configured_result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                                xkafka_set_error_at(error, error_size, error_code,
                                                    rd_kafka_err2str(configured_result), configured_result);
                                outcome = -1;
                                break;
                        }
                }
                if (outcome != 0)
                        break;
        }

        if (outcome == 0) {
                rd_kafka_CreateTopics(client, topics, count, options, queue);
                outcome = xkafka_admin_await(queue, RD_KAFKA_EVENT_CREATETOPICS_RESULT, timeout_ms, error, error_size, error_code);
        }

        for (index = 0; index < count; index++)
                if (topics[index] != NULL)
                        rd_kafka_NewTopic_destroy(topics[index]);
        free(topics);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

int xkafka_admin_delete_topics(rd_kafka_t *client,
                               const char *const *names,
                               size_t count,
                               int timeout_ms,
                               char *error,
                               size_t error_size,
                               int32_t *error_code) {
        rd_kafka_DeleteTopic_t **topics = (rd_kafka_DeleteTopic_t **)calloc(count, sizeof(rd_kafka_DeleteTopic_t *));
        rd_kafka_queue_t *queue = rd_kafka_queue_new(client);
        rd_kafka_AdminOptions_t *options = rd_kafka_AdminOptions_new(client, RD_KAFKA_ADMIN_OP_DELETETOPICS);
        size_t index;
        int outcome;

        xkafka_admin_timeouts(options, timeout_ms);

        if (topics == NULL) {
                xkafka_set_error(error, error_size, error_code, "could not allocate the topics to delete");
                rd_kafka_AdminOptions_destroy(options);
                rd_kafka_queue_destroy(queue);
                return -1;
        }

        for (index = 0; index < count; index++)
                topics[index] = rd_kafka_DeleteTopic_new(names[index]);

        rd_kafka_DeleteTopics(client, topics, count, options, queue);
        outcome = xkafka_admin_await(queue, RD_KAFKA_EVENT_DELETETOPICS_RESULT, timeout_ms, error, error_size, error_code);

        for (index = 0; index < count; index++)
                if (topics[index] != NULL)
                        rd_kafka_DeleteTopic_destroy(topics[index]);
        free(topics);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

int xkafka_admin_create_partitions(rd_kafka_t *client,
                                   const char *topic,
                                   int32_t count,
                                   int timeout_ms,
                                   char *error,
                                   size_t error_size,
                                   int32_t *error_code) {
        rd_kafka_NewPartitions_t *request = rd_kafka_NewPartitions_new(topic, (size_t)count, error, error_size);
        rd_kafka_queue_t *queue;
        rd_kafka_AdminOptions_t *options;
        int outcome;

        if (request == NULL) {
                /* The constructor already populated error. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR__INVALID_ARG;
                return -1;
        }

        queue = rd_kafka_queue_new(client);
        options = rd_kafka_AdminOptions_new(client, RD_KAFKA_ADMIN_OP_CREATEPARTITIONS);
        xkafka_admin_timeouts(options, timeout_ms);
        rd_kafka_CreatePartitions(client, &request, 1, options, queue);
        outcome = xkafka_admin_await(queue, RD_KAFKA_EVENT_CREATEPARTITIONS_RESULT, timeout_ms, error, error_size, error_code);

        rd_kafka_NewPartitions_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

/* Answers for each requested partition separately: codes[i] and low_watermarks[i] hold the broker's
 * answer for the i-th partition, and a partition the result does not mention keeps
 * XKAFKA_NO_ANSWER. The call fails only where the request as a whole did. */
#define XKAFKA_NO_ANSWER INT32_MIN

int xkafka_admin_delete_records(rd_kafka_t *client,
                                const char *const *topics,
                                const int32_t *partitions,
                                const int64_t *offsets,
                                size_t count,
                                int timeout_ms,
                                int32_t *codes,
                                int64_t *low_watermarks,
                                char *error,
                                size_t error_size,
                                int32_t *error_code) {
        rd_kafka_topic_partition_list_t *before = rd_kafka_topic_partition_list_new((int)count);
        rd_kafka_DeleteRecords_t *request;
        rd_kafka_queue_t *queue;
        rd_kafka_AdminOptions_t *options;
        rd_kafka_event_t *event;
        const rd_kafka_topic_partition_list_t *answers;
        size_t index;
        int outcome = 0;

        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_list_add(before, topics[index], partitions[index])->offset = offsets[index];
                codes[index] = XKAFKA_NO_ANSWER;
        }
        request = rd_kafka_DeleteRecords_new(before);
        rd_kafka_topic_partition_list_destroy(before);

        queue = rd_kafka_queue_new(client);
        options = rd_kafka_AdminOptions_new(client, RD_KAFKA_ADMIN_OP_DELETERECORDS);
        if (rd_kafka_AdminOptions_set_request_timeout(options, timeout_ms, error, error_size) != RD_KAFKA_RESP_ERR_NO_ERROR ||
            rd_kafka_AdminOptions_set_operation_timeout(options, timeout_ms, error, error_size) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                /* The setter already populated error. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR__INVALID_ARG;
                rd_kafka_AdminOptions_destroy(options);
                rd_kafka_queue_destroy(queue);
                rd_kafka_DeleteRecords_destroy(request);
                return -1;
        }

        rd_kafka_DeleteRecords(client, &request, 1, options, queue);
        /* librdkafka ends the request with its own timed out result, so this waits a little longer than
         * the request may take. */
        event = rd_kafka_queue_poll(queue, timeout_ms + timeout_ms / 2);

        if (event == NULL) {
                xkafka_set_error_at(error, error_size, error_code, "timed out waiting for the admin result", RD_KAFKA_RESP_ERR__TIMED_OUT);
                outcome = -1;
        } else if (rd_kafka_event_error(event) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_event_error_string(event), rd_kafka_event_error(event));
                outcome = -1;
        } else {
                answers = rd_kafka_DeleteRecords_result_offsets(rd_kafka_event_DeleteRecords_result(event));
                for (index = 0; answers != NULL && index < count; index++) {
                        const rd_kafka_topic_partition_t *answer =
                            rd_kafka_topic_partition_list_find(answers, topics[index], partitions[index]);
                        if (answer != NULL) {
                                codes[index] = answer->err;
                                low_watermarks[index] = answer->offset;
                        }
                }
        }

        if (event != NULL)
                rd_kafka_event_destroy(event);
        rd_kafka_DeleteRecords_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

/* Describes the configuration of each named topic. The result event is returned as an opaque handle
 * that the accessors below read and xkafka_configs_destroy releases; NULL means the request as a whole
 * failed, with error populated. */
void *xkafka_admin_describe_topic_configs(rd_kafka_t *client,
                                          const char *const *names,
                                          size_t count,
                                          int timeout_ms,
                                          char *error,
                                          size_t error_size,
                                          int32_t *error_code) {
        rd_kafka_ConfigResource_t **resources = (rd_kafka_ConfigResource_t **)calloc(count, sizeof(rd_kafka_ConfigResource_t *));
        rd_kafka_queue_t *queue;
        rd_kafka_AdminOptions_t *options;
        rd_kafka_event_t *event;
        size_t index;

        if (resources == NULL) {
                xkafka_set_error(error, error_size, error_code, "could not allocate the topics to describe");
                return NULL;
        }
        for (index = 0; index < count; index++)
                resources[index] = rd_kafka_ConfigResource_new(RD_KAFKA_RESOURCE_TOPIC, names[index]);

        queue = rd_kafka_queue_new(client);
        options = rd_kafka_AdminOptions_new(client, RD_KAFKA_ADMIN_OP_DESCRIBECONFIGS);
        if (rd_kafka_AdminOptions_set_request_timeout(options, timeout_ms, error, error_size) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                /* The setter already populated error. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR__INVALID_ARG;
                event = NULL;
        } else {
                rd_kafka_DescribeConfigs(client, resources, count, options, queue);
                /* librdkafka ends the request with its own timed out result, so this waits a little longer than
                 * the request may take. */
                event = rd_kafka_queue_poll(queue, timeout_ms + timeout_ms / 2);
                if (event == NULL) {
                        xkafka_set_error_at(error, error_size, error_code, "timed out waiting for the admin result", RD_KAFKA_RESP_ERR__TIMED_OUT);
                } else if (rd_kafka_event_error(event) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_error_at(error, error_size, error_code, rd_kafka_event_error_string(event), rd_kafka_event_error(event));
                        rd_kafka_event_destroy(event);
                        event = NULL;
                }
        }

        rd_kafka_ConfigResource_destroy_array(resources, count);
        free(resources);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return event;
}

/* The resources of a describing or a changing result, which the accessors below read alike. */
static const rd_kafka_ConfigResource_t **xkafka_configs_resources(void *configs, size_t *count) {
        rd_kafka_event_t *event = (rd_kafka_event_t *)configs;

        if (rd_kafka_event_type(event) == RD_KAFKA_EVENT_INCREMENTALALTERCONFIGS_RESULT)
                return rd_kafka_IncrementalAlterConfigs_result_resources(rd_kafka_event_IncrementalAlterConfigs_result(event), count);
        return rd_kafka_DescribeConfigs_result_resources(rd_kafka_event_DescribeConfigs_result(event), count);
}

static const rd_kafka_ConfigResource_t *xkafka_configs_resource(void *configs, size_t resource_index) {
        size_t count = 0;
        const rd_kafka_ConfigResource_t **resources = xkafka_configs_resources(configs, &count);
        return resource_index < count ? resources[resource_index] : NULL;
}

static const rd_kafka_ConfigEntry_t *xkafka_configs_entry(void *configs, size_t resource_index, size_t entry_index) {
        size_t count = 0;
        const rd_kafka_ConfigEntry_t **entries = rd_kafka_ConfigResource_configs(xkafka_configs_resource(configs, resource_index), &count);
        return entry_index < count ? entries[entry_index] : NULL;
}

size_t xkafka_configs_resource_count(void *configs) {
        size_t count = 0;
        xkafka_configs_resources(configs, &count);
        return count;
}

const char *xkafka_configs_resource_name(void *configs, size_t resource_index) {
        return rd_kafka_ConfigResource_name(xkafka_configs_resource(configs, resource_index));
}

int32_t xkafka_configs_resource_error(void *configs, size_t resource_index) {
        return rd_kafka_ConfigResource_error(xkafka_configs_resource(configs, resource_index));
}

const char *xkafka_configs_resource_error_string(void *configs, size_t resource_index) {
        const char *detail = rd_kafka_ConfigResource_error_string(xkafka_configs_resource(configs, resource_index));
        return detail != NULL ? detail : rd_kafka_err2str(rd_kafka_ConfigResource_error(xkafka_configs_resource(configs, resource_index)));
}

size_t xkafka_configs_entry_count(void *configs, size_t resource_index) {
        size_t count = 0;
        rd_kafka_ConfigResource_configs(xkafka_configs_resource(configs, resource_index), &count);
        return count;
}

const char *xkafka_configs_entry_name(void *configs, size_t resource_index, size_t entry_index) {
        return rd_kafka_ConfigEntry_name(xkafka_configs_entry(configs, resource_index, entry_index));
}

/* NULL where the entry has no value, which is also how a sensitive value arrives. */
const char *xkafka_configs_entry_value(void *configs, size_t resource_index, size_t entry_index) {
        return rd_kafka_ConfigEntry_value(xkafka_configs_entry(configs, resource_index, entry_index));
}

int32_t xkafka_configs_entry_source(void *configs, size_t resource_index, size_t entry_index) {
        return (int32_t)rd_kafka_ConfigEntry_source(xkafka_configs_entry(configs, resource_index, entry_index));
}

int32_t xkafka_configs_entry_is_sensitive(void *configs, size_t resource_index, size_t entry_index) {
        return rd_kafka_ConfigEntry_is_sensitive(xkafka_configs_entry(configs, resource_index, entry_index));
}

int32_t xkafka_configs_entry_is_read_only(void *configs, size_t resource_index, size_t entry_index) {
        return rd_kafka_ConfigEntry_is_read_only(xkafka_configs_entry(configs, resource_index, entry_index));
}

void xkafka_configs_destroy(void *configs) {
        if (configs != NULL)
                rd_kafka_event_destroy((rd_kafka_event_t *)configs);
}

/* ---- Consumer groups ---- */

/* Options that bound the request by the timeout; NULL where it cannot be set, with error populated. */
static rd_kafka_AdminOptions_t *xkafka_admin_options(rd_kafka_t *client,
                                                     rd_kafka_admin_op_t operation,
                                                     int timeout_ms,
                                                     char *error,
                                                     size_t error_size,
                                                     int32_t *error_code) {
        rd_kafka_AdminOptions_t *options = rd_kafka_AdminOptions_new(client, operation);

        if (rd_kafka_AdminOptions_set_request_timeout(options, timeout_ms, error, error_size) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                /* The setter already populated error. */
                if (error_code != NULL)
                        *error_code = RD_KAFKA_RESP_ERR__INVALID_ARG;
                rd_kafka_AdminOptions_destroy(options);
                return NULL;
        }
        return options;
}

/* The result event of a request, or NULL where none arrived or the request as a whole failed, with error populated.
 * librdkafka ends the request with its own timed out result, so this waits a little longer than the request may take. */
static rd_kafka_event_t *xkafka_admin_result(rd_kafka_queue_t *queue,
                                             int timeout_ms,
                                             char *error,
                                             size_t error_size,
                                             int32_t *error_code) {
        rd_kafka_event_t *event = rd_kafka_queue_poll(queue, timeout_ms + timeout_ms / 2);

        if (event == NULL) {
                xkafka_set_error_at(error, error_size, error_code, "timed out waiting for the admin result", RD_KAFKA_RESP_ERR__TIMED_OUT);
                return NULL;
        }
        if (rd_kafka_event_error(event) != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_event_error_string(event), rd_kafka_event_error(event));
                rd_kafka_event_destroy(event);
                return NULL;
        }
        return event;
}

/* Reports a group's own failure, returning -1 where it has one. */
static int xkafka_group_failed(const rd_kafka_group_result_t *group, char *error, size_t error_size, int32_t *error_code) {
        const rd_kafka_error_t *failure = rd_kafka_group_result_error(group);

        if (failure == NULL)
                return 0;
        xkafka_set_error_at(error, error_size, error_code, rd_kafka_error_string(failure), rd_kafka_error_code(failure));
        return -1;
}

/* Writes each requested partition's code from the partitions a group result answers. */
static void xkafka_partition_codes(const rd_kafka_topic_partition_list_t *answers,
                                   const char *const *topics,
                                   const int32_t *partitions,
                                   size_t count,
                                   int32_t *codes) {
        size_t index;

        for (index = 0; index < count; index++) {
                const rd_kafka_topic_partition_t *answer =
                    answers == NULL ? NULL : rd_kafka_topic_partition_list_find(answers, topics[index], partitions[index]);
                codes[index] = answer == NULL ? XKAFKA_NO_ANSWER : answer->err;
        }
}

/* ---- Configuration changes and elections ---- */

/* Changes the topics' properties, entry by entry, where the entries of one topic come together. Each entry's operation is
 * an rd_kafka_AlterConfigOpType_t, and an unset entry has a NULL value. The result event is returned for the xkafka_configs_*
 * accessors to read and xkafka_configs_destroy to release; NULL where the request as a whole failed, with error populated. */
void *xkafka_admin_alter_topic_configs(rd_kafka_t *client,
                                       const char *const *topics,
                                       const char *const *names,
                                       const char *const *values,
                                       const int32_t *operations,
                                       size_t count,
                                       int timeout_ms,
                                       char *error,
                                       size_t error_size,
                                       int32_t *error_code) {
        rd_kafka_ConfigResource_t **resources = (rd_kafka_ConfigResource_t **)calloc(count, sizeof(rd_kafka_ConfigResource_t *));
        rd_kafka_AdminOptions_t *options;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event = NULL;
        size_t resource_count = 0;
        size_t index;

        if (resources == NULL) {
                xkafka_set_error(error, error_size, error_code, "could not allocate the topics to change");
                return NULL;
        }
        for (index = 0; index < count; index++) {
                rd_kafka_error_t *refused;

                if (resource_count == 0 || strcmp(topics[index], rd_kafka_ConfigResource_name(resources[resource_count - 1])) != 0)
                        resources[resource_count++] = rd_kafka_ConfigResource_new(RD_KAFKA_RESOURCE_TOPIC, topics[index]);
                refused = rd_kafka_ConfigResource_add_incremental_config(resources[resource_count - 1], names[index],
                                                                         (rd_kafka_AlterConfigOpType_t)operations[index], values[index]);
                if (refused != NULL) {
                        xkafka_set_error_at(error, error_size, error_code, rd_kafka_error_string(refused), rd_kafka_error_code(refused));
                        rd_kafka_error_destroy(refused);
                        rd_kafka_ConfigResource_destroy_array(resources, resource_count);
                        free(resources);
                        return NULL;
                }
        }

        options = xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_INCREMENTALALTERCONFIGS, timeout_ms, error, error_size, error_code);
        if (options != NULL) {
                queue = rd_kafka_queue_new(client);
                rd_kafka_IncrementalAlterConfigs(client, resources, resource_count, options, queue);
                event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
                rd_kafka_AdminOptions_destroy(options);
                rd_kafka_queue_destroy(queue);
        }
        rd_kafka_ConfigResource_destroy_array(resources, resource_count);
        free(resources);
        return event;
}

/* Elects each partition's preferred replica as its leader, writing each partition's code, or XKAFKA_NO_ANSWER where the result
 * leaves it out; -1 where the request as a whole failed, with error populated. */
int xkafka_admin_elect_preferred_leaders(rd_kafka_t *client,
                                         const char *const *topics,
                                         const int32_t *partitions,
                                         size_t count,
                                         int timeout_ms,
                                         int32_t *codes,
                                         char *error,
                                         size_t error_size,
                                         int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_ELECTLEADERS, timeout_ms, error, error_size, error_code);
        rd_kafka_topic_partition_list_t *requested;
        rd_kafka_ElectLeaders_t *request;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_topic_partition_result_t **results;
        size_t result_count = 0;
        size_t index;
        size_t result;
        int outcome = -1;

        for (index = 0; index < count; index++)
                codes[index] = XKAFKA_NO_ANSWER;
        if (options == NULL)
                return -1;
        requested = xkafka_topic_partition_list(topics, partitions, NULL, count);
        request = rd_kafka_ElectLeaders_new(RD_KAFKA_ELECTION_TYPE_PREFERRED, requested);
        rd_kafka_topic_partition_list_destroy(requested);
        queue = rd_kafka_queue_new(client);
        rd_kafka_ElectLeaders(client, request, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                results = rd_kafka_ElectLeaders_result_partitions(rd_kafka_event_ElectLeaders_result(event), &result_count);
                for (result = 0; result < result_count; result++) {
                        const rd_kafka_topic_partition_t *answered = rd_kafka_topic_partition_result_partition(results[result]);
                        const rd_kafka_error_t *failure = rd_kafka_topic_partition_result_error(results[result]);

                        for (index = 0; index < count; index++)
                                if (partitions[index] == answered->partition && strcmp(topics[index], answered->topic) == 0)
                                        codes[index] = failure == NULL ? RD_KAFKA_RESP_ERR_NO_ERROR : rd_kafka_error_code(failure);
                }
                rd_kafka_event_destroy(event);
                outcome = 0;
        }
        rd_kafka_ElectLeaders_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

/* ---- Cluster and topics ---- */

/* The cluster's id, controller and brokers, as the result event that the xkafka_cluster_* accessors read and
 * xkafka_cluster_destroy releases; NULL where the request failed, with error populated. */
void *xkafka_admin_describe_cluster(rd_kafka_t *client, int timeout_ms, char *error, size_t error_size, int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_DESCRIBECLUSTER, timeout_ms, error, error_size, error_code);
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;

        if (options == NULL)
                return NULL;
        queue = rd_kafka_queue_new(client);
        rd_kafka_DescribeCluster(client, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return event;
}

static const rd_kafka_DescribeCluster_result_t *xkafka_cluster(void *cluster) {
        return rd_kafka_event_DescribeCluster_result((rd_kafka_event_t *)cluster);
}

/* NULL where the cluster reports no id. */
const char *xkafka_cluster_id(void *cluster) {
        return rd_kafka_DescribeCluster_result_cluster_id(xkafka_cluster(cluster));
}

/* NULL where the cluster reports no controller; the xkafka_node_* accessors read it. */
const void *xkafka_cluster_controller(void *cluster) {
        return rd_kafka_DescribeCluster_result_controller(xkafka_cluster(cluster));
}

size_t xkafka_cluster_broker_count(void *cluster) {
        size_t count = 0;
        rd_kafka_DescribeCluster_result_nodes(xkafka_cluster(cluster), &count);
        return count;
}

/* The xkafka_node_* accessors read it. */
const void *xkafka_cluster_broker_at(void *cluster, size_t index) {
        size_t count = 0;
        const rd_kafka_Node_t **nodes = rd_kafka_DescribeCluster_result_nodes(xkafka_cluster(cluster), &count);
        return index < count ? nodes[index] : NULL;
}

void xkafka_cluster_destroy(void *cluster) {
        if (cluster != NULL)
                rd_kafka_event_destroy((rd_kafka_event_t *)cluster);
}

int32_t xkafka_node_id(const void *node) {
        return (int32_t)rd_kafka_Node_id((const rd_kafka_Node_t *)node);
}

const char *xkafka_node_host(const void *node) {
        return rd_kafka_Node_host((const rd_kafka_Node_t *)node);
}

int32_t xkafka_node_port(const void *node) {
        return (int32_t)rd_kafka_Node_port((const rd_kafka_Node_t *)node);
}

/* NULL where the broker names no rack. */
const char *xkafka_node_rack(const void *node) {
        return rd_kafka_Node_rack((const rd_kafka_Node_t *)node);
}

/* Describes each named topic, as the result event that the xkafka_topic_* accessors read and xkafka_topics_destroy
 * releases; NULL where the request as a whole failed, with error populated. */
void *xkafka_admin_describe_topics(rd_kafka_t *client,
                                   const char *const *names,
                                   size_t count,
                                   int timeout_ms,
                                   char *error,
                                   size_t error_size,
                                   int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_DESCRIBETOPICS, timeout_ms, error, error_size, error_code);
        rd_kafka_TopicCollection_t *topics;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;

        if (options == NULL)
                return NULL;
        topics = rd_kafka_TopicCollection_of_topic_names((const char **)names, count);
        queue = rd_kafka_queue_new(client);
        rd_kafka_DescribeTopics(client, topics, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        rd_kafka_TopicCollection_destroy(topics);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return event;
}

/* Asks each partition's leader for its latest offset: codes[i] and offsets[i] hold the answer for the i-th partition, and a partition the
 * result does not mention keeps XKAFKA_NO_ANSWER. The call fails only where the request as a whole did. */
int xkafka_admin_list_offsets(rd_kafka_t *client,
                              const char *const *topics,
                              const int32_t *partitions,
                              size_t count,
                              int timeout_ms,
                              int32_t *codes,
                              int64_t *offsets,
                              char *error,
                              size_t error_size,
                              int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_LISTOFFSETS, timeout_ms, error, error_size, error_code);
        rd_kafka_topic_partition_list_t *latest;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_ListOffsetsResultInfo_t **answers;
        size_t answered = 0, index, at;
        int outcome = -1;

        if (options == NULL)
                return -1;
        latest = rd_kafka_topic_partition_list_new((int)count);
        for (index = 0; index < count; index++) {
                rd_kafka_topic_partition_list_add(latest, topics[index], partitions[index])->offset = RD_KAFKA_OFFSET_SPEC_LATEST;
                codes[index] = XKAFKA_NO_ANSWER;
        }
        queue = rd_kafka_queue_new(client);
        /* librdkafka copies the partitions it is asked about, so they can go once the request is made. */
        rd_kafka_ListOffsets(client, latest, options, queue);
        rd_kafka_topic_partition_list_destroy(latest);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                answers = rd_kafka_ListOffsets_result_infos(rd_kafka_event_ListOffsets_result(event), &answered);
                for (at = 0; at < answered; at++) {
                        const rd_kafka_topic_partition_t *answer = rd_kafka_ListOffsetsResultInfo_topic_partition(answers[at]);
                        for (index = 0; index < count; index++) {
                                if (partitions[index] == answer->partition && strcmp(topics[index], answer->topic) == 0) {
                                        codes[index] = answer->err;
                                        offsets[index] = answer->offset;
                                }
                        }
                }
                rd_kafka_event_destroy(event);
                outcome = 0;
        }
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

static const rd_kafka_TopicDescription_t *xkafka_topic(void *topics, size_t topic) {
        size_t count = 0;
        const rd_kafka_TopicDescription_t **described =
            rd_kafka_DescribeTopics_result_topics(rd_kafka_event_DescribeTopics_result((rd_kafka_event_t *)topics), &count);
        return topic < count ? described[topic] : NULL;
}

static const rd_kafka_TopicPartitionInfo_t *xkafka_topic_partition(void *topics, size_t topic, size_t partition) {
        size_t count = 0;
        const rd_kafka_TopicPartitionInfo_t **partitions = rd_kafka_TopicDescription_partitions(xkafka_topic(topics, topic), &count);
        return partition < count ? partitions[partition] : NULL;
}

size_t xkafka_topics_count(void *topics) {
        size_t count = 0;
        rd_kafka_DescribeTopics_result_topics(rd_kafka_event_DescribeTopics_result((rd_kafka_event_t *)topics), &count);
        return count;
}

const char *xkafka_topic_name(void *topics, size_t topic) {
        return rd_kafka_TopicDescription_name(xkafka_topic(topics, topic));
}

/* 0 where the topic was described. */
int32_t xkafka_topic_error(void *topics, size_t topic) {
        const rd_kafka_error_t *failure = rd_kafka_TopicDescription_error(xkafka_topic(topics, topic));
        return failure == NULL ? 0 : rd_kafka_error_code(failure);
}

const char *xkafka_topic_error_string(void *topics, size_t topic) {
        const rd_kafka_error_t *failure = rd_kafka_TopicDescription_error(xkafka_topic(topics, topic));
        return failure == NULL ? "" : rd_kafka_error_string(failure);
}

/* The halves of the topic id, which librdkafka prints in another base64 alphabet than Kafka does; 0 where there is none. */
int64_t xkafka_topic_id_most(void *topics, size_t topic) {
        const rd_kafka_Uuid_t *id = rd_kafka_TopicDescription_topic_id(xkafka_topic(topics, topic));
        return id == NULL ? 0 : rd_kafka_Uuid_most_significant_bits(id);
}

int64_t xkafka_topic_id_least(void *topics, size_t topic) {
        const rd_kafka_Uuid_t *id = rd_kafka_TopicDescription_topic_id(xkafka_topic(topics, topic));
        return id == NULL ? 0 : rd_kafka_Uuid_least_significant_bits(id);
}

int xkafka_topic_internal(void *topics, size_t topic) {
        return rd_kafka_TopicDescription_is_internal(xkafka_topic(topics, topic));
}

size_t xkafka_topic_partition_count(void *topics, size_t topic) {
        size_t count = 0;
        rd_kafka_TopicDescription_partitions(xkafka_topic(topics, topic), &count);
        return count;
}

int32_t xkafka_topic_partition_at(void *topics, size_t topic, size_t partition) {
        return (int32_t)rd_kafka_TopicPartitionInfo_partition(xkafka_topic_partition(topics, topic, partition));
}

/* -1 where the partition has no leader. */
int32_t xkafka_topic_partition_leader(void *topics, size_t topic, size_t partition) {
        const rd_kafka_Node_t *leader = rd_kafka_TopicPartitionInfo_leader(xkafka_topic_partition(topics, topic, partition));
        return leader == NULL ? -1 : (int32_t)rd_kafka_Node_id(leader);
}

size_t xkafka_topic_replica_count(void *topics, size_t topic, size_t partition) {
        size_t count = 0;
        rd_kafka_TopicPartitionInfo_replicas(xkafka_topic_partition(topics, topic, partition), &count);
        return count;
}

int32_t xkafka_topic_replica_at(void *topics, size_t topic, size_t partition, size_t replica) {
        size_t count = 0;
        const rd_kafka_Node_t **replicas = rd_kafka_TopicPartitionInfo_replicas(xkafka_topic_partition(topics, topic, partition), &count);
        return replica < count ? (int32_t)rd_kafka_Node_id(replicas[replica]) : -1;
}

size_t xkafka_topic_in_sync_count(void *topics, size_t topic, size_t partition) {
        size_t count = 0;
        rd_kafka_TopicPartitionInfo_isr(xkafka_topic_partition(topics, topic, partition), &count);
        return count;
}

int32_t xkafka_topic_in_sync_at(void *topics, size_t topic, size_t partition, size_t replica) {
        size_t count = 0;
        const rd_kafka_Node_t **in_sync = rd_kafka_TopicPartitionInfo_isr(xkafka_topic_partition(topics, topic, partition), &count);
        return replica < count ? (int32_t)rd_kafka_Node_id(in_sync[replica]) : -1;
}

void xkafka_topics_destroy(void *topics) {
        if (topics != NULL)
                rd_kafka_event_destroy((rd_kafka_event_t *)topics);
}

/* Every group the cluster knows, as the result event that the xkafka_groups_* accessors read and
 * xkafka_groups_destroy releases; NULL where the request failed or a broker could not answer, with error populated. */
void *xkafka_admin_list_groups(rd_kafka_t *client, int timeout_ms, char *error, size_t error_size, int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPS, timeout_ms, error, error_size, error_code);
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_error_t **failures;
        size_t failure_count = 0;

        if (options == NULL)
                return NULL;
        queue = rd_kafka_queue_new(client);
        rd_kafka_ListConsumerGroups(client, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                failures = rd_kafka_ListConsumerGroups_result_errors(rd_kafka_event_ListConsumerGroups_result(event), &failure_count);
                if (failure_count > 0) {
                        xkafka_set_error_at(error, error_size, error_code, rd_kafka_error_string(failures[0]),
                                            rd_kafka_error_code(failures[0]));
                        rd_kafka_event_destroy(event);
                        event = NULL;
                }
        }
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return event;
}

static const rd_kafka_ConsumerGroupListing_t *xkafka_groups_listing(void *groups, size_t index) {
        size_t count = 0;
        const rd_kafka_ConsumerGroupListing_t **listings =
            rd_kafka_ListConsumerGroups_result_valid(rd_kafka_event_ListConsumerGroups_result((rd_kafka_event_t *)groups), &count);
        return index < count ? listings[index] : NULL;
}

size_t xkafka_groups_count(void *groups) {
        size_t count = 0;
        rd_kafka_ListConsumerGroups_result_valid(rd_kafka_event_ListConsumerGroups_result((rd_kafka_event_t *)groups), &count);
        return count;
}

const char *xkafka_groups_id_at(void *groups, size_t index) {
        return rd_kafka_ConsumerGroupListing_group_id(xkafka_groups_listing(groups, index));
}

int32_t xkafka_groups_state_at(void *groups, size_t index) {
        return (int32_t)rd_kafka_ConsumerGroupListing_state(xkafka_groups_listing(groups, index));
}

void xkafka_groups_destroy(void *groups) {
        if (groups != NULL)
                rd_kafka_event_destroy((rd_kafka_event_t *)groups);
}

/* Describes each named group, as the result event that the xkafka_description_* and xkafka_member_* accessors read
 * and xkafka_descriptions_destroy releases; NULL where the request as a whole failed, with error populated. */
void *xkafka_admin_describe_groups(rd_kafka_t *client,
                                   const char *const *groups,
                                   size_t count,
                                   int timeout_ms,
                                   char *error,
                                   size_t error_size,
                                   int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_DESCRIBECONSUMERGROUPS, timeout_ms, error, error_size, error_code);
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;

        if (options == NULL)
                return NULL;
        queue = rd_kafka_queue_new(client);
        rd_kafka_DescribeConsumerGroups(client, (const char **)groups, count, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return event;
}

static const rd_kafka_ConsumerGroupDescription_t *xkafka_description(void *descriptions, size_t group) {
        size_t count = 0;
        const rd_kafka_ConsumerGroupDescription_t **groups = rd_kafka_DescribeConsumerGroups_result_groups(
            rd_kafka_event_DescribeConsumerGroups_result((rd_kafka_event_t *)descriptions), &count);
        return group < count ? groups[group] : NULL;
}

static const rd_kafka_MemberDescription_t *xkafka_member(void *descriptions, size_t group, size_t member) {
        return rd_kafka_ConsumerGroupDescription_member(xkafka_description(descriptions, group), member);
}

static const rd_kafka_topic_partition_list_t *xkafka_member_partitions(void *descriptions, size_t group, size_t member) {
        return rd_kafka_MemberAssignment_partitions(rd_kafka_MemberDescription_assignment(xkafka_member(descriptions, group, member)));
}

size_t xkafka_descriptions_count(void *descriptions) {
        size_t count = 0;
        rd_kafka_DescribeConsumerGroups_result_groups(rd_kafka_event_DescribeConsumerGroups_result((rd_kafka_event_t *)descriptions),
                                                      &count);
        return count;
}

const char *xkafka_description_group(void *descriptions, size_t group) {
        return rd_kafka_ConsumerGroupDescription_group_id(xkafka_description(descriptions, group));
}

/* 0 where the group was described. */
int32_t xkafka_description_error(void *descriptions, size_t group) {
        const rd_kafka_error_t *failure = rd_kafka_ConsumerGroupDescription_error(xkafka_description(descriptions, group));
        return failure == NULL ? 0 : rd_kafka_error_code(failure);
}

const char *xkafka_description_error_string(void *descriptions, size_t group) {
        const rd_kafka_error_t *failure = rd_kafka_ConsumerGroupDescription_error(xkafka_description(descriptions, group));
        return failure == NULL ? "" : rd_kafka_error_string(failure);
}

int xkafka_description_simple(void *descriptions, size_t group) {
        return rd_kafka_ConsumerGroupDescription_is_simple_consumer_group(xkafka_description(descriptions, group));
}

int32_t xkafka_description_state(void *descriptions, size_t group) {
        return (int32_t)rd_kafka_ConsumerGroupDescription_state(xkafka_description(descriptions, group));
}

const char *xkafka_description_assignor(void *descriptions, size_t group) {
        return rd_kafka_ConsumerGroupDescription_partition_assignor(xkafka_description(descriptions, group));
}

/* -1 where the group has no coordinator. */
int32_t xkafka_description_coordinator_id(void *descriptions, size_t group) {
        const rd_kafka_Node_t *node = rd_kafka_ConsumerGroupDescription_coordinator(xkafka_description(descriptions, group));
        return node == NULL ? -1 : rd_kafka_Node_id(node);
}

const char *xkafka_description_coordinator_host(void *descriptions, size_t group) {
        return rd_kafka_Node_host(rd_kafka_ConsumerGroupDescription_coordinator(xkafka_description(descriptions, group)));
}

int32_t xkafka_description_coordinator_port(void *descriptions, size_t group) {
        return (int32_t)rd_kafka_Node_port(rd_kafka_ConsumerGroupDescription_coordinator(xkafka_description(descriptions, group)));
}

/* NULL where the coordinator names no rack. */
const char *xkafka_description_coordinator_rack(void *descriptions, size_t group) {
        return rd_kafka_Node_rack(rd_kafka_ConsumerGroupDescription_coordinator(xkafka_description(descriptions, group)));
}

size_t xkafka_description_member_count(void *descriptions, size_t group) {
        return rd_kafka_ConsumerGroupDescription_member_count(xkafka_description(descriptions, group));
}

const char *xkafka_member_id(void *descriptions, size_t group, size_t member) {
        return rd_kafka_MemberDescription_consumer_id(xkafka_member(descriptions, group, member));
}

/* NULL where the member is not static. */
const char *xkafka_member_instance_id(void *descriptions, size_t group, size_t member) {
        return rd_kafka_MemberDescription_group_instance_id(xkafka_member(descriptions, group, member));
}

const char *xkafka_member_client_id(void *descriptions, size_t group, size_t member) {
        return rd_kafka_MemberDescription_client_id(xkafka_member(descriptions, group, member));
}

const char *xkafka_member_host(void *descriptions, size_t group, size_t member) {
        return rd_kafka_MemberDescription_host(xkafka_member(descriptions, group, member));
}

size_t xkafka_member_partition_count(void *descriptions, size_t group, size_t member) {
        const rd_kafka_topic_partition_list_t *partitions = xkafka_member_partitions(descriptions, group, member);
        return partitions == NULL ? 0 : (size_t)partitions->cnt;
}

const char *xkafka_member_topic_at(void *descriptions, size_t group, size_t member, size_t index) {
        return xkafka_member_partitions(descriptions, group, member)->elems[index].topic;
}

int32_t xkafka_member_partition_at(void *descriptions, size_t group, size_t member, size_t index) {
        return xkafka_member_partitions(descriptions, group, member)->elems[index].partition;
}

void xkafka_descriptions_destroy(void *descriptions) {
        if (descriptions != NULL)
                rd_kafka_event_destroy((rd_kafka_event_t *)descriptions);
}

/* What the group committed, for the named partitions or, where count is 0, for every partition it committed to. It is a
 * list that the xkafka_assignment_* and xkafka_committed_* accessors read and xkafka_committed_destroy releases; NULL
 * where the request, the group or any partition failed, with error populated. */
void *xkafka_admin_list_group_offsets(rd_kafka_t *client,
                                      const char *group,
                                      const char *const *topics,
                                      const int32_t *partitions,
                                      size_t count,
                                      int timeout_ms,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_LISTCONSUMERGROUPOFFSETS, timeout_ms, error, error_size, error_code);
        rd_kafka_topic_partition_list_t *requested = count > 0 ? xkafka_topic_partition_list(topics, partitions, NULL, count) : NULL;
        rd_kafka_ListConsumerGroupOffsets_t *request;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_group_result_t **groups;
        const rd_kafka_topic_partition_list_t *answers;
        rd_kafka_topic_partition_list_t *committed = NULL;
        size_t group_count = 0;
        int index;

        if (options == NULL) {
                if (requested != NULL)
                        rd_kafka_topic_partition_list_destroy(requested);
                return NULL;
        }
        request = rd_kafka_ListConsumerGroupOffsets_new(group, requested);
        if (requested != NULL)
                rd_kafka_topic_partition_list_destroy(requested);
        queue = rd_kafka_queue_new(client);
        rd_kafka_ListConsumerGroupOffsets(client, &request, 1, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                groups = rd_kafka_ListConsumerGroupOffsets_result_groups(rd_kafka_event_ListConsumerGroupOffsets_result(event), &group_count);
                if (group_count < 1)
                        xkafka_set_error(error, error_size, error_code, "no answer for the group");
                else if (xkafka_group_failed(groups[0], error, error_size, error_code) == 0) {
                        answers = rd_kafka_group_result_partitions(groups[0]);
                        committed = rd_kafka_topic_partition_list_copy(answers);
                        for (index = 0; index < committed->cnt; index++) {
                                if (committed->elems[index].err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                                        xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(committed->elems[index].err),
                                                            committed->elems[index].err);
                                        rd_kafka_topic_partition_list_destroy(committed);
                                        committed = NULL;
                                        break;
                                }
                        }
                }
                rd_kafka_event_destroy(event);
        }
        rd_kafka_ListConsumerGroupOffsets_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return committed;
}

/* Sets the group's committed offsets, writing each partition's code; -1 where the request or the group failed, with
 * error populated. */
int xkafka_admin_alter_group_offsets(rd_kafka_t *client,
                                     const char *group,
                                     const char *const *topics,
                                     const int32_t *partitions,
                                     const int64_t *offset_values,
                                     const int32_t *leader_epochs,
                                     const char *metadata,
                                     const int32_t *metadata_sizes,
                                     size_t count,
                                     int timeout_ms,
                                     int32_t *codes,
                                     char *error,
                                     size_t error_size,
                                     int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_ALTERCONSUMERGROUPOFFSETS, timeout_ms, error, error_size, error_code);
        rd_kafka_topic_partition_list_t *offsets;
        rd_kafka_AlterConsumerGroupOffsets_t *request;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_group_result_t **groups;
        size_t group_count = 0;
        int outcome = -1;

        xkafka_partition_codes(NULL, topics, partitions, count, codes);
        if (options == NULL)
                return -1;
        offsets = xkafka_commit_list(client, topics, partitions, offset_values, leader_epochs, metadata, metadata_sizes, count);
        request = rd_kafka_AlterConsumerGroupOffsets_new(group, offsets);
        rd_kafka_topic_partition_list_destroy(offsets);
        queue = rd_kafka_queue_new(client);
        rd_kafka_AlterConsumerGroupOffsets(client, &request, 1, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                groups =
                    rd_kafka_AlterConsumerGroupOffsets_result_groups(rd_kafka_event_AlterConsumerGroupOffsets_result(event), &group_count);
                if (group_count < 1)
                        xkafka_set_error(error, error_size, error_code, "no answer for the group");
                else if (xkafka_group_failed(groups[0], error, error_size, error_code) == 0) {
                        xkafka_partition_codes(rd_kafka_group_result_partitions(groups[0]), topics, partitions, count, codes);
                        outcome = 0;
                }
                rd_kafka_event_destroy(event);
        }
        rd_kafka_AlterConsumerGroupOffsets_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

/* Deletes the group's committed offsets for these partitions, writing each partition's code; -1 where the request or the
 * group failed, with error populated. */
int xkafka_admin_delete_group_offsets(rd_kafka_t *client,
                                      const char *group,
                                      const char *const *topics,
                                      const int32_t *partitions,
                                      size_t count,
                                      int timeout_ms,
                                      int32_t *codes,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_DELETECONSUMERGROUPOFFSETS, timeout_ms, error, error_size, error_code);
        rd_kafka_topic_partition_list_t *requested;
        rd_kafka_DeleteConsumerGroupOffsets_t *request;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_group_result_t **groups;
        size_t group_count = 0;
        int outcome = -1;

        xkafka_partition_codes(NULL, topics, partitions, count, codes);
        if (options == NULL)
                return -1;
        requested = xkafka_topic_partition_list(topics, partitions, NULL, count);
        request = rd_kafka_DeleteConsumerGroupOffsets_new(group, requested);
        rd_kafka_topic_partition_list_destroy(requested);
        queue = rd_kafka_queue_new(client);
        rd_kafka_DeleteConsumerGroupOffsets(client, &request, 1, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                groups = rd_kafka_DeleteConsumerGroupOffsets_result_groups(rd_kafka_event_DeleteConsumerGroupOffsets_result(event),
                                                                           &group_count);
                if (group_count < 1)
                        xkafka_set_error(error, error_size, error_code, "no answer for the group");
                else if (xkafka_group_failed(groups[0], error, error_size, error_code) == 0) {
                        xkafka_partition_codes(rd_kafka_group_result_partitions(groups[0]), topics, partitions, count, codes);
                        outcome = 0;
                }
                rd_kafka_event_destroy(event);
        }
        rd_kafka_DeleteConsumerGroupOffsets_destroy(request);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

/* Deletes each named group, writing each one's code; -1 where the request as a whole failed, with error populated. */
int xkafka_admin_delete_groups(rd_kafka_t *client,
                               const char *const *groups,
                               size_t count,
                               int timeout_ms,
                               int32_t *codes,
                               char *error,
                               size_t error_size,
                               int32_t *error_code) {
        rd_kafka_AdminOptions_t *options =
            xkafka_admin_options(client, RD_KAFKA_ADMIN_OP_DELETEGROUPS, timeout_ms, error, error_size, error_code);
        rd_kafka_DeleteGroup_t **requests;
        rd_kafka_queue_t *queue;
        rd_kafka_event_t *event;
        const rd_kafka_group_result_t **answers;
        size_t answer_count = 0, index, answer;
        int outcome = -1;

        for (index = 0; index < count; index++)
                codes[index] = XKAFKA_NO_ANSWER;
        if (options == NULL)
                return -1;
        requests = (rd_kafka_DeleteGroup_t **)calloc(count, sizeof(rd_kafka_DeleteGroup_t *));
        if (requests == NULL) {
                xkafka_set_error(error, error_size, error_code, "could not allocate the groups to delete");
                rd_kafka_AdminOptions_destroy(options);
                return -1;
        }
        for (index = 0; index < count; index++)
                requests[index] = rd_kafka_DeleteGroup_new(groups[index]);
        queue = rd_kafka_queue_new(client);
        rd_kafka_DeleteGroups(client, requests, count, options, queue);
        event = xkafka_admin_result(queue, timeout_ms, error, error_size, error_code);
        if (event != NULL) {
                answers = rd_kafka_DeleteGroups_result_groups(rd_kafka_event_DeleteGroups_result(event), &answer_count);
                for (index = 0; index < count; index++)
                        for (answer = 0; answer < answer_count; answer++)
                                if (strcmp(rd_kafka_group_result_name(answers[answer]), groups[index]) == 0) {
                                        const rd_kafka_error_t *failure = rd_kafka_group_result_error(answers[answer]);
                                        codes[index] = failure == NULL ? RD_KAFKA_RESP_ERR_NO_ERROR : rd_kafka_error_code(failure);
                                        break;
                                }
                outcome = 0;
                rd_kafka_event_destroy(event);
        }
        rd_kafka_DeleteGroup_destroy_array(requests, count);
        free(requests);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_queue_destroy(queue);
        return outcome;
}

const char *xkafka_error_string(int32_t code) {
        return rd_kafka_err2str((rd_kafka_resp_err_t)code);
}

/* Names the partitions to read directly, joining no consumer group. */
int xkafka_consumer_assign(rd_kafka_t *consumer,
                           const char *const *topics,
                           const int32_t *partitions,
                           size_t count,
                           const char *const *start_topics,
                           const int32_t *start_partitions,
                           const int64_t *start_offsets,
                           const int32_t *start_leader_epochs,
                           size_t start_count,
                           char *error,
                           size_t error_size,
                           int32_t *error_code) {
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_resp_err_t result;
        size_t index;

        list = rd_kafka_topic_partition_list_new((int)count);
        for (index = 0; index < count; index++)
                rd_kafka_topic_partition_list_add(list, topics[index], partitions[index]);
        xkafka_set_starts(list, start_topics, start_partitions, start_offsets, start_leader_epochs, start_count);

        result = rd_kafka_assign(consumer, list);
        rd_kafka_topic_partition_list_destroy(list);

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return -1;
        }
        return 0;
}

static int xkafka_consumer_pause_resume(rd_kafka_t *consumer,
                                        const char *const *topics,
                                        const int32_t *partitions,
                                        size_t count,
                                        int pause,
                                        char *error,
                                        size_t error_size,
                                        int32_t *error_code) {
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_resp_err_t result;
        size_t index;

        list = rd_kafka_topic_partition_list_new((int)count);
        for (index = 0; index < count; index++)
                rd_kafka_topic_partition_list_add(list, topics[index], partitions[index]);

        result = pause ? rd_kafka_pause_partitions(consumer, list)
                       : rd_kafka_resume_partitions(consumer, list);
        rd_kafka_topic_partition_list_destroy(list);

        if (result != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code, rd_kafka_err2str(result), result);
                return -1;
        }
        return 0;
}

int xkafka_consumer_pause(rd_kafka_t *consumer,
                          const char *const *topics,
                          const int32_t *partitions,
                          size_t count,
                          char *error,
                          size_t error_size,
                          int32_t *error_code) {
        return xkafka_consumer_pause_resume(consumer, topics, partitions, count, 1, error, error_size, error_code);
}

int xkafka_consumer_resume(rd_kafka_t *consumer,
                           const char *const *topics,
                           const int32_t *partitions,
                           size_t count,
                           char *error,
                           size_t error_size,
                           int32_t *error_code) {
        return xkafka_consumer_pause_resume(consumer, topics, partitions, count, 0, error, error_size, error_code);
}

int xkafka_consumer_seek(rd_kafka_t *consumer,
                         const char *topic,
                         int32_t partition,
                         int64_t offset,
                     int timeout_ms,
                         char *error,
                         size_t error_size,
                         int32_t *error_code) {
        const char *topics[] = {topic};
        const int32_t partitions[] = {partition};
        const int64_t offsets[] = {offset};
        rd_kafka_topic_partition_list_t *native_offsets =
            xkafka_topic_partition_list(topics, partitions, offsets, 1);
        rd_kafka_error_t *result =
            rd_kafka_seek_partitions(consumer, native_offsets, timeout_ms);

        if (result != NULL) {
                xkafka_set_error_at(error, error_size, error_code,
                                    rd_kafka_error_string(result), rd_kafka_error_code(result));
                rd_kafka_error_destroy(result);
                rd_kafka_topic_partition_list_destroy(native_offsets);
                return -1;
        }
        if (native_offsets->elems[0].err != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_error_at(error, error_size, error_code,
                                    rd_kafka_err2str(native_offsets->elems[0].err), native_offsets->elems[0].err);
                rd_kafka_topic_partition_list_destroy(native_offsets);
                return -1;
        }
        rd_kafka_topic_partition_list_destroy(native_offsets);
        return 0;
}

/* The transaction calls report through rd_kafka_error_t, which carries both the
 * code and its text, and which the caller owns. */
static int xkafka_take_error(rd_kafka_error_t *result,
                             char *error,
                             size_t error_size,
                             int32_t *error_code,
                             int32_t *is_fatal,
                             int32_t *is_retriable,
                             int32_t *txn_requires_abort) {
        if (result == NULL)
                return 0;
        xkafka_set_error_at(error, error_size, error_code,
                            rd_kafka_error_string(result),
                            rd_kafka_error_code(result));
        *is_fatal = rd_kafka_error_is_fatal(result);
        *is_retriable = rd_kafka_error_is_retriable(result);
        *txn_requires_abort = rd_kafka_error_txn_requires_abort(result);
        rd_kafka_error_destroy(result);
        return -1;
}

int xkafka_producer_init_transactions(rd_kafka_t *producer,
                                      int timeout_ms,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code,
                                      int32_t *is_fatal,
                                      int32_t *is_retriable,
                                      int32_t *txn_requires_abort) {
        return xkafka_take_error(rd_kafka_init_transactions(producer, timeout_ms),
                                 error, error_size, error_code, is_fatal,
                                 is_retriable, txn_requires_abort);
}

int xkafka_producer_begin_transaction(rd_kafka_t *producer,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code,
                                      int32_t *is_fatal,
                                      int32_t *is_retriable,
                                      int32_t *txn_requires_abort) {
        return xkafka_take_error(rd_kafka_begin_transaction(producer), error,
                                 error_size, error_code, is_fatal, is_retriable,
                                 txn_requires_abort);
}

int xkafka_producer_commit_transaction(rd_kafka_t *producer,
                                       int timeout_ms,
                                       char *error,
                                       size_t error_size,
                                       int32_t *error_code,
                                       int32_t *is_fatal,
                                       int32_t *is_retriable,
                                       int32_t *txn_requires_abort) {
        return xkafka_take_error(rd_kafka_commit_transaction(producer, timeout_ms),
                                 error, error_size, error_code, is_fatal,
                                 is_retriable, txn_requires_abort);
}

int xkafka_producer_abort_transaction(rd_kafka_t *producer,
                                      int timeout_ms,
                                      char *error,
                                      size_t error_size,
                                      int32_t *error_code,
                                      int32_t *is_fatal,
                                      int32_t *is_retriable,
                                      int32_t *txn_requires_abort) {
        return xkafka_take_error(rd_kafka_abort_transaction(producer, timeout_ms),
                                 error, error_size, error_code, is_fatal,
                                 is_retriable, txn_requires_abort);
}

/* The metadata outlives the consumer it came from, so a transaction records
 * offsets against the group without holding the consumer open. */
void *xkafka_consumer_group_metadata(rd_kafka_t *consumer) {
        return rd_kafka_consumer_group_metadata(consumer);
}

/* A group identity from its parts, for a member whose group membership no
 * consumer of this client holds. */
void *xkafka_group_metadata_new(const char *group_id,
                                int32_t generation_id,
                                const char *member_id) {
        return rd_kafka_consumer_group_metadata_new_with_genid(
            group_id, generation_id, member_id, NULL);
}

void xkafka_consumer_group_metadata_destroy(void *metadata) {
        if (metadata == NULL)
                return;
        rd_kafka_consumer_group_metadata_destroy(
            (rd_kafka_consumer_group_metadata_t *)metadata);
}

int xkafka_producer_send_offsets(rd_kafka_t *producer,
                                 void *metadata,
                                 const char *const *topics,
                                 const int32_t *partitions,
                                 const int64_t *offset_values,
                                 const int32_t *leader_epochs,
                                 const char *offset_metadata,
                                 const int32_t *offset_metadata_sizes,
                                 size_t count,
                                 int timeout_ms,
                                 char *error,
                                 size_t error_size,
                                 int32_t *error_code,
                                 int32_t *is_fatal,
                                 int32_t *is_retriable,
                                 int32_t *txn_requires_abort) {
        rd_kafka_topic_partition_list_t *native_offsets;
        int status;

        if (metadata == NULL) {
                xkafka_set_error(error, error_size, error_code,
                                 "the consumer reported no group metadata");
                return -1;
        }
        native_offsets =
            xkafka_commit_list(producer, topics, partitions, offset_values, leader_epochs, offset_metadata, offset_metadata_sizes, count);
        status = xkafka_take_error(
            rd_kafka_send_offsets_to_transaction(
                producer, native_offsets,
                (const rd_kafka_consumer_group_metadata_t *)metadata, timeout_ms),
            error, error_size, error_code, is_fatal, is_retriable,
            txn_requires_abort);
        rd_kafka_topic_partition_list_destroy(native_offsets);
        return status;
}

/* The commit is posted to a queue of its own rather than waited on inside
 * librdkafka, so the caller's timeout is what bounds it. A commit that runs out
 * of time may still be applied afterwards; the broker was already asked. */
int xkafka_consumer_commit(rd_kafka_t *consumer,
                           const char *const *topics,
                           const int32_t *partitions,
                           const int64_t *offset_values,
                           const int32_t *leader_epochs,
                           const char *metadata,
                           const int32_t *metadata_sizes,
                           size_t count,
                           int timeout_ms,
                           char *error,
                           size_t error_size,
                           int32_t *error_code) {
        rd_kafka_topic_partition_list_t *native_offsets =
            xkafka_commit_list(consumer, topics, partitions, offset_values, leader_epochs, metadata, metadata_sizes, count);
        rd_kafka_queue_t *queue = rd_kafka_queue_new(consumer);
        rd_kafka_resp_err_t enqueued;
        rd_kafka_event_t *event;
        int outcome = 0;

        enqueued =
            rd_kafka_commit_queue(consumer, native_offsets, queue, NULL, NULL);
        rd_kafka_topic_partition_list_destroy(native_offsets);

        if (enqueued != RD_KAFKA_RESP_ERR_NO_ERROR) {
                xkafka_set_failure(consumer, error, error_size, error_code,
                                   rd_kafka_err2str(enqueued), enqueued);
                rd_kafka_queue_destroy(queue);
                return -1;
        }

        event = rd_kafka_queue_poll(queue, timeout_ms);
        if (event == NULL) {
                /* Reported as the broker would report a request that ran out of
                 * time, so the portable classification is the same either way. */
                xkafka_set_error_at(error, error_size, error_code,
                                    "the commit did not complete within its timeout",
                                    RD_KAFKA_RESP_ERR_REQUEST_TIMED_OUT);
                outcome = -1;
        } else {
                rd_kafka_resp_err_t failure = rd_kafka_event_error(event);
                if (failure != RD_KAFKA_RESP_ERR_NO_ERROR) {
                        xkafka_set_failure(consumer, error, error_size, error_code,
                                           rd_kafka_err2str(failure), failure);
                        outcome = -1;
                }
                rd_kafka_event_destroy(event);
        }

        rd_kafka_queue_destroy(queue);
        return outcome;
}

#endif
