/*
 * IndiMQ C client: MQTT-SN v1.2 over UDP, for sensors that talk to a gateway
 * such as IndiMQ's. Small and synchronous: each call sends, waits for the
 * answer (resending on timeout) and dispatches anything else that arrives.
 * Call indimq_sn_poll() regularly for incoming messages and keep-alive.
 * Not thread-safe: use one indimq_sn from one thread.
 *
 * Topic names are registered on first use; predefined topic ids and
 * two-character short topics need no registration. QoS -1 needs no
 * connection at all (indimq_sn_publish_qos_neg1).
 */
#ifndef INDIMQ_MQTTSN_H
#define INDIMQ_MQTTSN_H

#include "indimq/indimq.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct indimq_sn indimq_sn;

typedef void (*indimq_sn_message_cb)(indimq_sn *sn, const char *topic, const uint8_t *payload, size_t len, int qos, bool retain,
                                     void *user);

typedef struct {
    const char *host;
    uint16_t port;               /* default 1884 */
    const char *client_id;
    uint16_t keep_alive;         /* seconds, default 60 */
    bool clean;                  /* default true */
    uint32_t retry_ms;           /* resend after, default 2000 */
    uint8_t retries;             /* default 3 */
    const char *const *predefined_topics; /* topic names agreed with the gateway... */
    const uint16_t *predefined_ids;       /* ...and their ids */
    size_t predefined_count;
    const char *will_topic;
    const void *will_msg;
    size_t will_len;
    uint8_t will_qos;
    bool will_retain;
    bool reconnect;              /* reconnect + resubscribe when the gateway stops answering, default true */
    indimq_sn_message_cb on_message;
    void *user;
    const indimq_udp *udp;       /* NULL = indimq_udp_default() */
} indimq_sn_options;

enum { INDIMQ_SN_ACTIVE = 1, INDIMQ_SN_ASLEEP, INDIMQ_SN_LOST, INDIMQ_SN_CLOSED };

void indimq_sn_options_init(indimq_sn_options *o);
int indimq_sn_create(indimq_sn **out, const indimq_sn_options *o);
int indimq_sn_connect(indimq_sn *sn);
/* qos 0, 1 or 2 (waits for PUBACK / PUBCOMP). */
int indimq_sn_publish(indimq_sn *sn, const char *topic, const void *payload, size_t len, int qos, bool retain);
int indimq_sn_subscribe(indimq_sn *sn, const char *filter, int qos);
int indimq_sn_unsubscribe(indimq_sn *sn, const char *filter);
/* Receive for up to timeout_ms; sends keep-alive pings; reconnects if lost. */
int indimq_sn_poll(indimq_sn *sn, uint32_t timeout_ms);
/* Sleep: the gateway buffers messages. wake() collects them (and stays asleep);
 * connect() makes the client active again. */
int indimq_sn_sleep(indimq_sn *sn, uint16_t seconds);
int indimq_sn_wake(indimq_sn *sn);
int indimq_sn_disconnect(indimq_sn *sn);
int indimq_sn_state(indimq_sn *sn);
void indimq_sn_destroy(indimq_sn *sn);

/* One QoS -1 datagram, no connection: `topic_id` is predefined, or for a
 * two-character short topic pass `short_topic` (and topic_id is ignored). */
int indimq_sn_publish_qos_neg1(const indimq_udp *udp, const char *host, uint16_t port, uint16_t topic_id, const char *short_topic,
                               const void *payload, size_t len, bool retain);

#ifdef __cplusplus
}
#endif
#endif
