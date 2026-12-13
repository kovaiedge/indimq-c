/*
 * IndiMQ C client: an MQTT 3.1.1 / 5 client for Linux, macOS and
 * microcontrollers (through the platform layer).
 *
 *   indimq_options o;
 *   indimq_options_init(&o);
 *   o.url = "mqtt://localhost:1883";
 *   o.client_id = "sensor-1";
 *   o.on_message = on_message;
 *
 *   indimq_client *c;
 *   indimq_client_create(&c, &o);
 *   indimq_connect(c);                       // first connection, blocking
 *   indimq_subscribe(c, "cmd/#", 1, NULL, NULL, NULL);
 *   indimq_publish(c, "plant/temp", "21.5", 4, 1, false, NULL, NULL);
 *   indimq_start(c);                         // background thread
 *   ...
 *   indimq_client_destroy(c);
 *
 * Without threads, call indimq_poll() in your main loop instead of
 * indimq_start().
 *
 * Memory: buffers are allocated once in indimq_client_create (sizes in
 * indimq_options); subscribe copies the filter string; requests copy the reply.
 */
#ifndef INDIMQ_H
#define INDIMQ_H

#include "indimq/codec.h"
#include "indimq/platform.h"

#ifdef __cplusplus
extern "C" {
#endif

#define INDIMQ_VERSION "0.1.0"

typedef struct indimq_client indimq_client;

/* A received message. Valid only during the callback: copy what you keep. */
typedef struct {
    indimq_bytes topic, payload;
    uint8_t qos;
    bool retain, dup;
    const indimq_props *props; /* MQTT 5, NULL on 3.1.1 */
} indimq_message;

typedef void (*indimq_message_cb)(indimq_client *c, const indimq_message *m, void *user);

enum { INDIMQ_EV_CONNECTED = 1, INDIMQ_EV_DISCONNECTED, INDIMQ_EV_RECONNECTING, INDIMQ_EV_CLOSED };

typedef struct {
    int type;              /* INDIMQ_EV_* */
    bool session_present;  /* CONNECTED */
    int error;             /* DISCONNECTED: why (INDIMQ_ERR_*) */
    uint8_t reason;        /* DISCONNECTED by the server: its reason code */
    uint32_t attempt;      /* RECONNECTING */
    uint32_t delay_ms;     /* RECONNECTING */
} indimq_event;

typedef void (*indimq_event_cb)(indimq_client *c, const indimq_event *e, void *user);

/* An operation (publish, subscribe, unsubscribe) finished; result is INDIMQ_OK or an error. */
typedef void (*indimq_complete_cb)(indimq_client *c, uint32_t token, int result, void *user);

typedef struct {
    const char *topic;
    const void *payload;
    size_t len;
    uint8_t qos;
    bool retain;
    const indimq_props *props; /* MQTT 5 will properties (delay, ...) */
} indimq_will;

/* Fill in the will for the next connection; return false for none. Called
 * before each CONNECT (for wills whose content changes, like Sparkplug NDEATH). */
typedef bool (*indimq_will_cb)(indimq_client *c, indimq_will *will, void *user);

typedef struct {
    const char *url;              /* mqtt://, mqtts://, unix://, or host:port */
    const char *client_id;        /* "" = server assigns one (MQTT 5) */
    const char *username;
    const void *password;
    size_t password_len;
    uint8_t version;              /* INDIMQ_V5 (default) or INDIMQ_V311 */
    uint16_t keep_alive;          /* seconds, default 30 */
    bool clean_start;             /* default true */
    uint32_t session_expiry;      /* MQTT 5, seconds */
    const indimq_will *will;
    indimq_will_cb will_cb;       /* instead of `will` */
    indimq_tls tls;
    const indimq_props *connect_props; /* extra MQTT 5 CONNECT properties */

    bool reconnect;               /* default true */
    uint32_t reconnect_min_ms;    /* default 500 */
    uint32_t reconnect_max_ms;    /* default 30000 */
    uint32_t connect_timeout_ms;  /* default 10000 */

    size_t max_packet_size;       /* largest packet received, default 65536 */
    size_t outbox_size;           /* bytes for queued + unacknowledged publishes, default 262144 */
    bool queue_when_offline;      /* default true; false: publish fails while offline */
    uint16_t max_inflight;        /* unacknowledged QoS 1/2 publishes at once, default 32 */
    uint16_t receive_maximum;     /* QoS 1/2 messages the server may send unacked, default 16 */
    size_t max_subscriptions;     /* default 32 */

    indimq_message_cb on_message; /* messages for subscriptions without their own callback */
    indimq_event_cb on_event;
    indimq_complete_cb on_complete;
    void *user;

    const indimq_net *net;        /* NULL = indimq_net_default() */
} indimq_options;

void indimq_options_init(indimq_options *o);

int indimq_client_create(indimq_client **out, const indimq_options *o);
/* Disconnects (if still connected), stops the background thread and frees. */
void indimq_client_destroy(indimq_client *c);

/* Connect and wait for CONNACK. Fails if this first attempt fails; after that
 * the client reconnects on its own (if `reconnect`). */
int indimq_connect(indimq_client *c);
/* Run the client on a background thread (connects in the background if needed). */
int indimq_start(indimq_client *c);
/* Without a background thread: do network work for up to timeout_ms
 * (read, keep-alive, send queued messages, reconnect). INDIMQ_ERR_CLOSED once closed. */
int indimq_poll(indimq_client *c, uint32_t timeout_ms);
/* Send DISCONNECT (the server drops the will) and close. */
int indimq_disconnect(indimq_client *c);

bool indimq_is_connected(indimq_client *c);
/* Client id (the server-assigned one if we connected without an id). */
const char *indimq_client_id(indimq_client *c);
/* Reason code of the last CONNACK refusal or rejected operation. */
uint8_t indimq_last_reason(indimq_client *c);

/* Publish. While offline the message waits in the outbox (see queue_when_offline).
 * *token (may be NULL) identifies the operation for indimq_wait / on_complete:
 * QoS 0 completes when written, QoS 1 on PUBACK, QoS 2 on PUBCOMP. */
int indimq_publish(indimq_client *c, const char *topic, const void *payload, size_t len, uint8_t qos, bool retain,
                   const indimq_props *props, uint32_t *token);

/* Subscription options: QoS (0-2) | INDIMQ_NO_LOCAL | INDIMQ_RETAIN_AS_PUBLISHED | retain handling << 4. */
#define INDIMQ_NO_LOCAL 0x04
#define INDIMQ_RETAIN_AS_PUBLISHED 0x08

/* Subscribe; `cb` (NULL = options.on_message) gets the matching messages. */
int indimq_subscribe(indimq_client *c, const char *filter, uint8_t options, indimq_message_cb cb, void *user, uint32_t *token);
int indimq_unsubscribe(indimq_client *c, const char *filter, uint32_t *token);

/* Wait for an operation; returns its result (INDIMQ_OK, INDIMQ_ERR_REJECTED, ...)
 * or INDIMQ_ERR_TIMEOUT. Works with indimq_start() and in poll mode. */
int indimq_wait(indimq_client *c, uint32_t token, uint32_t timeout_ms);

/* A reply received by indimq_request; free with indimq_reply_free. */
typedef struct {
    char *topic;
    uint8_t *payload;
    size_t len;
} indimq_reply;

/* MQTT 5 request/response: publish with a response topic and correlation data,
 * wait for the answer. The reply topic is subscribed on first use. */
int indimq_request(indimq_client *c, const char *topic, const void *payload, size_t len, uint32_t timeout_ms, indimq_reply *reply);
void indimq_reply_free(indimq_reply *r);
/* Answer a request received with a response topic. */
int indimq_respond(indimq_client *c, const indimq_message *request, const void *payload, size_t len, uint8_t qos);

/* Backpressure: while paused the client stops reading from the network, so
 * the server holds or drops messages by its own limits. Keep-alive pings and
 * outgoing messages continue, and a late PINGRESP is not treated as a lost
 * connection. Lock-free: safe from any thread, including message callbacks. */
void indimq_set_paused(indimq_client *c, bool paused);

/* Bytes free in the outbox. */
size_t indimq_outbox_free(indimq_client *c);

#ifdef __cplusplus
}
#endif
#endif
