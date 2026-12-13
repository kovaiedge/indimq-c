/*
 * IndiMQ C client: MQTT 3.1.1 / 5.0 packet codec.
 *
 * No allocation and no I/O: encoders write into caller buffers, the decoder
 * returns views (pointer + length) into the input buffer. Usable on its own,
 * for example on a microcontroller with your own network code.
 */
#ifndef INDIMQ_CODEC_H
#define INDIMQ_CODEC_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---------------------------------------------------------------- errors */

enum {
    INDIMQ_OK = 0,
    INDIMQ_ERR_INVALID = -1,         /* bad argument */
    INDIMQ_ERR_NOMEM = -2,           /* buffer or queue too small */
    INDIMQ_ERR_PROTOCOL = -3,        /* malformed packet */
    INDIMQ_ERR_IO = -4,              /* network error */
    INDIMQ_ERR_TIMEOUT = -5,         /* no answer in time */
    INDIMQ_ERR_REFUSED = -6,         /* CONNACK refused; see indimq_last_reason() */
    INDIMQ_ERR_REJECTED = -7,        /* PUBACK/SUBACK reason code >= 0x80 */
    INDIMQ_ERR_NOT_CONNECTED = -8,   /* offline and queueing is off */
    INDIMQ_ERR_CLOSED = -9,          /* client closed */
    INDIMQ_ERR_UNSUPPORTED = -10,    /* needs MQTT 5, TLS support, ... */
    INDIMQ_ERR_TLS = -11,            /* TLS setup or handshake failed */
    INDIMQ_ERR_INVALID_TOPIC = -12,  /* not a valid topic name or filter */
    INDIMQ_INCOMPLETE = 1            /* decoder: need more bytes */
};

/* Short English text for an error code. */
const char *indimq_strerror(int err);

#define INDIMQ_V311 4
#define INDIMQ_V5 5

enum {
    INDIMQ_CONNECT = 1, INDIMQ_CONNACK, INDIMQ_PUBLISH, INDIMQ_PUBACK, INDIMQ_PUBREC, INDIMQ_PUBREL,
    INDIMQ_PUBCOMP, INDIMQ_SUBSCRIBE, INDIMQ_SUBACK, INDIMQ_UNSUBSCRIBE, INDIMQ_UNSUBACK,
    INDIMQ_PINGREQ, INDIMQ_PINGRESP, INDIMQ_DISCONNECT, INDIMQ_AUTH
};

/* A byte string or UTF-8 string (not NUL-terminated). */
typedef struct {
    const uint8_t *data;
    size_t len;
} indimq_bytes;

/* Make an indimq_bytes from a C string (NULL gives {NULL, 0}). */
indimq_bytes indimq_str(const char *s);

typedef struct {
    indimq_bytes key, value;
} indimq_user_prop;

/* ---------------------------------------------------------------- MQTT 5 properties */

/* Property identifiers; `present` in indimq_props has bit (1 << id). */
enum {
    INDIMQ_P_PAYLOAD_FORMAT = 0x01, INDIMQ_P_MESSAGE_EXPIRY = 0x02, INDIMQ_P_CONTENT_TYPE = 0x03,
    INDIMQ_P_RESPONSE_TOPIC = 0x08, INDIMQ_P_CORRELATION_DATA = 0x09, INDIMQ_P_SUBSCRIPTION_ID = 0x0B,
    INDIMQ_P_SESSION_EXPIRY = 0x11, INDIMQ_P_ASSIGNED_CLIENT_ID = 0x12, INDIMQ_P_SERVER_KEEP_ALIVE = 0x13,
    INDIMQ_P_AUTH_METHOD = 0x15, INDIMQ_P_AUTH_DATA = 0x16, INDIMQ_P_REQUEST_PROBLEM_INFO = 0x17,
    INDIMQ_P_WILL_DELAY = 0x18, INDIMQ_P_REQUEST_RESPONSE_INFO = 0x19, INDIMQ_P_RESPONSE_INFO = 0x1A,
    INDIMQ_P_SERVER_REFERENCE = 0x1C, INDIMQ_P_REASON_STRING = 0x1F, INDIMQ_P_RECEIVE_MAXIMUM = 0x21,
    INDIMQ_P_TOPIC_ALIAS_MAXIMUM = 0x22, INDIMQ_P_TOPIC_ALIAS = 0x23, INDIMQ_P_MAXIMUM_QOS = 0x24,
    INDIMQ_P_RETAIN_AVAILABLE = 0x25, INDIMQ_P_USER_PROPERTY = 0x26, INDIMQ_P_MAXIMUM_PACKET_SIZE = 0x27,
    INDIMQ_P_WILDCARD_SUB_AVAILABLE = 0x28, INDIMQ_P_SUB_ID_AVAILABLE = 0x29, INDIMQ_P_SHARED_SUB_AVAILABLE = 0x2A
};

typedef struct {
    uint64_t present; /* bit (1 << id) for each property set (except user properties) */
    uint8_t payload_format, request_problem_info, request_response_info, maximum_qos, retain_available;
    uint8_t wildcard_sub_available, sub_id_available, shared_sub_available;
    uint16_t server_keep_alive, receive_maximum, topic_alias_maximum, topic_alias;
    uint32_t message_expiry, subscription_id, session_expiry, will_delay, maximum_packet_size;
    indimq_bytes content_type, response_topic, correlation_data, assigned_client_id, auth_method, auth_data,
        response_info, server_reference, reason_string;
    /* Encoding: user properties to write. */
    const indimq_user_prop *user_props;
    size_t user_prop_count;
    /* Decoding: the raw property block, for indimq_props_user_next(). */
    indimq_bytes raw;
} indimq_props;

#define INDIMQ_PROP_HAS(p, id) (((p)->present >> (id)) & 1u)
#define INDIMQ_PROP_SET(p, id) ((p)->present |= (UINT64_C(1) << (id)))

/* Iterate decoded user properties: start with *iter = 0; returns false at the end. */
bool indimq_props_user_next(const indimq_props *p, size_t *iter, indimq_bytes *key, indimq_bytes *value);
/* First decoded user property named `key` (C string). */
bool indimq_props_user_get(const indimq_props *p, const char *key, indimq_bytes *value);

/* ---------------------------------------------------------------- packets */

typedef struct {
    uint8_t type;           /* INDIMQ_PUBLISH, ... */
    uint8_t qos;            /* PUBLISH */
    bool retain, dup;       /* PUBLISH */
    bool session_present;   /* CONNACK */
    uint8_t reason;         /* CONNACK code, ack / DISCONNECT reason */
    uint16_t pkid;
    indimq_bytes topic, payload;
    const uint8_t *codes;   /* SUBACK / UNSUBACK reason codes */
    size_t code_count;
    bool has_props;
    indimq_props props;
} indimq_packet;

/* Decode one packet from the front of buf. Returns INDIMQ_OK (and sets
 * *consumed), INDIMQ_INCOMPLETE, or an error. Views in `out` point into buf. */
int indimq_decode(const uint8_t *buf, size_t len, uint8_t version, size_t max_size, indimq_packet *out, size_t *consumed);

typedef struct {
    uint8_t version;        /* INDIMQ_V311 or INDIMQ_V5 */
    indimq_bytes client_id;
    uint16_t keep_alive;
    bool clean_start;
    bool has_username, has_password;
    indimq_bytes username, password;
    bool has_will;
    indimq_bytes will_topic, will_payload;
    uint8_t will_qos;
    bool will_retain;
    const indimq_props *will_props; /* MQTT 5, may be NULL */
    const indimq_props *props;      /* MQTT 5, may be NULL */
} indimq_connect_packet;

/* Encoders return the packet length, or INDIMQ_ERR_NOMEM if `cap` is too small. */
int indimq_encode_connect(uint8_t *buf, size_t cap, const indimq_connect_packet *c);
/* *pkid_offset (may be NULL) receives the offset of the packet id, to patch it later. */
int indimq_encode_publish(uint8_t *buf, size_t cap, uint8_t version, indimq_bytes topic, const void *payload, size_t payload_len,
                          uint8_t qos, bool retain, bool dup, uint16_t pkid, const indimq_props *props, size_t *pkid_offset);
int indimq_encode_ack(uint8_t *buf, size_t cap, uint8_t version, uint8_t type, uint16_t pkid, uint8_t reason);

typedef struct {
    indimq_bytes filter;
    uint8_t options; /* QoS | no_local << 2 | retain_as_published << 3 | retain_handling << 4 */
} indimq_sub_filter;

int indimq_encode_subscribe(uint8_t *buf, size_t cap, uint8_t version, uint16_t pkid, const indimq_sub_filter *f, size_t n,
                            const indimq_props *props);
int indimq_encode_unsubscribe(uint8_t *buf, size_t cap, uint8_t version, uint16_t pkid, const indimq_bytes *filters, size_t n);
int indimq_encode_pingreq(uint8_t *buf, size_t cap);
int indimq_encode_disconnect(uint8_t *buf, size_t cap, uint8_t version, uint8_t reason);

/* ---------------------------------------------------------------- topics */

bool indimq_topic_valid(indimq_bytes topic);
bool indimq_filter_valid(indimq_bytes filter);
/* Does `topic` match `filter` (+ and # wildcards; $share/<group>/ is stripped)? */
bool indimq_topic_matches(indimq_bytes filter, indimq_bytes topic);

#ifdef __cplusplus
}
#endif
#endif
