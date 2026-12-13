/* MQTT 3.1.1 / 5.0 packet codec. */
#include "indimq/codec.h"

#include <string.h>

const char *indimq_strerror(int err) {
    switch (err) {
    case INDIMQ_OK: return "ok";
    case INDIMQ_ERR_INVALID: return "invalid argument";
    case INDIMQ_ERR_NOMEM: return "buffer or queue too small";
    case INDIMQ_ERR_PROTOCOL: return "protocol error";
    case INDIMQ_ERR_IO: return "network error";
    case INDIMQ_ERR_TIMEOUT: return "timed out";
    case INDIMQ_ERR_REFUSED: return "connection refused by server";
    case INDIMQ_ERR_REJECTED: return "refused by server";
    case INDIMQ_ERR_NOT_CONNECTED: return "not connected";
    case INDIMQ_ERR_CLOSED: return "client is closed";
    case INDIMQ_ERR_UNSUPPORTED: return "not supported";
    case INDIMQ_ERR_TLS: return "TLS error";
    case INDIMQ_ERR_INVALID_TOPIC: return "invalid topic";
    case INDIMQ_INCOMPLETE: return "incomplete packet";
    default: return "unknown error";
    }
}

indimq_bytes indimq_str(const char *s) {
    indimq_bytes b = {(const uint8_t *)s, s ? strlen(s) : 0};
    return b;
}

/* ---------------------------------------------------------------- writer */

typedef struct {
    uint8_t *buf;
    size_t cap, len;
    bool overflow;
} wr;

static void put(wr *w, const void *p, size_t n) {
    if (w->overflow || n > w->cap - w->len) {
        w->overflow = true;
        return;
    }
    if (n) memcpy(w->buf + w->len, p, n);
    w->len += n;
}
static void put8(wr *w, uint8_t v) { put(w, &v, 1); }
static void put16(wr *w, uint16_t v) {
    uint8_t b[2] = {(uint8_t)(v >> 8), (uint8_t)v};
    put(w, b, 2);
}
static void put32(wr *w, uint32_t v) {
    uint8_t b[4] = {(uint8_t)(v >> 24), (uint8_t)(v >> 16), (uint8_t)(v >> 8), (uint8_t)v};
    put(w, b, 4);
}
static size_t varint_len(uint32_t v) { return v < 128 ? 1 : v < 16384 ? 2 : v < 2097152 ? 3 : 4; }
static void putvar(wr *w, uint32_t v) {
    do {
        uint8_t b = v % 128;
        v /= 128;
        if (v) b |= 0x80;
        put8(w, b);
    } while (v);
}
static void putbin(wr *w, indimq_bytes b) {
    if (b.len > 65535) {
        w->overflow = true;
        return;
    }
    put16(w, (uint16_t)b.len);
    put(w, b.data, b.len);
}

/* Length of the property block contents (without its own length prefix). */
static size_t props_len(const indimq_props *p) {
    if (!p) return 0;
    size_t n = 0;
#define B(id) if (INDIMQ_PROP_HAS(p, id)) n += 2
#define U16(id) if (INDIMQ_PROP_HAS(p, id)) n += 3
#define U32(id) if (INDIMQ_PROP_HAS(p, id)) n += 5
#define STR(id, f) if (INDIMQ_PROP_HAS(p, id)) n += 3 + p->f.len
    B(INDIMQ_P_PAYLOAD_FORMAT); U32(INDIMQ_P_MESSAGE_EXPIRY); STR(INDIMQ_P_CONTENT_TYPE, content_type);
    STR(INDIMQ_P_RESPONSE_TOPIC, response_topic); STR(INDIMQ_P_CORRELATION_DATA, correlation_data);
    if (INDIMQ_PROP_HAS(p, INDIMQ_P_SUBSCRIPTION_ID)) n += 1 + varint_len(p->subscription_id);
    U32(INDIMQ_P_SESSION_EXPIRY); STR(INDIMQ_P_ASSIGNED_CLIENT_ID, assigned_client_id); U16(INDIMQ_P_SERVER_KEEP_ALIVE);
    STR(INDIMQ_P_AUTH_METHOD, auth_method); STR(INDIMQ_P_AUTH_DATA, auth_data); B(INDIMQ_P_REQUEST_PROBLEM_INFO);
    U32(INDIMQ_P_WILL_DELAY); B(INDIMQ_P_REQUEST_RESPONSE_INFO); STR(INDIMQ_P_RESPONSE_INFO, response_info);
    STR(INDIMQ_P_SERVER_REFERENCE, server_reference); STR(INDIMQ_P_REASON_STRING, reason_string);
    U16(INDIMQ_P_RECEIVE_MAXIMUM); U16(INDIMQ_P_TOPIC_ALIAS_MAXIMUM); U16(INDIMQ_P_TOPIC_ALIAS); B(INDIMQ_P_MAXIMUM_QOS);
    B(INDIMQ_P_RETAIN_AVAILABLE); U32(INDIMQ_P_MAXIMUM_PACKET_SIZE); B(INDIMQ_P_WILDCARD_SUB_AVAILABLE);
    B(INDIMQ_P_SUB_ID_AVAILABLE); B(INDIMQ_P_SHARED_SUB_AVAILABLE);
#undef B
#undef U16
#undef U32
#undef STR
    for (size_t i = 0; i < p->user_prop_count; i++) n += 5 + p->user_props[i].key.len + p->user_props[i].value.len;
    return n;
}

static void put_props(wr *w, const indimq_props *p) {
    size_t n = props_len(p);
    if (n > 268435455u) {
        w->overflow = true;
        return;
    }
    putvar(w, (uint32_t)n);
    if (!p) return;
#define B(id, f) if (INDIMQ_PROP_HAS(p, id)) { put8(w, id); put8(w, p->f); }
#define U16(id, f) if (INDIMQ_PROP_HAS(p, id)) { put8(w, id); put16(w, p->f); }
#define U32(id, f) if (INDIMQ_PROP_HAS(p, id)) { put8(w, id); put32(w, p->f); }
#define STR(id, f) if (INDIMQ_PROP_HAS(p, id)) { put8(w, id); putbin(w, p->f); }
    B(INDIMQ_P_PAYLOAD_FORMAT, payload_format); U32(INDIMQ_P_MESSAGE_EXPIRY, message_expiry);
    STR(INDIMQ_P_CONTENT_TYPE, content_type); STR(INDIMQ_P_RESPONSE_TOPIC, response_topic);
    STR(INDIMQ_P_CORRELATION_DATA, correlation_data);
    if (INDIMQ_PROP_HAS(p, INDIMQ_P_SUBSCRIPTION_ID)) { put8(w, INDIMQ_P_SUBSCRIPTION_ID); putvar(w, p->subscription_id); }
    U32(INDIMQ_P_SESSION_EXPIRY, session_expiry); STR(INDIMQ_P_ASSIGNED_CLIENT_ID, assigned_client_id);
    U16(INDIMQ_P_SERVER_KEEP_ALIVE, server_keep_alive); STR(INDIMQ_P_AUTH_METHOD, auth_method);
    STR(INDIMQ_P_AUTH_DATA, auth_data); B(INDIMQ_P_REQUEST_PROBLEM_INFO, request_problem_info);
    U32(INDIMQ_P_WILL_DELAY, will_delay); B(INDIMQ_P_REQUEST_RESPONSE_INFO, request_response_info);
    STR(INDIMQ_P_RESPONSE_INFO, response_info); STR(INDIMQ_P_SERVER_REFERENCE, server_reference);
    STR(INDIMQ_P_REASON_STRING, reason_string); U16(INDIMQ_P_RECEIVE_MAXIMUM, receive_maximum);
    U16(INDIMQ_P_TOPIC_ALIAS_MAXIMUM, topic_alias_maximum); U16(INDIMQ_P_TOPIC_ALIAS, topic_alias);
    B(INDIMQ_P_MAXIMUM_QOS, maximum_qos); B(INDIMQ_P_RETAIN_AVAILABLE, retain_available);
    U32(INDIMQ_P_MAXIMUM_PACKET_SIZE, maximum_packet_size); B(INDIMQ_P_WILDCARD_SUB_AVAILABLE, wildcard_sub_available);
    B(INDIMQ_P_SUB_ID_AVAILABLE, sub_id_available); B(INDIMQ_P_SHARED_SUB_AVAILABLE, shared_sub_available);
#undef B
#undef U16
#undef U32
#undef STR
    for (size_t i = 0; i < p->user_prop_count; i++) {
        put8(w, INDIMQ_P_USER_PROPERTY);
        putbin(w, p->user_props[i].key);
        putbin(w, p->user_props[i].value);
    }
}

static size_t props_block_len(const indimq_props *p) {
    size_t n = props_len(p);
    return varint_len((uint32_t)n) + n;
}

/* Fixed header + body of `body_len` bytes; body is written by the caller afterwards. */
static void header(wr *w, uint8_t first, size_t body_len) {
    if (body_len > 268435455u) {
        w->overflow = true;
        return;
    }
    put8(w, first);
    putvar(w, (uint32_t)body_len);
}

static int finish(wr *w) { return w->overflow ? INDIMQ_ERR_NOMEM : (int)w->len; }

int indimq_encode_connect(uint8_t *buf, size_t cap, const indimq_connect_packet *c) {
    if (!c || (c->version != INDIMQ_V311 && c->version != INDIMQ_V5) || c->will_qos > 2) return INDIMQ_ERR_INVALID;
    bool v5 = c->version == INDIMQ_V5;
    size_t body = 6 + 1 + 1 + 2 + (v5 ? props_block_len(c->props) : 0) + 2 + c->client_id.len;
    if (c->has_will) body += (v5 ? props_block_len(c->will_props) : 0) + 2 + c->will_topic.len + 2 + c->will_payload.len;
    if (c->has_username) body += 2 + c->username.len;
    if (c->has_password) body += 2 + c->password.len;
    uint8_t flags = c->clean_start ? 0x02 : 0;
    if (c->has_will) flags |= (uint8_t)(0x04 | (c->will_qos << 3) | (c->will_retain ? 0x20 : 0));
    if (c->has_username) flags |= 0x80;
    if (c->has_password) flags |= 0x40;
    wr w = {buf, cap, 0, false};
    header(&w, INDIMQ_CONNECT << 4, body);
    putbin(&w, indimq_str("MQTT"));
    put8(&w, c->version);
    put8(&w, flags);
    put16(&w, c->keep_alive);
    if (v5) put_props(&w, c->props);
    putbin(&w, c->client_id);
    if (c->has_will) {
        if (v5) put_props(&w, c->will_props);
        putbin(&w, c->will_topic);
        putbin(&w, c->will_payload);
    }
    if (c->has_username) putbin(&w, c->username);
    if (c->has_password) putbin(&w, c->password);
    return finish(&w);
}

int indimq_encode_publish(uint8_t *buf, size_t cap, uint8_t version, indimq_bytes topic, const void *payload, size_t payload_len,
                          uint8_t qos, bool retain, bool dup, uint16_t pkid, const indimq_props *props, size_t *pkid_offset) {
    if (qos > 2 || (qos && !pkid && !pkid_offset)) return INDIMQ_ERR_INVALID;
    bool v5 = version == INDIMQ_V5;
    size_t body = 2 + topic.len + (qos ? 2 : 0) + (v5 ? props_block_len(props) : 0) + payload_len;
    wr w = {buf, cap, 0, false};
    header(&w, (uint8_t)((INDIMQ_PUBLISH << 4) | (dup ? 0x08 : 0) | (qos << 1) | (retain ? 1 : 0)), body);
    putbin(&w, topic);
    if (qos) {
        if (pkid_offset) *pkid_offset = w.len;
        put16(&w, pkid);
    }
    if (v5) put_props(&w, props);
    put(&w, payload, payload_len);
    return finish(&w);
}

int indimq_encode_ack(uint8_t *buf, size_t cap, uint8_t version, uint8_t type, uint16_t pkid, uint8_t reason) {
    if (type < INDIMQ_PUBACK || type > INDIMQ_PUBCOMP) return INDIMQ_ERR_INVALID;
    bool with_reason = version == INDIMQ_V5 && reason;
    wr w = {buf, cap, 0, false};
    header(&w, (uint8_t)((type << 4) | (type == INDIMQ_PUBREL ? 0x02 : 0)), with_reason ? 3 : 2);
    put16(&w, pkid);
    if (with_reason) put8(&w, reason);
    return finish(&w);
}

int indimq_encode_subscribe(uint8_t *buf, size_t cap, uint8_t version, uint16_t pkid, const indimq_sub_filter *f, size_t n,
                            const indimq_props *props) {
    if (!n || !pkid) return INDIMQ_ERR_INVALID;
    bool v5 = version == INDIMQ_V5;
    size_t body = 2 + (v5 ? props_block_len(props) : 0);
    for (size_t i = 0; i < n; i++) body += 3 + f[i].filter.len;
    wr w = {buf, cap, 0, false};
    header(&w, (INDIMQ_SUBSCRIBE << 4) | 0x02, body);
    put16(&w, pkid);
    if (v5) put_props(&w, props);
    for (size_t i = 0; i < n; i++) {
        putbin(&w, f[i].filter);
        put8(&w, v5 ? f[i].options : (uint8_t)(f[i].options & 0x03));
    }
    return finish(&w);
}

int indimq_encode_unsubscribe(uint8_t *buf, size_t cap, uint8_t version, uint16_t pkid, const indimq_bytes *filters, size_t n) {
    if (!n || !pkid) return INDIMQ_ERR_INVALID;
    bool v5 = version == INDIMQ_V5;
    size_t body = 2 + (v5 ? 1 : 0);
    for (size_t i = 0; i < n; i++) body += 2 + filters[i].len;
    wr w = {buf, cap, 0, false};
    header(&w, (INDIMQ_UNSUBSCRIBE << 4) | 0x02, body);
    put16(&w, pkid);
    if (v5) put8(&w, 0);
    for (size_t i = 0; i < n; i++) putbin(&w, filters[i]);
    return finish(&w);
}

int indimq_encode_pingreq(uint8_t *buf, size_t cap) {
    if (cap < 2) return INDIMQ_ERR_NOMEM;
    buf[0] = INDIMQ_PINGREQ << 4;
    buf[1] = 0;
    return 2;
}

int indimq_encode_disconnect(uint8_t *buf, size_t cap, uint8_t version, uint8_t reason) {
    wr w = {buf, cap, 0, false};
    bool with_reason = version == INDIMQ_V5 && reason;
    header(&w, INDIMQ_DISCONNECT << 4, with_reason ? 1 : 0);
    if (with_reason) put8(&w, reason);
    return finish(&w);
}

/* ---------------------------------------------------------------- reader */

typedef struct {
    const uint8_t *p, *end;
    bool bad;
} rd;

static size_t left(rd *r) { return r->bad ? 0 : (size_t)(r->end - r->p); }
static uint8_t get8(rd *r) {
    if (left(r) < 1) { r->bad = true; return 0; }
    return *r->p++;
}
static uint16_t get16(rd *r) {
    if (left(r) < 2) { r->bad = true; return 0; }
    uint16_t v = (uint16_t)((r->p[0] << 8) | r->p[1]);
    r->p += 2;
    return v;
}
static uint32_t get32(rd *r) {
    if (left(r) < 4) { r->bad = true; return 0; }
    uint32_t v = ((uint32_t)r->p[0] << 24) | ((uint32_t)r->p[1] << 16) | ((uint32_t)r->p[2] << 8) | r->p[3];
    r->p += 4;
    return v;
}
static uint32_t getvar(rd *r) {
    uint32_t v = 0, mult = 1;
    for (int i = 0; i < 4; i++) {
        uint8_t b = get8(r);
        if (r->bad) return 0;
        v += (uint32_t)(b & 0x7F) * mult;
        if (!(b & 0x80)) return v;
        mult *= 128;
    }
    r->bad = true;
    return 0;
}
static indimq_bytes getbin(rd *r) {
    indimq_bytes b = {NULL, 0};
    uint16_t n = get16(r);
    if (left(r) < n) { r->bad = true; return b; }
    b.data = r->p;
    b.len = n;
    r->p += n;
    return b;
}

static int get_props(rd *r, indimq_props *p) {
    memset(p, 0, sizeof *p);
    uint32_t n = getvar(r);
    if (r->bad || left(r) < n) return INDIMQ_ERR_PROTOCOL;
    rd s = {r->p, r->p + n, false};
    p->raw.data = r->p;
    p->raw.len = n;
    r->p += n;
    while (left(&s) && !s.bad) {
        uint32_t id = getvar(&s);
        switch (id) {
        case INDIMQ_P_PAYLOAD_FORMAT: p->payload_format = get8(&s); break;
        case INDIMQ_P_MESSAGE_EXPIRY: p->message_expiry = get32(&s); break;
        case INDIMQ_P_CONTENT_TYPE: p->content_type = getbin(&s); break;
        case INDIMQ_P_RESPONSE_TOPIC: p->response_topic = getbin(&s); break;
        case INDIMQ_P_CORRELATION_DATA: p->correlation_data = getbin(&s); break;
        case INDIMQ_P_SUBSCRIPTION_ID: p->subscription_id = getvar(&s); break;
        case INDIMQ_P_SESSION_EXPIRY: p->session_expiry = get32(&s); break;
        case INDIMQ_P_ASSIGNED_CLIENT_ID: p->assigned_client_id = getbin(&s); break;
        case INDIMQ_P_SERVER_KEEP_ALIVE: p->server_keep_alive = get16(&s); break;
        case INDIMQ_P_AUTH_METHOD: p->auth_method = getbin(&s); break;
        case INDIMQ_P_AUTH_DATA: p->auth_data = getbin(&s); break;
        case INDIMQ_P_REQUEST_PROBLEM_INFO: p->request_problem_info = get8(&s); break;
        case INDIMQ_P_WILL_DELAY: p->will_delay = get32(&s); break;
        case INDIMQ_P_REQUEST_RESPONSE_INFO: p->request_response_info = get8(&s); break;
        case INDIMQ_P_RESPONSE_INFO: p->response_info = getbin(&s); break;
        case INDIMQ_P_SERVER_REFERENCE: p->server_reference = getbin(&s); break;
        case INDIMQ_P_REASON_STRING: p->reason_string = getbin(&s); break;
        case INDIMQ_P_RECEIVE_MAXIMUM: p->receive_maximum = get16(&s); break;
        case INDIMQ_P_TOPIC_ALIAS_MAXIMUM: p->topic_alias_maximum = get16(&s); break;
        case INDIMQ_P_TOPIC_ALIAS: p->topic_alias = get16(&s); break;
        case INDIMQ_P_MAXIMUM_QOS: p->maximum_qos = get8(&s); break;
        case INDIMQ_P_RETAIN_AVAILABLE: p->retain_available = get8(&s); break;
        case INDIMQ_P_USER_PROPERTY: getbin(&s); getbin(&s); continue;
        case INDIMQ_P_MAXIMUM_PACKET_SIZE: p->maximum_packet_size = get32(&s); break;
        case INDIMQ_P_WILDCARD_SUB_AVAILABLE: p->wildcard_sub_available = get8(&s); break;
        case INDIMQ_P_SUB_ID_AVAILABLE: p->sub_id_available = get8(&s); break;
        case INDIMQ_P_SHARED_SUB_AVAILABLE: p->shared_sub_available = get8(&s); break;
        default: return INDIMQ_ERR_PROTOCOL;
        }
        if (id < 64) INDIMQ_PROP_SET(p, id);
    }
    return s.bad ? INDIMQ_ERR_PROTOCOL : INDIMQ_OK;
}

bool indimq_props_user_next(const indimq_props *p, size_t *iter, indimq_bytes *key, indimq_bytes *value) {
    if (!p || !p->raw.data) return false;
    rd r = {p->raw.data + *iter, p->raw.data + p->raw.len, false};
    while (left(&r)) {
        uint32_t id = getvar(&r);
        if (r.bad) return false;
        switch (id) {
        case INDIMQ_P_USER_PROPERTY: {
            indimq_bytes k = getbin(&r), v = getbin(&r);
            if (r.bad) return false;
            *iter = (size_t)(r.p - p->raw.data);
            if (key) *key = k;
            if (value) *value = v;
            return true;
        }
        case INDIMQ_P_PAYLOAD_FORMAT: case INDIMQ_P_REQUEST_PROBLEM_INFO: case INDIMQ_P_REQUEST_RESPONSE_INFO:
        case INDIMQ_P_MAXIMUM_QOS: case INDIMQ_P_RETAIN_AVAILABLE: case INDIMQ_P_WILDCARD_SUB_AVAILABLE:
        case INDIMQ_P_SUB_ID_AVAILABLE: case INDIMQ_P_SHARED_SUB_AVAILABLE: get8(&r); break;
        case INDIMQ_P_SERVER_KEEP_ALIVE: case INDIMQ_P_RECEIVE_MAXIMUM: case INDIMQ_P_TOPIC_ALIAS_MAXIMUM:
        case INDIMQ_P_TOPIC_ALIAS: get16(&r); break;
        case INDIMQ_P_MESSAGE_EXPIRY: case INDIMQ_P_SESSION_EXPIRY: case INDIMQ_P_WILL_DELAY:
        case INDIMQ_P_MAXIMUM_PACKET_SIZE: get32(&r); break;
        case INDIMQ_P_SUBSCRIPTION_ID: getvar(&r); break;
        default: getbin(&r); break;
        }
        if (r.bad) return false;
    }
    return false;
}

bool indimq_props_user_get(const indimq_props *p, const char *key, indimq_bytes *value) {
    size_t it = 0, kl = strlen(key);
    indimq_bytes k, v;
    while (indimq_props_user_next(p, &it, &k, &v)) {
        if (k.len == kl && memcmp(k.data, key, kl) == 0) {
            if (value) *value = v;
            return true;
        }
    }
    return false;
}

int indimq_decode(const uint8_t *buf, size_t len, uint8_t version, size_t max_size, indimq_packet *out, size_t *consumed) {
    if (len < 2) return INDIMQ_INCOMPLETE;
    uint32_t rem = 0, mult = 1;
    size_t pos = 1;
    for (;;) {
        if (pos >= len) return INDIMQ_INCOMPLETE;
        uint8_t b = buf[pos++];
        rem += (uint32_t)(b & 0x7F) * mult;
        if (!(b & 0x80)) break;
        if (pos > 4) return INDIMQ_ERR_PROTOCOL;
        mult *= 128;
    }
    size_t total = pos + rem;
    if (total > max_size) return INDIMQ_ERR_PROTOCOL;
    if (len < total) return INDIMQ_INCOMPLETE;
    memset(out, 0, sizeof *out);
    uint8_t type = buf[0] >> 4, flags = buf[0] & 0x0F;
    bool v5 = version == INDIMQ_V5;
    rd r = {buf + pos, buf + total, false};
    out->type = type;
    switch (type) {
    case INDIMQ_PUBLISH:
        out->qos = (flags >> 1) & 3;
        if (out->qos == 3) return INDIMQ_ERR_PROTOCOL;
        out->retain = flags & 1;
        out->dup = (flags >> 3) & 1;
        out->topic = getbin(&r);
        if (out->qos) out->pkid = get16(&r);
        if (v5) {
            if (get_props(&r, &out->props)) return INDIMQ_ERR_PROTOCOL;
            out->has_props = true;
        }
        if (r.bad) return INDIMQ_ERR_PROTOCOL;
        out->payload.data = r.p;
        out->payload.len = left(&r);
        break;
    case INDIMQ_CONNACK:
        out->session_present = get8(&r) & 1;
        out->reason = get8(&r);
        if (v5 && left(&r)) {
            if (get_props(&r, &out->props)) return INDIMQ_ERR_PROTOCOL;
            out->has_props = true;
        }
        break;
    case INDIMQ_PUBACK: case INDIMQ_PUBREC: case INDIMQ_PUBREL: case INDIMQ_PUBCOMP:
        out->pkid = get16(&r);
        if (left(&r)) out->reason = get8(&r);
        break;
    case INDIMQ_SUBACK: case INDIMQ_UNSUBACK:
        out->pkid = get16(&r);
        if (v5) {
            if (get_props(&r, &out->props)) return INDIMQ_ERR_PROTOCOL;
            out->has_props = true;
        }
        out->codes = r.p;
        out->code_count = left(&r);
        break;
    case INDIMQ_PINGRESP: case INDIMQ_PINGREQ: case INDIMQ_AUTH:
        break;
    case INDIMQ_DISCONNECT:
        if (left(&r)) out->reason = get8(&r);
        if (v5 && left(&r)) {
            if (get_props(&r, &out->props)) return INDIMQ_ERR_PROTOCOL;
            out->has_props = true;
        }
        break;
    default:
        return INDIMQ_ERR_PROTOCOL;
    }
    if (r.bad) return INDIMQ_ERR_PROTOCOL;
    *consumed = total;
    return INDIMQ_OK;
}

/* ---------------------------------------------------------------- topics */

static bool has(indimq_bytes b, uint8_t c) { return b.len && memchr(b.data, c, b.len) != NULL; }

bool indimq_topic_valid(indimq_bytes t) {
    return t.len > 0 && t.len <= 65535 && !has(t, '+') && !has(t, '#') && !has(t, 0);
}

bool indimq_filter_valid(indimq_bytes f) {
    if (!f.len || f.len > 65535 || has(f, 0)) return false;
    size_t start = 0;
    for (size_t i = 0; i <= f.len; i++) {
        if (i == f.len || f.data[i] == '/') {
            size_t n = i - start;
            const uint8_t *lvl = f.data + start;
            for (size_t j = 0; j < n; j++) {
                if ((lvl[j] == '+' || lvl[j] == '#') && n != 1) return false;
            }
            if (n == 1 && lvl[0] == '#' && i != f.len) return false;
            start = i + 1;
        }
    }
    if (f.len > 7 && memcmp(f.data, "$share/", 7) == 0) {
        const uint8_t *slash = memchr(f.data + 7, '/', f.len - 7);
        return slash && slash > f.data + 7 && (size_t)(slash - f.data) + 1 < f.len;
    }
    return true;
}

bool indimq_topic_matches(indimq_bytes f, indimq_bytes t) {
    if (f.len > 7 && memcmp(f.data, "$share/", 7) == 0) {
        const uint8_t *slash = memchr(f.data + 7, '/', f.len - 7);
        if (!slash) return false;
        f.len -= (size_t)(slash + 1 - f.data);
        f.data = slash + 1;
    }
    if (t.len && t.data[0] == '$' && f.len && (f.data[0] == '+' || f.data[0] == '#')) return false;
    size_t fi = 0, ti = 0;
    for (;;) {
        size_t fe = fi, te = ti;
        while (fe < f.len && f.data[fe] != '/') fe++;
        while (te < t.len && t.data[te] != '/') te++;
        if (fe - fi == 1 && f.data[fi] == '#') return true;
        bool plus = fe - fi == 1 && f.data[fi] == '+';
        if (!plus && (fe - fi != te - ti || (fe > fi && memcmp(f.data + fi, t.data + ti, fe - fi) != 0))) return false;
        bool fend = fe == f.len, tend = te == t.len;
        if (fend || tend) {
            if (fend && tend) return true;
            if (fend) return false;
            /* the topic ended: the filter may only go on with "/#" */
            return f.len - fe == 2 && f.data[fe + 1] == '#';
        }
        fi = fe + 1;
        ti = te + 1;
    }
}
