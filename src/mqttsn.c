/* MQTT-SN v1.2 client over UDP. */
#include "indimq/mqttsn.h"

#include <stdio.h>
#include <string.h>

enum {
    SN_CONNECT = 0x04, SN_CONNACK, SN_WILLTOPICREQ, SN_WILLTOPIC, SN_WILLMSGREQ, SN_WILLMSG, SN_REGISTER, SN_REGACK,
    SN_PUBLISH, SN_PUBACK, SN_PUBCOMP, SN_PUBREC, SN_PUBREL, SN_SUBSCRIBE = 0x12, SN_SUBACK, SN_UNSUBSCRIBE, SN_UNSUBACK,
    SN_PINGREQ, SN_PINGRESP, SN_DISCONNECT
};
enum { RC_ACCEPTED = 0, RC_INVALID_TOPIC_ID = 2 };
enum { TT_NORMAL = 0, TT_PREDEFINED = 1, TT_SHORT = 2 };

/* Largest datagram; override with -DINDIMQ_SN_BUF=... (stack use is about 3x this). */
#ifndef INDIMQ_SN_BUF
#define INDIMQ_SN_BUF 1024
#endif
#define SN_BUF INDIMQ_SN_BUF
#define ANY_ID (-1)

typedef struct {
    char *name;
    uint16_t id;
} topic_t;

typedef struct {
    char *filter;
    int qos;
} snsub_t;

struct indimq_sn {
    indimq_sn_options o;
    const indimq_udp *udp;
    void *sock;
    char *host, *client_id;
    topic_t *reg;
    size_t reg_n, reg_cap;
    snsub_t *subs;
    size_t subs_n, subs_cap;
    uint16_t in_qos2[16];
    uint16_t next_msg;
    int state;
    uint64_t last_ping, next_attempt;
    uint32_t backoff;
    uint8_t rx[SN_BUF], tx[SN_BUF];
    char name[SN_BUF];
};

static char *sn_dup(const char *s, size_t n) {
    char *d = INDIMQ_MALLOC(n + 1);
    if (d) {
        memcpy(d, s, n);
        d[n] = 0;
    }
    return d;
}

static uint8_t flags(int qos, bool retain, bool will, bool clean, int tt, bool dup) {
    int q = qos < 0 ? 3 : qos;
    return (uint8_t)((dup ? 0x80 : 0) | (q << 5) | (retain ? 0x10 : 0) | (will ? 0x08 : 0) | (clean ? 0x04 : 0) | (tt & 3));
}
static int flag_qos(uint8_t f) {
    int q = (f >> 5) & 3;
    return q == 3 ? -1 : q;
}

/* Frame: length, type, body. Returns total length or 0 if too big. */
static size_t frame(uint8_t *out, uint8_t type, const uint8_t *body, size_t blen) {
    size_t n = blen + 2;
    if (n < 256) {
        out[0] = (uint8_t)n;
        out[1] = type;
        if (blen) memcpy(out + 2, body, blen);
        return n;
    }
    n += 2;
    if (n > SN_BUF) return 0;
    out[0] = 1;
    out[1] = (uint8_t)(n >> 8);
    out[2] = (uint8_t)n;
    out[3] = type;
    if (blen) memcpy(out + 4, body, blen);
    return n;
}

static bool parse(const uint8_t *d, size_t len, uint8_t *type, const uint8_t **body, size_t *blen) {
    if (len < 2) return false;
    size_t n, h;
    if (d[0] == 1) {
        if (len < 4) return false;
        n = ((size_t)d[1] << 8) | d[2];
        h = 4;
        *type = d[3];
    } else {
        n = d[0];
        h = 2;
        *type = d[1];
    }
    if (n > len || n < h) return false;
    *body = d + h;
    *blen = n - h;
    return true;
}

static void put16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)v;
}
static uint16_t get16(const uint8_t *p) { return (uint16_t)((p[0] << 8) | p[1]); }

static int send_pkt(indimq_sn *sn, uint8_t type, const uint8_t *body, size_t blen) {
    uint8_t *out = sn->tx;
    if (blen + 4 > SN_BUF) return INDIMQ_ERR_NOMEM;
    size_t n = frame(out, type, body, blen);
    if (!n) return INDIMQ_ERR_NOMEM;
    return sn->udp->send(sn->sock, out, n) < 0 ? INDIMQ_ERR_IO : INDIMQ_OK;
}

static uint16_t msg_id(indimq_sn *sn) {
    if (++sn->next_msg == 0) sn->next_msg = 1;
    return sn->next_msg;
}

/* ---------------------------------------------------------------- topics */

static int add_topic(indimq_sn *sn, const char *name, size_t len, uint16_t id) {
    for (size_t i = 0; i < sn->reg_n; i++) {
        if (sn->reg[i].id == id || (strlen(sn->reg[i].name) == len && !memcmp(sn->reg[i].name, name, len))) {
            char *n = sn_dup(name, len);
            if (!n) return INDIMQ_ERR_NOMEM;
            INDIMQ_FREE(sn->reg[i].name);
            sn->reg[i].name = n;
            sn->reg[i].id = id;
            return INDIMQ_OK;
        }
    }
    if (sn->reg_n == sn->reg_cap) {
        size_t cap = sn->reg_cap ? sn->reg_cap * 2 : 16;
        topic_t *r = INDIMQ_MALLOC(sizeof *r * cap);
        if (!r) return INDIMQ_ERR_NOMEM;
        if (sn->reg_n) memcpy(r, sn->reg, sizeof *r * sn->reg_n);
        INDIMQ_FREE(sn->reg);
        sn->reg = r;
        sn->reg_cap = cap;
    }
    sn->reg[sn->reg_n].name = sn_dup(name, len);
    if (!sn->reg[sn->reg_n].name) return INDIMQ_ERR_NOMEM;
    sn->reg[sn->reg_n++].id = id;
    return INDIMQ_OK;
}

static void clear_topics(indimq_sn *sn) {
    for (size_t i = 0; i < sn->reg_n; i++) INDIMQ_FREE(sn->reg[i].name);
    sn->reg_n = 0;
}

static bool predefined_id(indimq_sn *sn, const char *topic, uint16_t *id) {
    for (size_t i = 0; i < sn->o.predefined_count; i++) {
        if (!strcmp(sn->o.predefined_topics[i], topic)) {
            *id = sn->o.predefined_ids[i];
            return true;
        }
    }
    return false;
}

/* Topic type and id for a name we know (predefined, short or registered). */
static bool topic_ref(indimq_sn *sn, const char *topic, int *tt, uint16_t *id) {
    if (predefined_id(sn, topic, id)) {
        *tt = TT_PREDEFINED;
        return true;
    }
    if (strlen(topic) == 2 && !strpbrk(topic, "+#")) {
        *tt = TT_SHORT;
        *id = get16((const uint8_t *)topic);
        return true;
    }
    for (size_t i = 0; i < sn->reg_n; i++) {
        if (!strcmp(sn->reg[i].name, topic)) {
            *tt = TT_NORMAL;
            *id = sn->reg[i].id;
            return true;
        }
    }
    return false;
}

/* ---------------------------------------------------------------- incoming */

static void handle(indimq_sn *sn, uint8_t type, const uint8_t *b, size_t n) {
    uint8_t out[8];
    switch (type) {
    case SN_REGISTER:
        if (n >= 4) {
            uint16_t tid = get16(b), mid = get16(b + 2);
            add_topic(sn, (const char *)b + 4, n - 4, tid);
            put16(out, tid);
            put16(out + 2, mid);
            out[4] = RC_ACCEPTED;
            send_pkt(sn, SN_REGACK, out, 5);
        }
        break;
    case SN_PUBLISH: {
        if (n < 5) break;
        uint8_t f = b[0];
        uint16_t tid = get16(b + 1), mid = get16(b + 3);
        int qos = flag_qos(f), tt = f & 3;
        const char *topic = NULL;
        if (tt == TT_PREDEFINED) {
            for (size_t i = 0; i < sn->o.predefined_count; i++)
                if (sn->o.predefined_ids[i] == tid) topic = sn->o.predefined_topics[i];
        } else if (tt == TT_SHORT) {
            sn->name[0] = (char)(tid >> 8);
            sn->name[1] = (char)tid;
            sn->name[2] = 0;
            topic = sn->name;
        } else {
            for (size_t i = 0; i < sn->reg_n; i++)
                if (sn->reg[i].id == tid) topic = sn->reg[i].name;
        }
        if (!topic) {
            if (qos >= 1) {
                put16(out, tid);
                put16(out + 2, mid);
                out[4] = RC_INVALID_TOPIC_ID;
                send_pkt(sn, SN_PUBACK, out, 5);
            }
            break;
        }
        bool fresh = true;
        if (qos == 2) {
            size_t free_slot = 16;
            for (size_t i = 0; i < 16; i++) {
                if (sn->in_qos2[i] == mid) fresh = false;
                if (!sn->in_qos2[i] && free_slot == 16) free_slot = i;
            }
            if (fresh && free_slot < 16) sn->in_qos2[free_slot] = mid;
        }
        if (fresh && sn->o.on_message) sn->o.on_message(sn, topic, b + 5, n - 5, qos, (f & 0x10) != 0, sn->o.user);
        if (qos == 1) {
            put16(out, tid);
            put16(out + 2, mid);
            out[4] = RC_ACCEPTED;
            send_pkt(sn, SN_PUBACK, out, 5);
        } else if (qos == 2) {
            put16(out, mid);
            send_pkt(sn, SN_PUBREC, out, 2);
        }
        break;
    }
    case SN_PUBREL:
        if (n >= 2) {
            uint16_t mid = get16(b);
            for (size_t i = 0; i < 16; i++)
                if (sn->in_qos2[i] == mid) sn->in_qos2[i] = 0;
            put16(out, mid);
            send_pkt(sn, SN_PUBCOMP, out, 2);
        }
        break;
    case SN_PINGREQ:
        send_pkt(sn, SN_PINGRESP, NULL, 0);
        break;
    case SN_DISCONNECT:
        if (sn->state == INDIMQ_SN_ACTIVE) sn->state = INDIMQ_SN_LOST;
        break;
    default:
        break;
    }
}

/* Message id of an answer, or -1 if it has none. */
static int answer_id(uint8_t type, const uint8_t *b, size_t n) {
    switch (type) {
    case SN_REGACK: case SN_PUBACK: return n >= 4 ? get16(b + 2) : -2;
    case SN_SUBACK: return n >= 5 ? get16(b + 3) : -2;
    case SN_PUBREC: case SN_PUBCOMP: case SN_UNSUBACK: return n >= 2 ? get16(b) : -2;
    default: return -1;
    }
}

/* Send (if pkt) and wait for `want` with message id `id` (ANY_ID: none), resending
 * up to `retries` times. The answer body is copied to sn->rx. A PUBACK also
 * answers a PUBREC wait (a gateway refusing a QoS 2 publish). */
static int call(indimq_sn *sn, uint8_t type, const uint8_t *body, size_t blen, uint8_t want, int id, uint8_t *got,
                const uint8_t **ans, size_t *alen) {
    uint8_t copy[SN_BUF];
    if (blen > sizeof copy) return INDIMQ_ERR_NOMEM;
    if (body && blen) memcpy(copy, body, blen);
    for (int attempt = 0; attempt <= sn->o.retries; attempt++) {
        if (type) {
            if (type == SN_PUBLISH && attempt) copy[0] |= 0x80; /* DUP */
            int rc = send_pkt(sn, type, copy, blen);
            if (rc) return rc;
        }
        uint64_t deadline = indimq_now_ms() + sn->o.retry_ms;
        for (;;) {
            uint64_t now = indimq_now_ms();
            if (now >= deadline) break;
            int n = sn->udp->recv(sn->sock, sn->rx, sizeof sn->rx, (uint32_t)(deadline - now));
            if (n < 0) return INDIMQ_ERR_IO;
            if (n == 0) continue;
            uint8_t t;
            const uint8_t *b;
            size_t bl;
            if (!parse(sn->rx, (size_t)n, &t, &b, &bl)) continue;
            int aid = answer_id(t, b, bl);
            bool match = (t == want || (want == SN_PUBREC && t == SN_PUBACK)) && (id == ANY_ID || aid == id);
            if (match) {
                if (got) *got = t;
                if (ans) *ans = b;
                if (alen) *alen = bl;
                return INDIMQ_OK;
            }
            if (aid == -1) handle(sn, t, b, bl);
        }
    }
    return INDIMQ_ERR_TIMEOUT;
}

/* ---------------------------------------------------------------- API */

void indimq_sn_options_init(indimq_sn_options *o) {
    memset(o, 0, sizeof *o);
    o->host = "127.0.0.1";
    o->port = 1884;
    o->client_id = "";
    o->keep_alive = 60;
    o->clean = true;
    o->retry_ms = 2000;
    o->retries = 3;
    o->reconnect = true;
}

int indimq_sn_create(indimq_sn **out, const indimq_sn_options *o) {
    if (!out || !o || !o->host || !o->client_id) return INDIMQ_ERR_INVALID;
    indimq_sn *sn = INDIMQ_MALLOC(sizeof *sn);
    if (!sn) return INDIMQ_ERR_NOMEM;
    memset(sn, 0, sizeof *sn);
    sn->o = *o;
    sn->udp = o->udp ? o->udp : indimq_udp_default();
    sn->host = sn_dup(o->host, strlen(o->host));
    sn->client_id = sn_dup(o->client_id, strlen(o->client_id));
    sn->o.host = sn->host;
    sn->o.client_id = sn->client_id;
    sn->backoff = 500;
    if (!sn->udp || !sn->host || !sn->client_id) {
        indimq_sn_destroy(sn);
        return sn->udp ? INDIMQ_ERR_NOMEM : INDIMQ_ERR_UNSUPPORTED;
    }
    int rc = sn->udp->open(sn->udp->ctx, sn->host, o->port, &sn->sock);
    if (rc) {
        indimq_sn_destroy(sn);
        return rc;
    }
    *out = sn;
    return INDIMQ_OK;
}

static int handshake(indimq_sn *sn) {
    uint8_t b[SN_BUF];
    size_t idl = strlen(sn->client_id);
    if (idl + 4 > sizeof b) return INDIMQ_ERR_INVALID;
    bool will = sn->o.will_topic != NULL;
    b[0] = flags(0, false, will, sn->o.clean, 0, false);
    b[1] = 0x01;
    put16(b + 2, sn->o.keep_alive);
    memcpy(b + 4, sn->client_id, idl);
    const uint8_t *ans;
    size_t alen;
    int rc;
    if (will) {
        rc = call(sn, SN_CONNECT, b, 4 + idl, SN_WILLTOPICREQ, ANY_ID, NULL, NULL, NULL);
        if (rc) return rc;
        size_t tl = strlen(sn->o.will_topic);
        if (tl + 1 > sizeof b || sn->o.will_len > sizeof b) return INDIMQ_ERR_INVALID;
        b[0] = flags(sn->o.will_qos, sn->o.will_retain, false, false, 0, false);
        memcpy(b + 1, sn->o.will_topic, tl);
        rc = call(sn, SN_WILLTOPIC, b, 1 + tl, SN_WILLMSGREQ, ANY_ID, NULL, NULL, NULL);
        if (rc) return rc;
        rc = call(sn, SN_WILLMSG, sn->o.will_msg, sn->o.will_len, SN_CONNACK, ANY_ID, NULL, &ans, &alen);
    } else {
        rc = call(sn, SN_CONNECT, b, 4 + idl, SN_CONNACK, ANY_ID, NULL, &ans, &alen);
    }
    if (rc) return rc;
    if (alen < 1 || ans[0] != RC_ACCEPTED) return INDIMQ_ERR_REFUSED;
    if (sn->o.clean) {
        clear_topics(sn);
        memset(sn->in_qos2, 0, sizeof sn->in_qos2);
    }
    sn->state = INDIMQ_SN_ACTIVE;
    sn->last_ping = indimq_now_ms();
    return INDIMQ_OK;
}

static int subscribe_raw(indimq_sn *sn, const char *filter, int qos) {
    uint8_t b[SN_BUF];
    size_t fl = strlen(filter);
    if (fl + 3 > sizeof b) return INDIMQ_ERR_INVALID;
    int tt = TT_NORMAL;
    uint16_t tid = 0;
    if (!topic_ref(sn, filter, &tt, &tid)) tt = TT_NORMAL; /* registered names still subscribe by name */
    uint16_t mid = msg_id(sn);
    b[0] = flags(qos, false, false, false, tt, false);
    put16(b + 1, mid);
    size_t n = 3;
    if (tt == TT_NORMAL) {
        memcpy(b + 3, filter, fl);
        n += fl;
    } else {
        put16(b + 3, tid);
        n += 2;
    }
    const uint8_t *ans;
    size_t alen;
    int rc = call(sn, SN_SUBSCRIBE, b, n, SN_SUBACK, mid, NULL, &ans, &alen);
    if (rc) return rc;
    if (alen < 6 || ans[5] != RC_ACCEPTED) return INDIMQ_ERR_REJECTED;
    uint16_t got_id = get16(ans + 1);
    if (tt == TT_NORMAL && got_id && !strpbrk(filter, "+#")) add_topic(sn, filter, fl, got_id);
    return INDIMQ_OK;
}

int indimq_sn_connect(indimq_sn *sn) {
    if (sn->state == INDIMQ_SN_CLOSED) return INDIMQ_ERR_CLOSED;
    int rc = handshake(sn);
    for (size_t i = 0; rc == INDIMQ_OK && i < sn->subs_n; i++) rc = subscribe_raw(sn, sn->subs[i].filter, sn->subs[i].qos);
    return rc;
}

static int ready(indimq_sn *sn) {
    if (sn->state == INDIMQ_SN_ACTIVE) return INDIMQ_OK;
    return sn->state == INDIMQ_SN_CLOSED ? INDIMQ_ERR_CLOSED : INDIMQ_ERR_NOT_CONNECTED;
}

static int do_register(indimq_sn *sn, const char *topic, uint16_t *id) {
    uint8_t b[SN_BUF];
    size_t tl = strlen(topic);
    if (tl + 4 > sizeof b) return INDIMQ_ERR_INVALID;
    uint16_t mid = msg_id(sn);
    put16(b, 0);
    put16(b + 2, mid);
    memcpy(b + 4, topic, tl);
    const uint8_t *ans;
    size_t alen;
    int rc = call(sn, SN_REGISTER, b, 4 + tl, SN_REGACK, mid, NULL, &ans, &alen);
    if (rc) return rc;
    if (alen < 5 || ans[4] != RC_ACCEPTED) return INDIMQ_ERR_REJECTED;
    *id = get16(ans);
    return add_topic(sn, topic, tl, *id);
}

int indimq_sn_publish(indimq_sn *sn, const char *topic, const void *payload, size_t len, int qos, bool retain) {
    int rc = ready(sn);
    if (rc) return rc;
    if (!topic || !indimq_topic_valid(indimq_str(topic))) return INDIMQ_ERR_INVALID_TOPIC;
    if (qos < 0 || qos > 2) return INDIMQ_ERR_INVALID;
    if (len + 5 > SN_BUF - 4) return INDIMQ_ERR_NOMEM;
    for (int attempt = 0; attempt < 2; attempt++) {
        int tt;
        uint16_t tid;
        if (!topic_ref(sn, topic, &tt, &tid)) {
            rc = do_register(sn, topic, &tid);
            if (rc) return rc;
            tt = TT_NORMAL;
        }
        uint8_t b[SN_BUF];
        uint16_t mid = qos ? msg_id(sn) : 0;
        b[0] = flags(qos, retain, false, false, tt, false);
        put16(b + 1, tid);
        put16(b + 3, mid);
        if (len) memcpy(b + 5, payload, len);
        if (qos == 0) return send_pkt(sn, SN_PUBLISH, b, 5 + len);
        uint8_t got;
        const uint8_t *ans;
        size_t alen;
        rc = call(sn, SN_PUBLISH, b, 5 + len, qos == 1 ? SN_PUBACK : SN_PUBREC, mid, &got, &ans, &alen);
        if (rc) return rc;
        if (got == SN_PUBACK) {
            uint8_t code = alen >= 5 ? ans[4] : 0xFF;
            if (code == RC_ACCEPTED) return INDIMQ_OK;
            if (code == RC_INVALID_TOPIC_ID && attempt == 0 && tt == TT_NORMAL) {
                for (size_t i = 0; i < sn->reg_n; i++) /* forget the stale registration */
                    if (!strcmp(sn->reg[i].name, topic)) sn->reg[i].name[0] = 0;
                continue;
            }
            return INDIMQ_ERR_REJECTED;
        }
        uint8_t rel[2];
        put16(rel, mid);
        return call(sn, SN_PUBREL, rel, 2, SN_PUBCOMP, mid, NULL, NULL, NULL);
    }
    return INDIMQ_ERR_REJECTED;
}

int indimq_sn_subscribe(indimq_sn *sn, const char *filter, int qos) {
    int rc = ready(sn);
    if (rc) return rc;
    if (!filter || !indimq_filter_valid(indimq_str(filter))) return INDIMQ_ERR_INVALID_TOPIC;
    if (qos < 0 || qos > 2) return INDIMQ_ERR_INVALID;
    rc = subscribe_raw(sn, filter, qos);
    if (rc) return rc;
    for (size_t i = 0; i < sn->subs_n; i++) {
        if (!strcmp(sn->subs[i].filter, filter)) {
            sn->subs[i].qos = qos;
            return INDIMQ_OK;
        }
    }
    if (sn->subs_n == sn->subs_cap) {
        size_t cap = sn->subs_cap ? sn->subs_cap * 2 : 8;
        snsub_t *s = INDIMQ_MALLOC(sizeof *s * cap);
        if (!s) return INDIMQ_ERR_NOMEM;
        if (sn->subs_n) memcpy(s, sn->subs, sizeof *s * sn->subs_n);
        INDIMQ_FREE(sn->subs);
        sn->subs = s;
        sn->subs_cap = cap;
    }
    sn->subs[sn->subs_n].filter = sn_dup(filter, strlen(filter));
    if (!sn->subs[sn->subs_n].filter) return INDIMQ_ERR_NOMEM;
    sn->subs[sn->subs_n++].qos = qos;
    return INDIMQ_OK;
}

int indimq_sn_unsubscribe(indimq_sn *sn, const char *filter) {
    int rc = ready(sn);
    if (rc) return rc;
    for (size_t i = 0; i < sn->subs_n; i++) {
        if (!strcmp(sn->subs[i].filter, filter)) {
            INDIMQ_FREE(sn->subs[i].filter);
            sn->subs[i] = sn->subs[--sn->subs_n];
            break;
        }
    }
    uint8_t b[SN_BUF];
    size_t fl = strlen(filter);
    if (fl + 3 > sizeof b) return INDIMQ_ERR_INVALID;
    int tt = TT_NORMAL;
    uint16_t tid;
    bool pre = predefined_id(sn, filter, &tid);
    if (pre) tt = TT_PREDEFINED;
    uint16_t mid = msg_id(sn);
    b[0] = flags(0, false, false, false, tt, false);
    put16(b + 1, mid);
    size_t n = 3;
    if (pre) {
        put16(b + 3, tid);
        n += 2;
    } else {
        memcpy(b + 3, filter, fl);
        n += fl;
    }
    return call(sn, SN_UNSUBSCRIBE, b, n, SN_UNSUBACK, mid, NULL, NULL, NULL);
}

int indimq_sn_poll(indimq_sn *sn, uint32_t timeout_ms) {
    if (sn->state == INDIMQ_SN_CLOSED) return INDIMQ_ERR_CLOSED;
    uint64_t now = indimq_now_ms();
    if (sn->state == INDIMQ_SN_LOST) {
        if (!sn->o.reconnect) return INDIMQ_ERR_NOT_CONNECTED;
        if (now >= sn->next_attempt) {
            if (indimq_sn_connect(sn) == INDIMQ_OK) {
                sn->backoff = 500;
            } else {
                if (sn->state != INDIMQ_SN_CLOSED) sn->state = INDIMQ_SN_LOST;
                sn->next_attempt = indimq_now_ms() + sn->backoff;
                sn->backoff = sn->backoff * 2 > 30000 ? 30000 : sn->backoff * 2;
            }
        } else {
            uint64_t w = sn->next_attempt - now;
            indimq_sleep_ms((uint32_t)(w < timeout_ms ? w : timeout_ms));
        }
        return INDIMQ_OK;
    }
    if (sn->state == INDIMQ_SN_ACTIVE && sn->o.keep_alive && now - sn->last_ping >= (uint64_t)sn->o.keep_alive * 750) {
        sn->last_ping = now;
        if (call(sn, SN_PINGREQ, NULL, 0, SN_PINGRESP, ANY_ID, NULL, NULL, NULL) != INDIMQ_OK && sn->state == INDIMQ_SN_ACTIVE) {
            sn->state = INDIMQ_SN_LOST;
            return INDIMQ_OK;
        }
    }
    uint64_t deadline = indimq_now_ms() + timeout_ms;
    for (;;) {
        now = indimq_now_ms();
        if (now >= deadline) return INDIMQ_OK;
        int n = sn->udp->recv(sn->sock, sn->rx, sizeof sn->rx, (uint32_t)(deadline - now));
        if (n < 0) return INDIMQ_ERR_IO;
        if (n == 0) return INDIMQ_OK;
        uint8_t t;
        const uint8_t *b;
        size_t bl;
        if (parse(sn->rx, (size_t)n, &t, &b, &bl)) handle(sn, t, b, bl);
    }
}

int indimq_sn_sleep(indimq_sn *sn, uint16_t seconds) {
    int rc = ready(sn);
    if (rc) return rc;
    uint8_t b[2];
    put16(b, seconds ? seconds : 1);
    rc = call(sn, SN_DISCONNECT, b, 2, SN_DISCONNECT, ANY_ID, NULL, NULL, NULL);
    if (rc == INDIMQ_OK) sn->state = INDIMQ_SN_ASLEEP;
    return rc;
}

int indimq_sn_wake(indimq_sn *sn) {
    if (sn->state != INDIMQ_SN_ASLEEP) return INDIMQ_ERR_INVALID;
    return call(sn, SN_PINGREQ, (const uint8_t *)sn->client_id, strlen(sn->client_id), SN_PINGRESP, ANY_ID, NULL, NULL, NULL);
}

int indimq_sn_disconnect(indimq_sn *sn) {
    int rc = INDIMQ_OK;
    if (sn->state == INDIMQ_SN_ACTIVE || sn->state == INDIMQ_SN_ASLEEP)
        rc = call(sn, SN_DISCONNECT, NULL, 0, SN_DISCONNECT, ANY_ID, NULL, NULL, NULL);
    sn->state = INDIMQ_SN_CLOSED;
    return rc == INDIMQ_ERR_TIMEOUT ? INDIMQ_OK : rc;
}

int indimq_sn_state(indimq_sn *sn) { return sn->state; }

void indimq_sn_destroy(indimq_sn *sn) {
    if (!sn) return;
    if (sn->sock) sn->udp->close(sn->sock);
    clear_topics(sn);
    INDIMQ_FREE(sn->reg);
    for (size_t i = 0; i < sn->subs_n; i++) INDIMQ_FREE(sn->subs[i].filter);
    INDIMQ_FREE(sn->subs);
    INDIMQ_FREE(sn->host);
    INDIMQ_FREE(sn->client_id);
    INDIMQ_FREE(sn);
}

int indimq_sn_publish_qos_neg1(const indimq_udp *udp, const char *host, uint16_t port, uint16_t topic_id, const char *short_topic,
                               const void *payload, size_t len, bool retain) {
    if (!udp) udp = indimq_udp_default();
    if (!udp) return INDIMQ_ERR_UNSUPPORTED;
    if (len + 5 > SN_BUF - 4) return INDIMQ_ERR_NOMEM;
    int tt = TT_PREDEFINED;
    if (short_topic) {
        if (strlen(short_topic) != 2) return INDIMQ_ERR_INVALID_TOPIC;
        tt = TT_SHORT;
        topic_id = get16((const uint8_t *)short_topic);
    }
    uint8_t b[SN_BUF], out[SN_BUF];
    b[0] = flags(-1, retain, false, false, tt, false);
    put16(b + 1, topic_id);
    put16(b + 3, 0);
    if (len) memcpy(b + 5, payload, len);
    size_t n = frame(out, SN_PUBLISH, b, 5 + len);
    if (!n) return INDIMQ_ERR_NOMEM;
    void *sock;
    int rc = udp->open(udp->ctx, host, port, &sock);
    if (rc) return rc;
    rc = udp->send(sock, out, n) < 0 ? INDIMQ_ERR_IO : INDIMQ_OK;
    udp->close(sock);
    return rc;
}
