/* MQTT client: connection, outbox, subscriptions, reconnect. */
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>

#include "indimq/indimq.h"
#include "internal.h"

/* ---------------------------------------------------------------- types */

enum { R_QUEUED, R_SENT, R_RELEASED, R_DONE };

typedef struct {
    uint32_t len;   /* packet bytes that follow */
    uint32_t token;
    uint32_t seq;
    uint16_t pkid, pkid_off;
    uint8_t state, qos;
    uint8_t pad[6];
} rec_t;

#define REC_SIZE(n) ((sizeof(rec_t) + (size_t)(n) + 7u) & ~(size_t)7u)

enum { S_FREE, S_PENDING, S_ACTIVE, S_UNSUB };

typedef struct {
    char *filter;
    size_t flen;
    uint8_t options, state;
    uint16_t pkid; /* waiting for SUBACK / UNSUBACK */
    uint32_t token;
    indimq_message_cb cb;
    void *user;
} sub_t;

#define MAX_REQ 8
typedef struct {
    bool used, done;
    uint8_t corr[16];
    indimq_reply reply;
} req_t;

#define DONE_RING 256
typedef struct {
    uint32_t token;
    int result;
} done_t;

struct indimq_client {
    indimq_options o;
    indimq_endpoint ep;
    const indimq_net *net;
    char *client_id, *username;
    uint8_t *password;
    indimq_lock *lock;

    void *conn;
    bool online, broken, closing, closed, connected_once, in_callback, was_paused;
    atomic_bool paused; /* set from any thread without the lock */
    uint8_t *rx;
    size_t rx_len, rx_cap;

    uint8_t *ob; /* outbox */
    size_t ob_cap, ob_head, ob_tail;
    uint32_t inflight, seq;

    sub_t *subs;
    uint16_t *in_qos2;
    uint16_t next_pkid;
    uint32_t next_token;

    uint16_t server_recv_max, keep_alive;
    uint8_t server_max_qos, last_reason;
    char *response_info;

    char reply_topic[256];
    bool reply_ready;
    req_t reqs[MAX_REQ];
    uint64_t corr_counter;

    done_t done[DONE_RING];
    size_t done_pos;

    uint64_t ping_sent, last_ping, next_attempt;
    uint32_t attempt;

    void *thread;
    bool thread_running;
};

static char *dupstr(const char *s) {
    if (!s) return NULL;
    size_t n = strlen(s) + 1;
    char *d = INDIMQ_MALLOC(n);
    if (d) memcpy(d, s, n);
    return d;
}

/* ---------------------------------------------------------------- options */

void indimq_options_init(indimq_options *o) {
    memset(o, 0, sizeof *o);
    o->url = "mqtt://localhost:1883";
    o->client_id = "";
    o->version = INDIMQ_V5;
    o->keep_alive = 30;
    o->clean_start = true;
    o->reconnect = true;
    o->reconnect_min_ms = 500;
    o->reconnect_max_ms = 30000;
    o->connect_timeout_ms = 10000;
    o->max_packet_size = 65536;
    o->outbox_size = 262144;
    o->queue_when_offline = true;
    o->max_inflight = 32;
    o->receive_maximum = 16;
    o->max_subscriptions = 32;
}

/* ---------------------------------------------------------------- small helpers */

static void emit(indimq_client *c, const indimq_event *e) {
    if (c->o.on_event) {
        bool was = c->in_callback;
        c->in_callback = true;
        c->o.on_event(c, e, c->o.user);
        c->in_callback = was;
    }
}

static void complete(indimq_client *c, uint32_t token, int result) {
    if (!token) return;
    c->done[c->done_pos % DONE_RING] = (done_t){token, result};
    c->done_pos++;
    if (c->o.on_complete) {
        bool was = c->in_callback;
        c->in_callback = true;
        c->o.on_complete(c, token, result, c->o.user);
        c->in_callback = was;
    }
    indimq_lock_notify(c->lock);
}

static bool find_done(indimq_client *c, uint32_t token, int *result) {
    size_t n = c->done_pos < DONE_RING ? c->done_pos : DONE_RING;
    for (size_t i = 0; i < n; i++) {
        done_t *d = &c->done[(c->done_pos - 1 - i) % DONE_RING];
        if (d->token == token) {
            *result = d->result;
            return true;
        }
    }
    return false;
}

static uint32_t new_token(indimq_client *c) {
    if (++c->next_token == 0) c->next_token = 1;
    return c->next_token;
}

#define REC(c, off) ((rec_t *)((c)->ob + (off)))
#define REC_DATA(r) ((uint8_t *)(r) + sizeof(rec_t))
/* Iterate the outbox in order (oldest first). `break` works as usual. */
#define FOR_RECS(c, r) for (rec_t *r = (c)->ob_head < (c)->ob_tail ? REC(c, (c)->ob_head) : NULL; r; r = next_rec(c, r))

static rec_t *next_rec(indimq_client *c, rec_t *r) {
    size_t o = (size_t)((uint8_t *)r - c->ob) + REC_SIZE(r->len);
    return o < c->ob_tail ? REC(c, o) : NULL;
}

static bool pkid_used(indimq_client *c, uint16_t id) {
    FOR_RECS(c, r) {
        if ((r->state == R_SENT || r->state == R_RELEASED) && r->pkid == id) return true;
    }
    for (size_t i = 0; i < c->o.max_subscriptions; i++)
        if (c->subs[i].state != S_FREE && c->subs[i].pkid == id) return true;
    return false;
}

static uint16_t alloc_pkid(indimq_client *c) {
    for (;;) {
        c->next_pkid = (uint16_t)(c->next_pkid + 1);
        if (c->next_pkid && !pkid_used(c, c->next_pkid)) return c->next_pkid;
    }
}

static int send_raw(indimq_client *c, const uint8_t *buf, size_t len) {
    if (!c->conn || c->broken) return INDIMQ_ERR_NOT_CONNECTED;
    int rc = c->net->write(c->conn, buf, len, 10000);
    if (rc < 0) {
        c->broken = true;
        return rc;
    }
    return INDIMQ_OK;
}

static void send_ack(indimq_client *c, uint8_t type, uint16_t pkid) {
    uint8_t b[4];
    int n = indimq_encode_ack(b, sizeof b, c->o.version, type, pkid, 0);
    if (n > 0) send_raw(c, b, (size_t)n);
}

static void reclaim(indimq_client *c) {
    while (c->ob_head < c->ob_tail && REC(c, c->ob_head)->state == R_DONE) c->ob_head += REC_SIZE(REC(c, c->ob_head)->len);
    if (c->ob_head == c->ob_tail) c->ob_head = c->ob_tail = 0;
}

static void compact(indimq_client *c) {
    size_t w = 0;
    for (size_t o = c->ob_head; o < c->ob_tail;) {
        rec_t *r = REC(c, o);
        size_t sz = REC_SIZE(r->len);
        if (r->state != R_DONE) {
            if (w != o) memmove(c->ob + w, r, sz);
            w += sz;
        }
        o += sz;
    }
    c->ob_head = 0;
    c->ob_tail = w;
}

/* ---------------------------------------------------------------- outbox */

static void pump(indimq_client *c) {
    if (!c->online || c->broken) return;
    uint32_t limit = c->o.max_inflight < c->server_recv_max ? c->o.max_inflight : c->server_recv_max;
    if (!limit) limit = 1;
    FOR_RECS(c, r) {
        if (r->state != R_QUEUED) continue;
        if (r->qos) {
            if (c->inflight >= limit) break;
            r->pkid = alloc_pkid(c);
            REC_DATA(r)[r->pkid_off] = (uint8_t)(r->pkid >> 8);
            REC_DATA(r)[r->pkid_off + 1] = (uint8_t)r->pkid;
            r->state = R_SENT;
            r->seq = ++c->seq;
            c->inflight++;
        }
        if (send_raw(c, REC_DATA(r), r->len) < 0) return; /* QoS 0 stays queued; QoS 1/2 resend on reconnect */
        if (!r->qos) {
            r->state = R_DONE;
            complete(c, r->token, INDIMQ_OK);
        }
    }
    reclaim(c);
}

static int enqueue_publish(indimq_client *c, indimq_bytes topic, const void *payload, size_t len, uint8_t qos, bool retain,
                           const indimq_props *props, uint32_t token) {
    if (c->closed || c->closing) return INDIMQ_ERR_CLOSED;
    if (!indimq_topic_valid(topic)) return INDIMQ_ERR_INVALID_TOPIC;
    if (qos > 2) return INDIMQ_ERR_INVALID;
    if (c->online && qos > c->server_max_qos) return INDIMQ_ERR_UNSUPPORTED;
    if (!c->online && !c->o.queue_when_offline) return INDIMQ_ERR_NOT_CONNECTED;
    for (int pass = 0; pass < 2; pass++) {
        size_t avail = c->ob_cap - c->ob_tail;
        if (avail > sizeof(rec_t)) {
            rec_t *r = REC(c, c->ob_tail);
            size_t off = 0;
            int n = indimq_encode_publish(REC_DATA(r), avail - sizeof(rec_t), c->o.version, topic, payload, len, qos, retain, false,
                                          0, props, qos ? &off : NULL);
            if (n > 0 && REC_SIZE(n) <= avail) {
                memset(r, 0, sizeof *r);
                r->len = (uint32_t)n;
                r->token = token;
                r->qos = qos;
                r->pkid_off = (uint16_t)off;
                r->state = R_QUEUED;
                c->ob_tail += REC_SIZE(n);
                pump(c);
                return INDIMQ_OK;
            }
            if (n != INDIMQ_ERR_NOMEM && n < 0) return n;
        }
        if (pass == 0) compact(c);
    }
    return INDIMQ_ERR_NOMEM;
}

void indimq_set_paused(indimq_client *c, bool paused) {
    atomic_store(&c->paused, paused);
    indimq_lock_notify(c->lock);
}

size_t indimq_outbox_free(indimq_client *c) {
    indimq_lock_acquire(c->lock);
    compact(c);
    size_t f = c->ob_cap - c->ob_tail;
    indimq_lock_release(c->lock);
    return f;
}

/* ---------------------------------------------------------------- subscriptions */

static int send_subscribe(indimq_client *c, sub_t *s) {
    uint8_t stack[512];
    size_t need = s->flen + 16;
    uint8_t *buf = need <= sizeof stack ? stack : INDIMQ_MALLOC(need);
    if (!buf) return INDIMQ_ERR_NOMEM;
    s->pkid = alloc_pkid(c);
    int n;
    if (s->state == S_UNSUB) {
        indimq_bytes f = {(const uint8_t *)s->filter, s->flen};
        n = indimq_encode_unsubscribe(buf, need, c->o.version, s->pkid, &f, 1);
    } else {
        indimq_sub_filter f = {{(const uint8_t *)s->filter, s->flen}, s->options};
        n = indimq_encode_subscribe(buf, need, c->o.version, s->pkid, &f, 1, NULL);
    }
    int rc = n > 0 ? send_raw(c, buf, (size_t)n) : n;
    if (buf != stack) INDIMQ_FREE(buf);
    return rc;
}

static void free_sub(sub_t *s) {
    INDIMQ_FREE(s->filter);
    memset(s, 0, sizeof *s);
}

/* ---------------------------------------------------------------- incoming */

static bool deliver_reply(indimq_client *c, const indimq_packet *p) {
    if (!p->has_props || !INDIMQ_PROP_HAS(&p->props, INDIMQ_P_CORRELATION_DATA) || p->props.correlation_data.len != 16) return false;
    for (int i = 0; i < MAX_REQ; i++) {
        req_t *q = &c->reqs[i];
        if (q->used && !q->done && memcmp(q->corr, p->props.correlation_data.data, 16) == 0) {
            q->reply.topic = INDIMQ_MALLOC(p->topic.len + 1);
            q->reply.payload = INDIMQ_MALLOC(p->payload.len + 1);
            if (q->reply.topic) {
                memcpy(q->reply.topic, p->topic.data, p->topic.len);
                q->reply.topic[p->topic.len] = 0;
            }
            if (q->reply.payload) {
                if (p->payload.len) memcpy(q->reply.payload, p->payload.data, p->payload.len);
                q->reply.payload[p->payload.len] = 0;
            }
            q->reply.len = p->payload.len;
            q->done = true;
            indimq_lock_notify(c->lock);
            return true;
        }
    }
    return false;
}

static void reply_sink(indimq_client *c, const indimq_message *m, void *user) {
    (void)c;
    (void)m;
    (void)user; /* late replies are dropped */
}

static void dispatch(indimq_client *c, const indimq_packet *p) {
    if (deliver_reply(c, p)) return;
    indimq_message m = {p->topic, p->payload, p->qos, p->retain, p->dup, p->has_props ? &p->props : NULL};
    bool global = false, matched = false;
    bool was = c->in_callback;
    c->in_callback = true;
    for (size_t i = 0; i < c->o.max_subscriptions; i++) {
        sub_t *s = &c->subs[i];
        if (s->state != S_ACTIVE && s->state != S_PENDING) continue;
        if (!indimq_topic_matches((indimq_bytes){(const uint8_t *)s->filter, s->flen}, p->topic)) continue;
        matched = true;
        if (s->cb) s->cb(c, &m, s->user);
        else global = true;
    }
    if ((global || !matched) && c->o.on_message) c->o.on_message(c, &m, c->o.user);
    c->in_callback = was;
}

static void lost(indimq_client *c, int err, uint8_t reason);

static void handle(indimq_client *c, const indimq_packet *p) {
    switch (p->type) {
    case INDIMQ_PUBLISH:
        if (p->qos == 0) {
            dispatch(c, p);
        } else if (p->qos == 1) {
            dispatch(c, p);
            send_ack(c, INDIMQ_PUBACK, p->pkid);
        } else {
            bool seen = false;
            size_t free_slot = SIZE_MAX;
            for (size_t i = 0; i < c->o.receive_maximum; i++) {
                if (c->in_qos2[i] == p->pkid) seen = true;
                if (!c->in_qos2[i] && free_slot == SIZE_MAX) free_slot = i;
            }
            if (!seen) {
                if (free_slot != SIZE_MAX) c->in_qos2[free_slot] = p->pkid;
                dispatch(c, p);
            }
            send_ack(c, INDIMQ_PUBREC, p->pkid);
        }
        break;
    case INDIMQ_PUBREL:
        for (size_t i = 0; i < c->o.receive_maximum; i++)
            if (c->in_qos2[i] == p->pkid) c->in_qos2[i] = 0;
        send_ack(c, INDIMQ_PUBCOMP, p->pkid);
        break;
    case INDIMQ_PUBACK:
    case INDIMQ_PUBCOMP:
    case INDIMQ_PUBREC: {
        FOR_RECS(c, r) {
            if ((r->state != R_SENT && r->state != R_RELEASED) || r->pkid != p->pkid) continue;
            if (p->type == INDIMQ_PUBREC && p->reason < 0x80) {
                r->state = R_RELEASED;
                send_ack(c, INDIMQ_PUBREL, p->pkid);
            } else {
                r->state = R_DONE;
                c->inflight--;
                if (p->reason >= 0x80) c->last_reason = p->reason;
                complete(c, r->token, p->reason >= 0x80 ? INDIMQ_ERR_REJECTED : INDIMQ_OK);
            }
            break;
        }
        if (p->type == INDIMQ_PUBREC && p->reason < 0x80) {
            /* unknown id: still answer so the server can finish */
            bool known = false;
            FOR_RECS(c, r) { if (r->pkid == p->pkid && r->state == R_RELEASED) known = true; }
            if (!known) send_ack(c, INDIMQ_PUBREL, p->pkid);
        }
        reclaim(c);
        pump(c);
        break;
    }
    case INDIMQ_SUBACK:
    case INDIMQ_UNSUBACK:
        for (size_t i = 0; i < c->o.max_subscriptions; i++) {
            sub_t *s = &c->subs[i];
            if (s->state == S_FREE || s->pkid != p->pkid) continue;
            uint8_t code = p->code_count ? p->codes[0] : (p->type == INDIMQ_SUBACK ? 0x80 : 0);
            uint32_t tok = s->token;
            s->pkid = 0;
            s->token = 0;
            if (p->type == INDIMQ_UNSUBACK) {
                free_sub(s);
                bool bad = code >= 0x80 && code != 0x11;
                if (bad) c->last_reason = code;
                complete(c, tok, bad ? INDIMQ_ERR_REJECTED : INDIMQ_OK);
            } else if (code < 0x80) {
                s->state = S_ACTIVE;
                complete(c, tok, INDIMQ_OK);
            } else {
                c->last_reason = code;
                free_sub(s);
                complete(c, tok, INDIMQ_ERR_REJECTED);
            }
            break;
        }
        break;
    case INDIMQ_PINGRESP:
        c->ping_sent = 0;
        break;
    case INDIMQ_DISCONNECT:
        lost(c, INDIMQ_ERR_IO, p->reason);
        break;
    default:
        lost(c, INDIMQ_ERR_PROTOCOL, 0);
        break;
    }
}

/* Decode and handle every complete packet in rx. */
static void process_rx(indimq_client *c) {
    size_t off = 0;
    while (c->conn && off < c->rx_len) {
        indimq_packet p;
        size_t used = 0;
        int rc = indimq_decode(c->rx + off, c->rx_len - off, c->o.version, c->rx_cap, &p, &used);
        if (rc == INDIMQ_INCOMPLETE) break;
        if (rc < 0) {
            lost(c, INDIMQ_ERR_PROTOCOL, 0);
            return;
        }
        handle(c, &p);
        off += used;
    }
    if (!c->conn) return;
    if (off) {
        memmove(c->rx, c->rx + off, c->rx_len - off);
        c->rx_len -= off;
    }
    if (c->rx_len == c->rx_cap) lost(c, INDIMQ_ERR_PROTOCOL, 0); /* packet bigger than max_packet_size */
}

/* ---------------------------------------------------------------- connection */

static void fail_all(indimq_client *c, int err) {
    FOR_RECS(c, r) {
        if (r->state != R_DONE) {
            r->state = R_DONE;
            complete(c, r->token, err);
        }
    }
    c->ob_head = c->ob_tail = 0;
    c->inflight = 0;
    for (size_t i = 0; i < c->o.max_subscriptions; i++) {
        if (c->subs[i].state != S_FREE) {
            uint32_t t = c->subs[i].token;
            free_sub(&c->subs[i]);
            complete(c, t, err);
        }
    }
}

static void close_for_good(indimq_client *c, int err) {
    if (c->closed) return;
    if (c->conn) {
        c->net->close(c->conn);
        c->conn = NULL;
    }
    c->online = false;
    c->closed = true;
    fail_all(c, err);
    indimq_event e = {INDIMQ_EV_CLOSED, false, err, 0, 0, 0};
    emit(c, &e);
    indimq_lock_notify(c->lock);
}

/* DISCONNECT (so the server drops the will), then close. */
static void finish_close(indimq_client *c) {
    if (c->conn && !c->broken) {
        uint8_t b[4];
        int n = indimq_encode_disconnect(b, sizeof b, c->o.version, 0);
        if (n > 0) c->net->write(c->conn, b, (size_t)n, 2000);
    }
    close_for_good(c, INDIMQ_ERR_CLOSED);
}

static uint32_t backoff(indimq_client *c) {
    uint64_t d = c->o.reconnect_min_ms ? c->o.reconnect_min_ms : 1;
    for (uint32_t i = 0; i < c->attempt && d < c->o.reconnect_max_ms; i++) d *= 2;
    if (d > c->o.reconnect_max_ms) d = c->o.reconnect_max_ms;
    return (uint32_t)(d / 2 + indimq_random() % (d / 2 + 1)); /* jitter */
}

static void schedule_retry(indimq_client *c) {
    if (!c->o.reconnect) {
        close_for_good(c, INDIMQ_ERR_NOT_CONNECTED);
        return;
    }
    uint32_t d = backoff(c);
    c->attempt++;
    c->next_attempt = indimq_now_ms() + d;
    indimq_event e = {INDIMQ_EV_RECONNECTING, false, 0, 0, c->attempt, d};
    emit(c, &e);
}

static void lost(indimq_client *c, int err, uint8_t reason) {
    if (!c->conn) return;
    c->net->close(c->conn);
    c->conn = NULL;
    c->online = false;
    c->broken = false;
    c->rx_len = 0;
    for (size_t i = 0; i < c->o.max_subscriptions; i++) c->subs[i].pkid = 0;
    indimq_event e = {INDIMQ_EV_DISCONNECTED, false, err, reason, 0, 0};
    emit(c, &e);
    if (!c->closing && !c->closed) schedule_retry(c);
}

static void on_connected(indimq_client *c, bool session_present) {
    c->online = true;
    c->broken = false;
    c->attempt = 0;
    c->ping_sent = 0;
    c->last_ping = indimq_now_ms();
    c->connected_once = true;
    if (session_present) {
        /* Resend in the original order (the outbox is in send order). */
        FOR_RECS(c, r) {
            if (r->state == R_SENT) {
                REC_DATA(r)[0] |= 0x08; /* DUP */
                send_raw(c, REC_DATA(r), r->len);
            } else if (r->state == R_RELEASED) {
                send_ack(c, INDIMQ_PUBREL, r->pkid);
            }
        }
    } else {
        memset(c->in_qos2, 0, sizeof(uint16_t) * c->o.receive_maximum);
        FOR_RECS(c, r) {
            if (r->state == R_SENT) {
                r->state = R_QUEUED;
                REC_DATA(r)[0] &= (uint8_t)~0x08;
            } else if (r->state == R_RELEASED) {
                r->state = R_DONE; /* the server already has it */
                complete(c, r->token, INDIMQ_OK);
            }
        }
        c->inflight = 0;
        reclaim(c);
    }
    for (size_t i = 0; i < c->o.max_subscriptions; i++) {
        sub_t *s = &c->subs[i];
        if (s->state == S_FREE) continue;
        if (s->state == S_UNSUB && !session_present) {
            uint32_t t = s->token;
            free_sub(s);
            complete(c, t, INDIMQ_OK);
        } else if (s->state == S_PENDING || s->state == S_UNSUB || !session_present) {
            send_subscribe(c, s);
        }
    }
    indimq_event e = {INDIMQ_EV_CONNECTED, session_present, 0, 0, 0, 0};
    emit(c, &e);
    pump(c);
}

/* Build CONNECT into a fresh buffer. */
static uint8_t *build_connect(indimq_client *c, size_t *len) {
    indimq_props props;
    if (c->o.connect_props) props = *c->o.connect_props;
    else memset(&props, 0, sizeof props);
    if (c->o.version == INDIMQ_V5) {
        if (c->o.session_expiry && !INDIMQ_PROP_HAS(&props, INDIMQ_P_SESSION_EXPIRY)) {
            props.session_expiry = c->o.session_expiry;
            INDIMQ_PROP_SET(&props, INDIMQ_P_SESSION_EXPIRY);
        }
        props.receive_maximum = c->o.receive_maximum;
        INDIMQ_PROP_SET(&props, INDIMQ_P_RECEIVE_MAXIMUM);
        props.maximum_packet_size = (uint32_t)c->o.max_packet_size;
        INDIMQ_PROP_SET(&props, INDIMQ_P_MAXIMUM_PACKET_SIZE);
        if (!INDIMQ_PROP_HAS(&props, INDIMQ_P_REQUEST_RESPONSE_INFO)) {
            props.request_response_info = 1;
            INDIMQ_PROP_SET(&props, INDIMQ_P_REQUEST_RESPONSE_INFO);
        }
    }
    indimq_will will;
    bool has_will = false;
    if (c->o.will_cb) {
        memset(&will, 0, sizeof will);
        bool was = c->in_callback;
        c->in_callback = true;
        has_will = c->o.will_cb(c, &will, c->o.user);
        c->in_callback = was;
    } else if (c->o.will) {
        will = *c->o.will;
        has_will = true;
    }
    indimq_connect_packet cn;
    memset(&cn, 0, sizeof cn);
    cn.version = c->o.version;
    cn.client_id = indimq_str(c->client_id);
    cn.keep_alive = c->o.keep_alive;
    cn.clean_start = c->o.clean_start;
    cn.has_username = c->username != NULL;
    cn.username = indimq_str(c->username);
    cn.has_password = c->password != NULL;
    cn.password = (indimq_bytes){c->password, c->o.password_len};
    if (has_will) {
        cn.has_will = true;
        cn.will_topic = indimq_str(will.topic);
        cn.will_payload = (indimq_bytes){will.payload, will.len};
        cn.will_qos = will.qos;
        cn.will_retain = will.retain;
        cn.will_props = will.props;
    }
    cn.props = &props;
    for (size_t cap = 1024; cap <= (1u << 26); cap *= 4) {
        uint8_t *buf = INDIMQ_MALLOC(cap);
        if (!buf) return NULL;
        int n = indimq_encode_connect(buf, cap, &cn);
        if (n > 0) {
            *len = (size_t)n;
            return buf;
        }
        INDIMQ_FREE(buf);
        if (n != INDIMQ_ERR_NOMEM) return NULL;
    }
    return NULL;
}

/* One connection attempt. Called with the lock held; releases it during network I/O. */
static int do_connect(indimq_client *c) {
    size_t clen = 0;
    uint8_t *cbuf = build_connect(c, &clen);
    if (!cbuf) return INDIMQ_ERR_INVALID;
    uint8_t version = c->o.version;
    uint32_t timeout = c->o.connect_timeout_ms;
    indimq_lock_release(c->lock);

    void *conn = NULL;
    uint64_t deadline = indimq_now_ms() + timeout;
    int rc = c->net->open(c->net->ctx, &c->ep, &c->o.tls, timeout, &conn);
    if (rc == INDIMQ_OK) rc = c->net->write(conn, cbuf, clen, timeout) < 0 ? INDIMQ_ERR_IO : INDIMQ_OK;
    INDIMQ_FREE(cbuf);
    size_t got = 0;
    indimq_packet p;
    size_t used = 0;
    while (rc == INDIMQ_OK) {
        int d = indimq_decode(c->rx, got, version, c->rx_cap, &p, &used);
        if (d == INDIMQ_OK) break;
        if (d < 0) { rc = d; break; }
        uint64_t now = indimq_now_ms();
        if (now >= deadline) { rc = INDIMQ_ERR_TIMEOUT; break; }
        int w = c->net->wait(conn, (uint32_t)(deadline - now));
        if (w < 0) { rc = INDIMQ_ERR_IO; break; }
        if (w == 0) continue;
        int n = c->net->read(conn, c->rx + got, c->rx_cap - got);
        if (n < 0) { rc = INDIMQ_ERR_IO; break; }
        got += (size_t)n;
        if (got == c->rx_cap) { rc = INDIMQ_ERR_PROTOCOL; break; }
    }
    indimq_lock_acquire(c->lock);
    if (rc == INDIMQ_OK && p.type != INDIMQ_CONNACK) rc = p.type == INDIMQ_AUTH ? INDIMQ_ERR_UNSUPPORTED : INDIMQ_ERR_PROTOCOL;
    if (rc == INDIMQ_OK && p.reason) {
        c->last_reason = p.reason;
        rc = INDIMQ_ERR_REFUSED;
    }
    if (rc == INDIMQ_OK && (c->closing || c->closed)) rc = INDIMQ_ERR_CLOSED;
    if (rc != INDIMQ_OK) {
        if (conn) c->net->close(conn);
        return rc;
    }
    /* Server settings, copied out of rx before it is reused. */
    c->server_recv_max = 65535;
    c->server_max_qos = 2;
    c->keep_alive = c->o.keep_alive;
    if (p.has_props) {
        const indimq_props *pp = &p.props;
        if (INDIMQ_PROP_HAS(pp, INDIMQ_P_RECEIVE_MAXIMUM)) c->server_recv_max = pp->receive_maximum;
        if (INDIMQ_PROP_HAS(pp, INDIMQ_P_MAXIMUM_QOS)) c->server_max_qos = pp->maximum_qos;
        if (INDIMQ_PROP_HAS(pp, INDIMQ_P_SERVER_KEEP_ALIVE)) c->keep_alive = pp->server_keep_alive;
        if (INDIMQ_PROP_HAS(pp, INDIMQ_P_ASSIGNED_CLIENT_ID)) {
            char *id = INDIMQ_MALLOC(pp->assigned_client_id.len + 1);
            if (id) {
                memcpy(id, pp->assigned_client_id.data, pp->assigned_client_id.len);
                id[pp->assigned_client_id.len] = 0;
                INDIMQ_FREE(c->client_id);
                c->client_id = id;
            }
        }
        if (INDIMQ_PROP_HAS(pp, INDIMQ_P_RESPONSE_INFO)) {
            char *ri = INDIMQ_MALLOC(pp->response_info.len + 1);
            if (ri) {
                memcpy(ri, pp->response_info.data, pp->response_info.len);
                ri[pp->response_info.len] = 0;
                INDIMQ_FREE(c->response_info);
                c->response_info = ri;
            }
        }
    }
    bool sp = p.session_present;
    memmove(c->rx, c->rx + used, got - used);
    c->rx_len = got - used;
    c->conn = conn;
    on_connected(c, sp);
    process_rx(c);
    return INDIMQ_OK;
}

/* ---------------------------------------------------------------- lifecycle */

int indimq_client_create(indimq_client **out, const indimq_options *o) {
    if (!out || !o || (o->version != INDIMQ_V5 && o->version != INDIMQ_V311)) return INDIMQ_ERR_INVALID;
    if (o->max_packet_size < 64 || o->outbox_size < 256 || !o->max_subscriptions || !o->receive_maximum) return INDIMQ_ERR_INVALID;
    indimq_client *c = INDIMQ_MALLOC(sizeof *c);
    if (!c) return INDIMQ_ERR_NOMEM;
    memset(c, 0, sizeof *c);
    atomic_init(&c->paused, false);
    c->o = *o;
    int rc = indimq_endpoint_parse(o->url, &c->ep);
    if (rc) {
        INDIMQ_FREE(c);
        return rc;
    }
    c->net = o->net ? o->net : indimq_net_default();
    c->client_id = dupstr(o->client_id ? o->client_id : "");
    c->username = dupstr(o->username);
    if (o->password) {
        c->password = INDIMQ_MALLOC(o->password_len ? o->password_len : 1);
        if (c->password && o->password_len) memcpy(c->password, o->password, o->password_len);
    }
    c->rx_cap = o->max_packet_size;
    c->rx = INDIMQ_MALLOC(c->rx_cap);
    c->ob_cap = o->outbox_size;
    c->ob = INDIMQ_MALLOC(c->ob_cap);
    c->subs = INDIMQ_MALLOC(sizeof(sub_t) * o->max_subscriptions);
    c->in_qos2 = INDIMQ_MALLOC(sizeof(uint16_t) * o->receive_maximum);
    c->lock = indimq_lock_new();
    if (!c->net || !c->client_id || !c->rx || !c->ob || !c->subs || !c->in_qos2 || !c->lock || (o->username && !c->username) ||
        (o->password && !c->password)) {
        c->o.max_subscriptions = c->subs ? o->max_subscriptions : 0;
        if (c->subs) memset(c->subs, 0, sizeof(sub_t) * o->max_subscriptions);
        indimq_client_destroy(c);
        return c->net ? INDIMQ_ERR_NOMEM : INDIMQ_ERR_UNSUPPORTED;
    }
    memset(c->subs, 0, sizeof(sub_t) * o->max_subscriptions);
    memset(c->in_qos2, 0, sizeof(uint16_t) * o->receive_maximum);
    c->server_recv_max = 65535;
    c->server_max_qos = 2;
    c->corr_counter = ((uint64_t)indimq_random() << 32) | indimq_random();
    *out = c;
    return INDIMQ_OK;
}

static void stop_thread(indimq_client *c) {
    if (!c->thread) return;
    void *t = c->thread;
    c->thread = NULL;
    indimq_lock_notify(c->lock);
    indimq_lock_release(c->lock);
    indimq_thread_join(t);
    indimq_lock_acquire(c->lock);
    c->thread_running = false;
}

void indimq_client_destroy(indimq_client *c) {
    if (!c) return;
    if (c->lock) {
        indimq_lock_acquire(c->lock);
        c->closing = true;
        stop_thread(c);
        finish_close(c);
        indimq_lock_release(c->lock);
    }
    for (size_t i = 0; i < c->o.max_subscriptions && c->subs; i++) INDIMQ_FREE(c->subs[i].filter);
    for (int i = 0; i < MAX_REQ; i++) indimq_reply_free(&c->reqs[i].reply);
    INDIMQ_FREE(c->subs);
    INDIMQ_FREE(c->in_qos2);
    INDIMQ_FREE(c->rx);
    INDIMQ_FREE(c->ob);
    INDIMQ_FREE(c->client_id);
    INDIMQ_FREE(c->username);
    INDIMQ_FREE(c->password);
    INDIMQ_FREE(c->response_info);
    if (c->lock) indimq_lock_free(c->lock);
    INDIMQ_FREE(c);
}

int indimq_connect(indimq_client *c) {
    indimq_lock_acquire(c->lock);
    int rc;
    if (c->closed) rc = INDIMQ_ERR_CLOSED;
    else if (c->thread_running || c->conn) rc = INDIMQ_ERR_INVALID;
    else rc = do_connect(c);
    indimq_lock_release(c->lock);
    return rc;
}

int indimq_poll(indimq_client *c, uint32_t timeout_ms) {
    indimq_lock_acquire(c->lock);
    if (c->closed) {
        indimq_lock_release(c->lock);
        return INDIMQ_ERR_CLOSED;
    }
    if (c->closing) {
        finish_close(c);
        indimq_lock_release(c->lock);
        return INDIMQ_ERR_CLOSED;
    }
    uint64_t now = indimq_now_ms();
    if (!c->conn) {
        if (now >= c->next_attempt) {
            int rc = do_connect(c);
            if (rc != INDIMQ_OK && !c->closed && !c->closing) {
                if (rc == INDIMQ_ERR_REFUSED || rc == INDIMQ_ERR_IO || rc == INDIMQ_ERR_TIMEOUT || rc == INDIMQ_ERR_TLS ||
                    rc == INDIMQ_ERR_PROTOCOL)
                    schedule_retry(c);
                else
                    close_for_good(c, rc);
            }
        } else {
            uint64_t wait = c->next_attempt - now;
            indimq_lock_wait(c->lock, (uint32_t)(wait < timeout_ms ? wait : timeout_ms));
        }
        indimq_lock_release(c->lock);
        return c->closed ? INDIMQ_ERR_CLOSED : INDIMQ_OK;
    }

    pump(c);
    bool paused = atomic_load(&c->paused);
    if (c->was_paused && !paused) c->ping_sent = 0; /* replies to pings sent while paused may be overdue */
    c->was_paused = paused;
    /* Wait for data, but not past the next keep-alive action. */
    uint32_t wait = timeout_ms;
    if (c->keep_alive) {
        uint64_t every = (uint64_t)c->keep_alive * 750;
        uint64_t due = c->ping_sent && !paused ? c->ping_sent + (uint64_t)c->keep_alive * 1000 : c->last_ping + every;
        uint64_t until = due > now ? due - now : 0;
        if (until < wait) wait = (uint32_t)until;
    }
    void *conn = c->conn;
    int w = 0;
    if (paused) {
        indimq_lock_wait(c->lock, wait < 50 ? wait : 50); /* re-checks the flag at least every 50 ms */
    } else if (!c->broken) {
        indimq_lock_release(c->lock);
        w = c->net->wait(conn, wait);
        indimq_lock_acquire(c->lock);
    }
    if (c->conn == conn && w < 0) lost(c, INDIMQ_ERR_IO, 0);
    if (c->conn == conn && w > 0) {
        for (;;) {
            int n = c->net->read(conn, c->rx + c->rx_len, c->rx_cap - c->rx_len);
            if (n < 0) {
                lost(c, INDIMQ_ERR_IO, 0);
                break;
            }
            if (n == 0) break;
            c->rx_len += (size_t)n;
            process_rx(c);
            if (c->conn != conn) break;
        }
    }
    if (c->conn == conn && c->keep_alive) {
        now = indimq_now_ms();
        /* While paused we do not read, so a missing PINGRESP proves nothing: keep pinging. */
        if (!paused && c->ping_sent && now - c->ping_sent >= (uint64_t)c->keep_alive * 1000) {
            lost(c, INDIMQ_ERR_TIMEOUT, 0);
        } else if ((!c->ping_sent || paused) && now - c->last_ping >= (uint64_t)c->keep_alive * 750) {
            uint8_t b[2];
            indimq_encode_pingreq(b, sizeof b);
            c->ping_sent = c->last_ping = now;
            send_raw(c, b, 2);
        }
    }
    if (c->conn == conn && c->broken) lost(c, INDIMQ_ERR_IO, 0);
    if (c->conn) pump(c);
    int rc = c->closed ? INDIMQ_ERR_CLOSED : INDIMQ_OK;
    indimq_lock_release(c->lock);
    return rc;
}

static void run_thread(void *arg) {
    indimq_client *c = arg;
    for (;;) {
        indimq_lock_acquire(c->lock);
        bool stop = !c->thread;
        indimq_lock_release(c->lock);
        if (stop) return;
        if (indimq_poll(c, 200) == INDIMQ_ERR_CLOSED) {
            indimq_lock_acquire(c->lock);
            c->thread_running = false;
            indimq_lock_notify(c->lock);
            indimq_lock_release(c->lock);
            return;
        }
    }
}

int indimq_start(indimq_client *c) {
    indimq_lock_acquire(c->lock);
    int rc = INDIMQ_OK;
    if (c->closed) rc = INDIMQ_ERR_CLOSED;
    else if (c->thread) rc = INDIMQ_ERR_INVALID;
    else {
        c->thread_running = true;
        rc = indimq_thread_start(&c->thread, run_thread, c);
        if (rc) {
            c->thread = NULL;
            c->thread_running = false;
        }
    }
    indimq_lock_release(c->lock);
    return rc;
}

int indimq_disconnect(indimq_client *c) {
    indimq_lock_acquire(c->lock);
    if (c->in_callback) {
        c->closing = true; /* finished by the loop */
        indimq_lock_release(c->lock);
        return INDIMQ_OK;
    }
    c->closing = true;
    indimq_lock_notify(c->lock);
    if (c->thread) {
        while (c->thread_running) indimq_lock_wait(c->lock, 100);
        void *t = c->thread;
        c->thread = NULL;
        indimq_lock_release(c->lock);
        indimq_thread_join(t);
        return INDIMQ_OK;
    }
    indimq_lock_release(c->lock);
    indimq_poll(c, 0); /* sends DISCONNECT and closes */
    return INDIMQ_OK;
}

bool indimq_is_connected(indimq_client *c) {
    indimq_lock_acquire(c->lock);
    bool on = c->online;
    indimq_lock_release(c->lock);
    return on;
}

const char *indimq_client_id(indimq_client *c) { return c->client_id; }
indimq_lock *indimq__client_lock(indimq_client *c) { return c->lock; }
uint8_t indimq_last_reason(indimq_client *c) { return c->last_reason; }

/* ---------------------------------------------------------------- operations */

int indimq_publish(indimq_client *c, const char *topic, const void *payload, size_t len, uint8_t qos, bool retain,
                   const indimq_props *props, uint32_t *token) {
    if (!topic) return INDIMQ_ERR_INVALID_TOPIC;
    indimq_lock_acquire(c->lock);
    uint32_t t = new_token(c);
    int rc = enqueue_publish(c, indimq_str(topic), payload, len, qos, retain, c->o.version == INDIMQ_V5 ? props : NULL, t);
    indimq_lock_release(c->lock);
    if (token) *token = rc == INDIMQ_OK ? t : 0;
    return rc;
}

int indimq_subscribe(indimq_client *c, const char *filter, uint8_t options, indimq_message_cb cb, void *user, uint32_t *token) {
    if (!filter || !indimq_filter_valid(indimq_str(filter))) return INDIMQ_ERR_INVALID_TOPIC;
    if ((options & 3) > 2) return INDIMQ_ERR_INVALID;
    indimq_lock_acquire(c->lock);
    int rc = INDIMQ_OK;
    uint32_t t = 0;
    if (c->closed || c->closing) rc = INDIMQ_ERR_CLOSED;
    sub_t *s = NULL;
    for (size_t i = 0; rc == INDIMQ_OK && i < c->o.max_subscriptions; i++) {
        if (c->subs[i].state == S_FREE) {
            s = &c->subs[i];
            break;
        }
    }
    if (rc == INDIMQ_OK && !s) rc = INDIMQ_ERR_NOMEM;
    if (rc == INDIMQ_OK) {
        s->filter = dupstr(filter);
        if (!s->filter) rc = INDIMQ_ERR_NOMEM;
    }
    if (rc == INDIMQ_OK) {
        t = new_token(c);
        s->flen = strlen(filter);
        s->options = options;
        s->state = S_PENDING;
        s->cb = cb;
        s->user = user;
        s->token = t;
        if (c->online) send_subscribe(c, s);
    }
    indimq_lock_release(c->lock);
    if (token) *token = t;
    return rc;
}

int indimq_unsubscribe(indimq_client *c, const char *filter, uint32_t *token) {
    if (!filter) return INDIMQ_ERR_INVALID_TOPIC;
    indimq_lock_acquire(c->lock);
    uint32_t t = new_token(c);
    size_t fl = strlen(filter);
    int found = 0;
    for (size_t i = 0; i < c->o.max_subscriptions; i++) {
        sub_t *s = &c->subs[i];
        if (s->state == S_FREE || s->flen != fl || memcmp(s->filter, filter, fl) != 0) continue;
        if (found++) { /* duplicates: drop silently */
            free_sub(s);
            continue;
        }
        if (s->state == S_PENDING && !s->pkid && !c->connected_once) {
            free_sub(s);
            complete(c, t, INDIMQ_OK);
            continue;
        }
        if (s->token) complete(c, s->token, INDIMQ_ERR_CLOSED);
        s->state = S_UNSUB;
        s->token = t;
        s->cb = NULL;
        if (c->online) send_subscribe(c, s);
    }
    if (!found) complete(c, t, INDIMQ_OK);
    indimq_lock_release(c->lock);
    if (token) *token = t;
    return INDIMQ_OK;
}

/* Wait until `done(c, arg)` or the timeout; with or without a background thread. */
static int wait_until(indimq_client *c, bool (*done)(indimq_client *, void *), void *arg, uint32_t timeout_ms) {
    uint64_t deadline = indimq_now_ms() + timeout_ms;
    indimq_lock_acquire(c->lock);
    if (c->in_callback) {
        indimq_lock_release(c->lock);
        return INDIMQ_ERR_INVALID; /* would deadlock: the loop is busy running this callback */
    }
    for (;;) {
        if (done(c, arg)) {
            indimq_lock_release(c->lock);
            return INDIMQ_OK;
        }
        if (c->closed) {
            indimq_lock_release(c->lock);
            return INDIMQ_ERR_CLOSED;
        }
        uint64_t now = indimq_now_ms();
        if (now >= deadline) {
            indimq_lock_release(c->lock);
            return INDIMQ_ERR_TIMEOUT;
        }
        uint32_t left = (uint32_t)(deadline - now);
        if (c->thread_running) {
            indimq_lock_wait(c->lock, left < 200 ? left : 200);
        } else {
            indimq_lock_release(c->lock);
            indimq_poll(c, left < 100 ? left : 100);
            indimq_lock_acquire(c->lock);
        }
    }
}

typedef struct {
    uint32_t token;
    int result;
} wait_arg;

static bool token_done(indimq_client *c, void *a) {
    wait_arg *w = a;
    return find_done(c, w->token, &w->result);
}

int indimq_wait(indimq_client *c, uint32_t token, uint32_t timeout_ms) {
    if (!token) return INDIMQ_ERR_INVALID;
    wait_arg w = {token, INDIMQ_OK};
    int rc = wait_until(c, token_done, &w, timeout_ms);
    return rc == INDIMQ_OK ? w.result : rc;
}

static bool req_done(indimq_client *c, void *a) {
    (void)c;
    return ((req_t *)a)->done;
}

void indimq_reply_free(indimq_reply *r) {
    if (!r) return;
    INDIMQ_FREE(r->topic);
    INDIMQ_FREE(r->payload);
    memset(r, 0, sizeof *r);
}

int indimq_request(indimq_client *c, const char *topic, const void *payload, size_t len, uint32_t timeout_ms, indimq_reply *reply) {
    if (c->o.version != INDIMQ_V5) return INDIMQ_ERR_UNSUPPORTED;
    if (!reply) return INDIMQ_ERR_INVALID;
    memset(reply, 0, sizeof *reply);
    indimq_lock_acquire(c->lock);
    if (!c->reply_ready) {
        const char *prefix = c->response_info && *c->response_info ? c->response_info : "reply";
        size_t pl = strlen(prefix);
        while (pl && prefix[pl - 1] == '/') pl--;
        snprintf(c->reply_topic, sizeof c->reply_topic, "%.*s/%s/%08x", (int)pl, prefix, c->client_id, indimq_random());
        if (!indimq_topic_valid(indimq_str(c->reply_topic)))
            snprintf(c->reply_topic, sizeof c->reply_topic, "reply/%08x%08x", indimq_random(), indimq_random());
        uint32_t tok = 0;
        int rc = indimq_subscribe(c, c->reply_topic, 1, reply_sink, NULL, &tok);
        indimq_lock_release(c->lock);
        if (rc == INDIMQ_OK) rc = indimq_wait(c, tok, timeout_ms);
        if (rc != INDIMQ_OK) return rc;
        indimq_lock_acquire(c->lock);
        c->reply_ready = true;
    }
    req_t *q = NULL;
    for (int i = 0; i < MAX_REQ; i++) {
        if (!c->reqs[i].used) {
            q = &c->reqs[i];
            break;
        }
    }
    if (!q) {
        indimq_lock_release(c->lock);
        return INDIMQ_ERR_NOMEM;
    }
    memset(q, 0, sizeof *q);
    q->used = true;
    uint64_t n = ++c->corr_counter;
    uint32_t r1 = indimq_random(), r2 = indimq_random();
    memcpy(q->corr, &n, 8);
    memcpy(q->corr + 8, &r1, 4);
    memcpy(q->corr + 12, &r2, 4);
    indimq_props props;
    memset(&props, 0, sizeof props);
    props.response_topic = indimq_str(c->reply_topic);
    INDIMQ_PROP_SET(&props, INDIMQ_P_RESPONSE_TOPIC);
    props.correlation_data = (indimq_bytes){q->corr, 16};
    INDIMQ_PROP_SET(&props, INDIMQ_P_CORRELATION_DATA);
    uint32_t tok = new_token(c);
    int rc = enqueue_publish(c, indimq_str(topic), payload, len, 1, false, &props, tok);
    indimq_lock_release(c->lock);
    if (rc == INDIMQ_OK) rc = wait_until(c, req_done, q, timeout_ms);
    indimq_lock_acquire(c->lock);
    if (rc == INDIMQ_OK) {
        *reply = q->reply;
        memset(&q->reply, 0, sizeof q->reply);
    } else {
        indimq_reply_free(&q->reply);
    }
    q->used = false;
    indimq_lock_release(c->lock);
    return rc;
}

int indimq_respond(indimq_client *c, const indimq_message *req, const void *payload, size_t len, uint8_t qos) {
    if (!req || !req->props || !INDIMQ_PROP_HAS(req->props, INDIMQ_P_RESPONSE_TOPIC)) return INDIMQ_ERR_UNSUPPORTED;
    indimq_props props;
    memset(&props, 0, sizeof props);
    if (INDIMQ_PROP_HAS(req->props, INDIMQ_P_CORRELATION_DATA)) {
        props.correlation_data = req->props->correlation_data;
        INDIMQ_PROP_SET(&props, INDIMQ_P_CORRELATION_DATA);
    }
    indimq_lock_acquire(c->lock);
    int rc = enqueue_publish(c, req->props->response_topic, payload, len, qos, false, &props, 0);
    indimq_lock_release(c->lock);
    return rc;
}
