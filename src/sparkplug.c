/* Sparkplug B payload codec (hand-written protobuf) and edge node. */
#include "indimq/sparkplug.h"

#include <stdio.h>
#include <string.h>
#include <time.h>

#include "internal.h"

uint64_t indimq_sp_now_ms(void) {
    struct timespec ts;
    timespec_get(&ts, TIME_UTC);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

/* ---------------------------------------------------------------- constructors */

static indimq_sp_metric base(const char *name, uint32_t dt) {
    indimq_sp_metric m;
    memset(&m, 0, sizeof m);
    m.name = indimq_str(name);
    m.datatype = dt;
    return m;
}

indimq_sp_metric indimq_sp_int(const char *name, uint32_t dt, int64_t v) {
    indimq_sp_metric m = base(name, dt);
    m.v.i = v;
    return m;
}
indimq_sp_metric indimq_sp_uint(const char *name, uint32_t dt, uint64_t v) {
    indimq_sp_metric m = base(name, dt);
    m.v.u = v;
    return m;
}
indimq_sp_metric indimq_sp_float(const char *name, float v) {
    indimq_sp_metric m = base(name, INDIMQ_SP_FLOAT);
    m.v.f = v;
    return m;
}
indimq_sp_metric indimq_sp_double(const char *name, double v) {
    indimq_sp_metric m = base(name, INDIMQ_SP_DOUBLE);
    m.v.d = v;
    return m;
}
indimq_sp_metric indimq_sp_bool(const char *name, bool v) {
    indimq_sp_metric m = base(name, INDIMQ_SP_BOOLEAN);
    m.v.b = v;
    return m;
}
indimq_sp_metric indimq_sp_string(const char *name, const char *v) {
    indimq_sp_metric m = base(name, INDIMQ_SP_STRING);
    m.v.s = indimq_str(v);
    return m;
}
indimq_sp_metric indimq_sp_bytes(const char *name, const void *data, size_t len) {
    indimq_sp_metric m = base(name, INDIMQ_SP_BYTES);
    m.v.s.data = data;
    m.v.s.len = len;
    return m;
}

/* ---------------------------------------------------------------- protobuf writer */

typedef struct {
    uint8_t *b;
    size_t cap, len;
    bool over;
} pw;

static void pw_put(pw *w, const void *p, size_t n) {
    if (w->over || n > w->cap - w->len) {
        w->over = true;
        return;
    }
    if (n) memcpy(w->b + w->len, p, n);
    w->len += n;
}
static void pw_var(pw *w, uint64_t v) {
    uint8_t t[10];
    size_t n = 0;
    do {
        t[n] = (uint8_t)(v & 0x7F);
        v >>= 7;
        if (v) t[n] |= 0x80;
        n++;
    } while (v);
    pw_put(w, t, n);
}
static void pw_key(pw *w, uint32_t field, uint32_t wt) { pw_var(w, ((uint64_t)field << 3) | wt); }
static void pw_lenfield(pw *w, uint32_t field, const void *p, size_t n) {
    pw_key(w, field, 2);
    pw_var(w, n);
    pw_put(w, p, n);
}
static void pw_fixed(pw *w, const void *le, size_t n) {
    /* protobuf fixed32/64 are little endian */
    uint8_t t[8];
    const uint8_t *s = le;
    uint16_t probe = 1;
    bool little = *(uint8_t *)&probe == 1;
    for (size_t i = 0; i < n; i++) t[i] = little ? s[i] : s[n - 1 - i];
    pw_put(w, t, n);
}

static int64_t sign_extend(uint64_t v, int bits) {
    uint64_t m = (uint64_t)1 << (bits - 1);
    v &= bits == 64 ? ~(uint64_t)0 : (((uint64_t)1 << bits) - 1);
    return (int64_t)((v ^ m) - m);
}

/* One Metric message body. */
static void encode_metric_body(pw *w, const indimq_sp_metric *m, uint64_t now) {
    if (m->name.len) pw_lenfield(w, 1, m->name.data, m->name.len);
    if (m->has_alias) {
        pw_key(w, 2, 0);
        pw_var(w, m->alias);
    }
    pw_key(w, 3, 0);
    pw_var(w, m->timestamp ? m->timestamp : now);
    pw_key(w, 4, 0);
    pw_var(w, m->datatype);
    if (m->is_null) {
        pw_key(w, 7, 0);
        pw_var(w, 1);
        return;
    }
    switch (m->datatype) {
    case INDIMQ_SP_INT8: case INDIMQ_SP_INT16: case INDIMQ_SP_INT32:
        pw_key(w, 10, 0);
        pw_var(w, (uint32_t)(int32_t)m->v.i);
        break;
    case INDIMQ_SP_UINT8: case INDIMQ_SP_UINT16: case INDIMQ_SP_UINT32:
        pw_key(w, 10, 0);
        pw_var(w, (uint32_t)m->v.u);
        break;
    case INDIMQ_SP_INT64:
        pw_key(w, 11, 0);
        pw_var(w, (uint64_t)m->v.i);
        break;
    case INDIMQ_SP_UINT64: case INDIMQ_SP_DATETIME:
        pw_key(w, 11, 0);
        pw_var(w, m->v.u);
        break;
    case INDIMQ_SP_FLOAT:
        pw_key(w, 12, 5);
        pw_fixed(w, &m->v.f, 4);
        break;
    case INDIMQ_SP_DOUBLE:
        pw_key(w, 13, 1);
        pw_fixed(w, &m->v.d, 8);
        break;
    case INDIMQ_SP_BOOLEAN:
        pw_key(w, 14, 0);
        pw_var(w, m->v.b ? 1 : 0);
        break;
    case INDIMQ_SP_STRING: case INDIMQ_SP_TEXT: case INDIMQ_SP_UUID:
        pw_lenfield(w, 15, m->v.s.data, m->v.s.len);
        break;
    case INDIMQ_SP_BYTES: case INDIMQ_SP_FILE:
        pw_lenfield(w, 16, m->v.s.data, m->v.s.len);
        break;
    default:
        w->over = true; /* unsupported type: refuse rather than send garbage */
        break;
    }
}

/* Repeated field 2 (metrics). Each body is written after a 5-byte gap that is
 * then shrunk to the real varint length. */
static void encode_metrics(pw *w, const indimq_sp_metric *m, size_t n, uint64_t now) {
    for (size_t i = 0; i < n && !w->over; i++) {
        pw_key(w, 2, 2);
        size_t len_at = w->len;
        static const uint8_t gap[5] = {0};
        pw_put(w, gap, sizeof gap);
        size_t body_at = w->len;
        encode_metric_body(w, &m[i], now);
        if (w->over) return;
        size_t body = w->len - body_at;
        pw lw = {w->b + len_at, 5, 0, false};
        pw_var(&lw, body);
        memmove(w->b + len_at + lw.len, w->b + body_at, body);
        w->len = len_at + lw.len + body;
    }
}

int indimq_sp_encode(uint8_t *buf, size_t cap, uint64_t timestamp, const uint64_t *seq, const indimq_sp_metric *m, size_t n) {
    pw w = {buf, cap, 0, false};
    uint64_t now = timestamp ? timestamp : indimq_sp_now_ms();
    pw_key(&w, 1, 0);
    pw_var(&w, now);
    encode_metrics(&w, m, n, now);
    if (seq) {
        pw_key(&w, 3, 0);
        pw_var(&w, *seq);
    }
    return w.over ? INDIMQ_ERR_NOMEM : (int)w.len;
}

/* ---------------------------------------------------------------- protobuf reader */

typedef struct {
    const uint8_t *p, *end;
    bool bad;
} pr;

static uint64_t pr_var(pr *r) {
    uint64_t v = 0;
    for (int s = 0; s < 70; s += 7) {
        if (r->p >= r->end) {
            r->bad = true;
            return 0;
        }
        uint8_t b = *r->p++;
        v |= (uint64_t)(b & 0x7F) << s;
        if (!(b & 0x80)) return v;
    }
    r->bad = true;
    return 0;
}

static bool pr_field(pr *r, uint32_t *field, uint32_t *wt, uint64_t *v, indimq_bytes *b) {
    if (r->p >= r->end || r->bad) return false;
    uint64_t k = pr_var(r);
    *field = (uint32_t)(k >> 3);
    *wt = (uint32_t)(k & 7);
    switch (*wt) {
    case 0: *v = pr_var(r); break;
    case 1:
    case 5: {
        size_t n = *wt == 1 ? 8 : 4;
        if ((size_t)(r->end - r->p) < n) {
            r->bad = true;
            return false;
        }
        b->data = r->p;
        b->len = n;
        r->p += n;
        break;
    }
    case 2: {
        uint64_t n = pr_var(r);
        if (r->bad || n > (uint64_t)(r->end - r->p)) {
            r->bad = true;
            return false;
        }
        b->data = r->p;
        b->len = (size_t)n;
        r->p += n;
        break;
    }
    default: r->bad = true; return false;
    }
    return !r->bad;
}

static void read_fixed(const uint8_t *src, void *dst, size_t n) {
    uint8_t t[8];
    uint16_t probe = 1;
    bool little = *(uint8_t *)&probe == 1;
    for (size_t i = 0; i < n; i++) t[i] = little ? src[i] : src[n - 1 - i];
    memcpy(dst, t, n);
}

static int decode_metric(indimq_bytes body, indimq_sp_metric *m) {
    memset(m, 0, sizeof *m);
    pr r = {body.data, body.data + body.len, false};
    uint32_t f, wt;
    uint64_t v = 0, intv = 0, longv = 0;
    indimq_bytes b = {NULL, 0}, strv = {NULL, 0};
    int which = 0; /* 10..16 */
    uint8_t fixed[8] = {0};
    while (pr_field(&r, &f, &wt, &v, &b)) {
        switch (f) {
        case 1: m->name = b; break;
        case 2: m->has_alias = true; m->alias = v; break;
        case 3: m->timestamp = v; break;
        case 4: m->datatype = (uint32_t)v; break;
        case 7: m->is_null = v != 0; break;
        case 10: which = 10; intv = v; break;
        case 11: which = 11; longv = v; break;
        case 12: which = 12; memcpy(fixed, b.data, 4); break;
        case 13: which = 13; memcpy(fixed, b.data, 8); break;
        case 14: which = 14; intv = v; break;
        case 15: case 16: which = (int)f; strv = b; break;
        default: break;
        }
    }
    if (r.bad) return INDIMQ_ERR_PROTOCOL;
    switch (which) {
    case 10:
        if (m->datatype == INDIMQ_SP_INT8) m->v.i = sign_extend(intv, 8);
        else if (m->datatype == INDIMQ_SP_INT16) m->v.i = sign_extend(intv, 16);
        else if (m->datatype == INDIMQ_SP_INT32) m->v.i = sign_extend(intv, 32);
        else m->v.u = intv & 0xFFFFFFFFu;
        break;
    case 11:
        if (m->datatype == INDIMQ_SP_INT64) m->v.i = (int64_t)longv;
        else m->v.u = longv;
        break;
    case 12: read_fixed(fixed, &m->v.f, 4); break;
    case 13: read_fixed(fixed, &m->v.d, 8); break;
    case 14: m->v.b = intv != 0; break;
    case 15: case 16: m->v.s = strv; break;
    default: break;
    }
    return INDIMQ_OK;
}

int indimq_sp_decode(const uint8_t *buf, size_t len, indimq_sp_payload *p, indimq_sp_metric *metrics, size_t max_metrics) {
    memset(p, 0, sizeof *p);
    pr r = {buf, buf + len, false};
    uint32_t f, wt;
    uint64_t v = 0;
    indimq_bytes b = {NULL, 0};
    while (pr_field(&r, &f, &wt, &v, &b)) {
        if (f == 1 && wt == 0) p->timestamp = v;
        else if (f == 3 && wt == 0) {
            p->has_seq = true;
            p->seq = v;
        } else if (f == 2 && wt == 2) {
            if (p->metric_count < max_metrics && decode_metric(b, &metrics[p->metric_count])) return INDIMQ_ERR_PROTOCOL;
            p->metric_count++;
        }
    }
    return r.bad ? INDIMQ_ERR_PROTOCOL : INDIMQ_OK;
}

/* ---------------------------------------------------------------- edge node */

#define REBIRTH "Node Control/Rebirth"

typedef struct device {
    char *id;
    uint8_t *metrics; /* encoded repeated field 2 */
    size_t len;
    struct device *next;
} device_t;

struct indimq_sp_node {
    indimq_sp_node_options o;
    indimq_client *c;
    char *group, *node, *client_id;
    char topic[512];
    uint64_t counter, bd_seq;
    uint8_t seq;
    bool born;
    uint8_t *birth; /* encoded NBIRTH metrics (without bdSeq / rebirth) */
    size_t birth_len;
    bool has_birth;
    device_t *devices;
    uint8_t will_buf[64];
    indimq_sp_metric *cmd_metrics;
};

static char *sp_dup(const char *s) {
    size_t n = strlen(s) + 1;
    char *d = INDIMQ_MALLOC(n);
    if (d) memcpy(d, s, n);
    return d;
}

/* Upper bound for one encoded metric. */
static size_t metric_cap(const indimq_sp_metric *m) {
    size_t n = 64 + m->name.len;
    switch (m->datatype) {
    case INDIMQ_SP_STRING: case INDIMQ_SP_TEXT: case INDIMQ_SP_UUID: case INDIMQ_SP_BYTES: case INDIMQ_SP_FILE: n += m->v.s.len; break;
    default: break;
    }
    return n;
}

static const char *topic_of(indimq_sp_node *n, const char *kind, const char *device) {
    if (device) snprintf(n->topic, sizeof n->topic, "spBv1.0/%s/%s/%s/%s", n->group, kind, n->node, device);
    else snprintf(n->topic, sizeof n->topic, "spBv1.0/%s/%s/%s", n->group, kind, n->node);
    return n->topic;
}

static bool valid_id(const char *s) { return s && *s && !strpbrk(s, "/+#"); }

void indimq_sp_node_options_init(indimq_sp_node_options *o) {
    memset(o, 0, sizeof *o);
    indimq_options_init(&o->client);
    o->max_metrics = 64;
}

static bool node_will(indimq_client *c, indimq_will *w, void *user) {
    (void)c;
    indimq_sp_node *n = user;
    n->bd_seq = n->counter++ % 256;
    indimq_sp_metric bd = indimq_sp_int("bdSeq", INDIMQ_SP_INT64, (int64_t)n->bd_seq);
    int len = indimq_sp_encode(n->will_buf, sizeof n->will_buf, 0, NULL, &bd, 1);
    if (len < 0) return false;
    w->topic = topic_of(n, "NDEATH", NULL);
    w->payload = n->will_buf;
    w->len = (size_t)len;
    w->qos = 1;
    w->retain = false;
    return true;
}

/* Publish one Sparkplug message (lock held). `extra` is pre-encoded metrics appended after `m`. */
static int sp_publish(indimq_sp_node *n, const char *kind, const char *device, const indimq_sp_metric *m, size_t count,
                      const uint8_t *extra, size_t extra_len, const uint64_t *seq, uint8_t qos) {
    size_t cap = 256 + extra_len;
    for (size_t i = 0; i < count; i++) cap += metric_cap(&m[i]);
    uint8_t *buf = INDIMQ_MALLOC(cap);
    if (!buf) return INDIMQ_ERR_NOMEM;
    uint64_t now = indimq_sp_now_ms();
    pw w = {buf, cap, 0, false};
    pw_key(&w, 1, 0);
    pw_var(&w, now);
    encode_metrics(&w, m, count, now);
    pw_put(&w, extra, extra_len);
    if (seq) {
        pw_key(&w, 3, 0);
        pw_var(&w, *seq);
    }
    int rc = w.over ? INDIMQ_ERR_NOMEM : indimq_publish(n->c, topic_of(n, kind, device), buf, w.len, qos, false, NULL, NULL);
    INDIMQ_FREE(buf);
    return rc;
}

static int encode_list(const indimq_sp_metric *m, size_t count, uint8_t **out, size_t *len) {
    size_t cap = 64;
    for (size_t i = 0; i < count; i++) cap += metric_cap(&m[i]);
    uint8_t *buf = INDIMQ_MALLOC(cap);
    if (!buf) return INDIMQ_ERR_NOMEM;
    pw w = {buf, cap, 0, false};
    encode_metrics(&w, m, count, indimq_sp_now_ms());
    if (w.over) {
        INDIMQ_FREE(buf);
        return INDIMQ_ERR_INVALID;
    }
    *out = buf;
    *len = w.len;
    return INDIMQ_OK;
}

static int rebirth_locked(indimq_sp_node *n) {
    if (!n->has_birth) return INDIMQ_OK;
    if (!indimq_is_connected(n->c)) return INDIMQ_ERR_NOT_CONNECTED;
    indimq_sp_metric head[2] = {indimq_sp_int("bdSeq", INDIMQ_SP_INT64, (int64_t)n->bd_seq), indimq_sp_bool(REBIRTH, false)};
    uint64_t seq = 0;
    n->seq = 0;
    int rc = sp_publish(n, "NBIRTH", NULL, head, 2, n->birth, n->birth_len, &seq, 0);
    if (rc) return rc;
    n->born = true;
    for (device_t *d = n->devices; d; d = d->next) {
        seq = ++n->seq;
        rc = sp_publish(n, "DBIRTH", d->id, NULL, 0, d->metrics, d->len, &seq, 0);
        if (rc) return rc;
    }
    return INDIMQ_OK;
}

static void node_event(indimq_client *c, const indimq_event *e, void *user) {
    indimq_sp_node *n = user;
    if (e->type == INDIMQ_EV_CONNECTED) rebirth_locked(n);
    else if (e->type == INDIMQ_EV_DISCONNECTED || e->type == INDIMQ_EV_CLOSED) n->born = false;
    if (n->o.client.on_event) n->o.client.on_event(c, e, n->o.client.user);
}

static void node_message(indimq_client *c, const indimq_message *m, void *user) {
    indimq_sp_node *n = user;
    if (n->o.client.on_message) n->o.client.on_message(c, m, n->o.client.user);
}

static void node_complete(indimq_client *c, uint32_t t, int r, void *user) {
    indimq_sp_node *n = user;
    if (n->o.client.on_complete) n->o.client.on_complete(c, t, r, n->o.client.user);
}

static void on_cmd(indimq_client *c, const indimq_message *m, void *user) {
    (void)c;
    indimq_sp_node *n = user;
    /* spBv1.0/<group>/NCMD/<node> or .../DCMD/<node>/<device> */
    char device[256] = {0};
    bool dcmd = false;
    size_t slashes = 0;
    for (size_t i = 0; i < m->topic.len; i++) {
        if (m->topic.data[i] == '/' && ++slashes == 4) {
            size_t dl = m->topic.len - i - 1;
            if (dl >= sizeof device) return;
            memcpy(device, m->topic.data + i + 1, dl);
            dcmd = true;
            break;
        }
    }
    indimq_sp_payload p;
    if (indimq_sp_decode(m->payload.data, m->payload.len, &p, n->cmd_metrics, n->o.max_metrics)) return;
    size_t count = p.metric_count < n->o.max_metrics ? p.metric_count : n->o.max_metrics;
    if (!dcmd) {
        for (size_t i = 0; i < count; i++) {
            const indimq_sp_metric *x = &n->cmd_metrics[i];
            if (x->name.len == strlen(REBIRTH) && !memcmp(x->name.data, REBIRTH, x->name.len) && x->datatype == INDIMQ_SP_BOOLEAN && x->v.b) {
                rebirth_locked(n);
                return;
            }
        }
    }
    if (n->o.on_command) n->o.on_command(n, dcmd ? device : NULL, n->cmd_metrics, count, n->o.user);
}

int indimq_sp_node_create(indimq_sp_node **out, const indimq_sp_node_options *o) {
    if (!out || !o || !valid_id(o->group_id) || !valid_id(o->edge_node_id)) return INDIMQ_ERR_INVALID;
    indimq_sp_node *n = INDIMQ_MALLOC(sizeof *n);
    if (!n) return INDIMQ_ERR_NOMEM;
    memset(n, 0, sizeof *n);
    n->o = *o;
    if (!n->o.max_metrics) n->o.max_metrics = 64;
    n->group = sp_dup(o->group_id);
    n->node = sp_dup(o->edge_node_id);
    n->cmd_metrics = INDIMQ_MALLOC(sizeof(indimq_sp_metric) * n->o.max_metrics);
    char id[300];
    snprintf(id, sizeof id, "%s-%s", o->group_id, o->edge_node_id);
    n->client_id = sp_dup(o->client.client_id && *o->client.client_id ? o->client.client_id : id);
    if (!n->group || !n->node || !n->cmd_metrics || !n->client_id) {
        indimq_sp_node_destroy(n);
        return INDIMQ_ERR_NOMEM;
    }
    indimq_options co = o->client;
    co.client_id = n->client_id;
    co.will = NULL;
    co.will_cb = node_will;
    co.clean_start = true;
    co.queue_when_offline = false;
    co.on_event = node_event;
    co.on_message = node_message;
    co.on_complete = node_complete;
    co.user = n;
    int rc = indimq_client_create(&n->c, &co);
    if (rc) {
        indimq_sp_node_destroy(n);
        return rc;
    }
    *out = n;
    return INDIMQ_OK;
}

int indimq_sp_node_connect(indimq_sp_node *n) {
    int rc = indimq_connect(n->c);
    if (rc) return rc;
    char filter[512];
    snprintf(filter, sizeof filter, "spBv1.0/%s/NCMD/%s", n->group, n->node);
    uint32_t t1 = 0, t2 = 0;
    rc = indimq_subscribe(n->c, filter, 1, on_cmd, n, &t1);
    if (rc) return rc;
    snprintf(filter, sizeof filter, "spBv1.0/%s/DCMD/%s/+", n->group, n->node);
    rc = indimq_subscribe(n->c, filter, 1, on_cmd, n, &t2);
    if (rc) return rc;
    rc = indimq_wait(n->c, t1, 10000);
    return rc ? rc : indimq_wait(n->c, t2, 10000);
}

indimq_client *indimq_sp_node_client(indimq_sp_node *n) { return n->c; }

uint64_t indimq_sp_node_bdseq(indimq_sp_node *n) {
    indimq_lock_acquire(indimq__client_lock(n->c));
    uint64_t v = n->bd_seq;
    indimq_lock_release(indimq__client_lock(n->c));
    return v;
}

bool indimq_sp_node_is_born(indimq_sp_node *n) {
    indimq_lock_acquire(indimq__client_lock(n->c));
    bool b = n->born;
    indimq_lock_release(indimq__client_lock(n->c));
    return b;
}

int indimq_sp_node_birth(indimq_sp_node *n, const indimq_sp_metric *m, size_t count) {
    uint8_t *enc = NULL;
    size_t len = 0;
    /* bdSeq and the rebirth flag are added by the node */
    indimq_sp_metric *copy = INDIMQ_MALLOC(sizeof *copy * (count ? count : 1));
    if (!copy) return INDIMQ_ERR_NOMEM;
    size_t k = 0;
    for (size_t i = 0; i < count; i++) {
        bool skip = (m[i].name.len == 5 && !memcmp(m[i].name.data, "bdSeq", 5)) ||
                    (m[i].name.len == strlen(REBIRTH) && !memcmp(m[i].name.data, REBIRTH, m[i].name.len));
        if (!skip) copy[k++] = m[i];
    }
    int rc = encode_list(copy, k, &enc, &len);
    INDIMQ_FREE(copy);
    if (rc) return rc;
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    INDIMQ_FREE(n->birth);
    n->birth = enc;
    n->birth_len = len;
    n->has_birth = true;
    rc = rebirth_locked(n);
    indimq_lock_release(l);
    return rc;
}

int indimq_sp_node_rebirth(indimq_sp_node *n) {
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    int rc = rebirth_locked(n);
    indimq_lock_release(l);
    return rc;
}

static device_t *find_device(indimq_sp_node *n, const char *id) {
    for (device_t *d = n->devices; d; d = d->next)
        if (!strcmp(d->id, id)) return d;
    return NULL;
}

static int sequenced(indimq_sp_node *n, const char *kind, const char *device, const indimq_sp_metric *m, size_t count,
                     const uint8_t *extra, size_t extra_len) {
    if (!n->born) return INDIMQ_ERR_NOT_CONNECTED;
    uint64_t seq = (uint8_t)(n->seq + 1);
    int rc = sp_publish(n, kind, device, m, count, extra, extra_len, &seq, 0);
    if (rc == INDIMQ_OK) n->seq = (uint8_t)seq;
    return rc;
}

int indimq_sp_node_data(indimq_sp_node *n, const indimq_sp_metric *m, size_t count) {
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    int rc = sequenced(n, "NDATA", NULL, m, count, NULL, 0);
    indimq_lock_release(l);
    return rc;
}

int indimq_sp_device_birth(indimq_sp_node *n, const char *device_id, const indimq_sp_metric *m, size_t count) {
    if (!valid_id(device_id)) return INDIMQ_ERR_INVALID;
    uint8_t *enc = NULL;
    size_t len = 0;
    int rc = encode_list(m, count, &enc, &len);
    if (rc) return rc;
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    device_t *d = find_device(n, device_id);
    if (!d) {
        d = INDIMQ_MALLOC(sizeof *d);
        if (d) {
            memset(d, 0, sizeof *d);
            d->id = sp_dup(device_id);
            if (!d->id) {
                INDIMQ_FREE(d);
                d = NULL;
            } else {
                device_t **tail = &n->devices;
                while (*tail) tail = &(*tail)->next;
                *tail = d;
            }
        }
    }
    if (!d) {
        INDIMQ_FREE(enc);
        indimq_lock_release(l);
        return INDIMQ_ERR_NOMEM;
    }
    INDIMQ_FREE(d->metrics);
    d->metrics = enc;
    d->len = len;
    rc = sequenced(n, "DBIRTH", device_id, NULL, 0, enc, len);
    indimq_lock_release(l);
    return rc;
}

int indimq_sp_device_data(indimq_sp_node *n, const char *device_id, const indimq_sp_metric *m, size_t count) {
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    int rc = find_device(n, device_id) ? sequenced(n, "DDATA", device_id, m, count, NULL, 0) : INDIMQ_ERR_INVALID;
    indimq_lock_release(l);
    return rc;
}

int indimq_sp_device_death(indimq_sp_node *n, const char *device_id) {
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    int rc = INDIMQ_ERR_INVALID;
    for (device_t **pp = &n->devices; *pp; pp = &(*pp)->next) {
        if (strcmp((*pp)->id, device_id)) continue;
        device_t *d = *pp;
        rc = sequenced(n, "DDEATH", device_id, NULL, 0, NULL, 0);
        *pp = d->next;
        INDIMQ_FREE(d->id);
        INDIMQ_FREE(d->metrics);
        INDIMQ_FREE(d);
        break;
    }
    indimq_lock_release(l);
    return rc;
}

int indimq_sp_node_disconnect(indimq_sp_node *n) {
    indimq_lock *l = indimq__client_lock(n->c);
    indimq_lock_acquire(l);
    uint32_t tok = 0;
    int rc = INDIMQ_OK;
    if (indimq_is_connected(n->c)) {
        indimq_sp_metric bd = indimq_sp_int("bdSeq", INDIMQ_SP_INT64, (int64_t)n->bd_seq);
        uint8_t buf[64];
        int len = indimq_sp_encode(buf, sizeof buf, 0, NULL, &bd, 1);
        if (len > 0) rc = indimq_publish(n->c, topic_of(n, "NDEATH", NULL), buf, (size_t)len, 1, false, NULL, &tok);
    }
    n->born = false;
    indimq_lock_release(l);
    if (tok) rc = indimq_wait(n->c, tok, 5000);
    indimq_disconnect(n->c);
    return rc;
}

void indimq_sp_node_destroy(indimq_sp_node *n) {
    if (!n) return;
    if (n->c) indimq_client_destroy(n->c);
    while (n->devices) {
        device_t *d = n->devices;
        n->devices = d->next;
        INDIMQ_FREE(d->id);
        INDIMQ_FREE(d->metrics);
        INDIMQ_FREE(d);
    }
    INDIMQ_FREE(n->birth);
    INDIMQ_FREE(n->group);
    INDIMQ_FREE(n->node);
    INDIMQ_FREE(n->client_id);
    INDIMQ_FREE(n->cmd_metrics);
    INDIMQ_FREE(n);
}
