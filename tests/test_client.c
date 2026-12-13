/* Integration tests against a real IndiMQ broker (set INDIMQ_BIN). */
#include <pthread.h>

#include "broker.h"
#include "check.h"
#include "indimq/mqttsn.h"
#include "indimq/sparkplug.h"

static broker_t B;

/* ---------------------------------------------------------------- a thread-safe inbox */

#define INBOX_MAX 4096
typedef struct {
    pthread_mutex_t m;
    char topic[INBOX_MAX][128];
    uint8_t payload[INBOX_MAX][256];
    size_t len[INBOX_MAX];
    int qos[INBOX_MAX];
    bool retain[INBOX_MAX];
    char content_type[INBOX_MAX][32];
    size_t head, tail;
} inbox_t;

static void inbox_init(inbox_t *b) {
    memset(b, 0, sizeof *b);
    pthread_mutex_init(&b->m, NULL);
}

static void inbox_add(inbox_t *b, const char *topic, size_t tl, const uint8_t *p, size_t pl, int qos, bool retain, const indimq_props *props) {
    pthread_mutex_lock(&b->m);
    size_t i = b->tail++ % INBOX_MAX;
    snprintf(b->topic[i], sizeof b->topic[i], "%.*s", (int)tl, topic);
    b->len[i] = pl < 256 ? pl : 256;
    memcpy(b->payload[i], p, b->len[i]);
    b->qos[i] = qos;
    b->retain[i] = retain;
    b->content_type[i][0] = 0;
    if (props && INDIMQ_PROP_HAS(props, INDIMQ_P_CONTENT_TYPE))
        snprintf(b->content_type[i], 32, "%.*s", (int)props->content_type.len, (const char *)props->content_type.data);
    pthread_mutex_unlock(&b->m);
}

static void on_msg(indimq_client *c, const indimq_message *m, void *user) {
    (void)c;
    inbox_add(user, (const char *)m->topic.data, m->topic.len, m->payload.data, m->payload.len, m->qos, m->retain, m->props);
}

/* Wait for the next message; returns its index or -1. Drives `poll_client` if given. */
static int inbox_next(inbox_t *b, indimq_client *poll_client, uint32_t timeout_ms) {
    uint64_t end = indimq_now_ms() + timeout_ms;
    while (indimq_now_ms() < end) {
        pthread_mutex_lock(&b->m);
        if (b->head < b->tail) {
            int i = (int)(b->head++ % INBOX_MAX);
            pthread_mutex_unlock(&b->m);
            return i;
        }
        pthread_mutex_unlock(&b->m);
        if (poll_client) indimq_poll(poll_client, 20);
        else indimq_sleep_ms(5);
    }
    return -1;
}

static bool payload_is(inbox_t *b, int i, const char *s) { return i >= 0 && b->len[i] == strlen(s) && !memcmp(b->payload[i], s, b->len[i]); }

static indimq_client *client(const char *id, uint8_t version, inbox_t *inbox) {
    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tcp;
    o.client_id = id;
    o.version = version;
    o.on_message = inbox ? on_msg : NULL;
    o.user = inbox;
    o.reconnect_min_ms = 50;
    o.reconnect_max_ms = 200;
    indimq_client *c;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK_RC(indimq_connect(c));
    CHECK_RC(indimq_start(c));
    return c;
}

/* ---------------------------------------------------------------- tests */

static void pubsub_all_qos(void) {
    for (uint8_t v = INDIMQ_V311; v <= INDIMQ_V5; v++) {
        static inbox_t in;
        inbox_init(&in);
        char id[32];
        snprintf(id, sizeof id, "sub%u", v);
        indimq_client *sub = client(id, v, &in);
        snprintf(id, sizeof id, "pub%u", v);
        indimq_client *pub = client(id, v, NULL);
        uint32_t t;
        CHECK_RC(indimq_subscribe(sub, "t/+", 2, NULL, NULL, &t));
        CHECK_RC(indimq_wait(sub, t, 5000));
        indimq_props p;
        memset(&p, 0, sizeof p);
        p.content_type = indimq_str("text/plain");
        INDIMQ_PROP_SET(&p, INDIMQ_P_CONTENT_TYPE);
        for (uint8_t q = 0; q <= 2; q++) {
            char topic[8], body[8];
            snprintf(topic, sizeof topic, "t/%u", q);
            snprintf(body, sizeof body, "m%u", q);
            CHECK_RC(indimq_publish(pub, topic, body, strlen(body), q, false, &p, &t));
            CHECK_RC(indimq_wait(pub, t, 5000));
            int i = inbox_next(&in, NULL, 5000);
            CHECK(i >= 0 && !strcmp(in.topic[i], topic) && payload_is(&in, i, body) && in.qos[i] == q);
            CHECK(!strcmp(in.content_type[i], v == INDIMQ_V5 ? "text/plain" : ""));
        }
        /* retained */
        CHECK_RC(indimq_publish(pub, "r/x", "kept", 4, 1, true, NULL, &t));
        CHECK_RC(indimq_wait(pub, t, 5000));
        CHECK_RC(indimq_subscribe(sub, "r/#", 1, NULL, NULL, &t));
        int i = inbox_next(&in, NULL, 5000);
        CHECK(i >= 0 && in.retain[i] && payload_is(&in, i, "kept"));
        /* unsubscribe */
        CHECK_RC(indimq_unsubscribe(sub, "t/+", &t));
        CHECK_RC(indimq_wait(sub, t, 5000));
        CHECK_RC(indimq_publish(pub, "t/x", "late", 4, 1, false, NULL, &t));
        CHECK_RC(indimq_wait(pub, t, 5000));
        CHECK(inbox_next(&in, NULL, 300) < 0);
        indimq_disconnect(sub);
        CHECK(indimq_publish(sub, "a", "b", 1, 0, false, NULL, NULL) == INDIMQ_ERR_CLOSED);
        indimq_client_destroy(sub);
        indimq_client_destroy(pub);
    }
}

static void poll_mode_and_errors(void) {
    static inbox_t in;
    inbox_init(&in);
    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tcp;
    o.client_id = "poller";
    o.on_message = on_msg;
    o.user = &in;
    indimq_client *c;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK_RC(indimq_connect(c));
    uint32_t t;
    CHECK_RC(indimq_subscribe(c, "self/#", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(c, t, 5000)); /* drives indimq_poll itself */
    CHECK_RC(indimq_publish(c, "self/1", "x", 1, 1, false, NULL, &t));
    CHECK_RC(indimq_wait(c, t, 5000));
    CHECK(payload_is(&in, inbox_next(&in, c, 5000), "x"));
    CHECK(indimq_publish(c, "a/+", "x", 1, 0, false, NULL, NULL) == INDIMQ_ERR_INVALID_TOPIC);
    CHECK(indimq_subscribe(c, "a/#/b", 0, NULL, NULL, NULL) == INDIMQ_ERR_INVALID_TOPIC);
    indimq_client_destroy(c);

    /* Server-assigned client id. */
    indimq_options_init(&o);
    o.url = B.tcp;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK_RC(indimq_connect(c));
    CHECK(strlen(indimq_client_id(c)) > 0);
    indimq_client_destroy(c);

    /* Nobody listens: the first connect fails. Small outbox fills up. */
    indimq_options_init(&o);
    o.url = "mqtt://127.0.0.1:1";
    o.outbox_size = 512;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK(indimq_connect(c) == INDIMQ_ERR_IO);
    char big[200] = {0};
    CHECK_RC(indimq_publish(c, "q", big, sizeof big, 1, false, NULL, NULL));
    CHECK_RC(indimq_publish(c, "q", big, sizeof big, 1, false, NULL, NULL));
    CHECK(indimq_publish(c, "q", big, sizeof big, 1, false, NULL, NULL) == INDIMQ_ERR_NOMEM);
    indimq_client_destroy(c);
    o.queue_when_offline = false;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK(indimq_publish(c, "q", "x", 1, 0, false, NULL, NULL) == INDIMQ_ERR_NOT_CONNECTED);
    indimq_client_destroy(c);
}

static void serve(indimq_client *c, const indimq_message *req, void *user) {
    (void)user;
    char out[300];
    int n = snprintf(out, sizeof out, "echo:%.*s", (int)req->payload.len, (const char *)req->payload.data);
    indimq_respond(c, req, out, (size_t)n, 1);
}

static void request_response(void) {
    indimq_client *svc = client("svc", INDIMQ_V5, NULL);
    uint32_t t;
    CHECK_RC(indimq_subscribe(svc, "svc/echo", 1, serve, NULL, &t));
    CHECK_RC(indimq_wait(svc, t, 5000));
    indimq_client *caller = client("caller", INDIMQ_V5, NULL);
    indimq_reply r;
    CHECK_RC(indimq_request(caller, "svc/echo", "one", 3, 5000, &r));
    CHECK(!strcmp((char *)r.payload, "echo:one") && r.len == 8 && !strncmp(r.topic, "responses/caller/", 17));
    indimq_reply_free(&r);
    CHECK(indimq_request(caller, "svc/none", "?", 1, 300, &r) == INDIMQ_ERR_TIMEOUT);
    indimq_client_destroy(caller);
    indimq_client_destroy(svc);

    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tcp;
    o.version = INDIMQ_V311;
    indimq_client *old;
    CHECK_RC(indimq_client_create(&old, &o));
    CHECK(indimq_request(old, "svc/echo", "x", 1, 100, &r) == INDIMQ_ERR_UNSUPPORTED);
    indimq_client_destroy(old);
}

/* ---------------------------------------------------------------- a network we can cut */

static const indimq_net *real;
static volatile bool cut;
static int x_open(void *ctx, const indimq_endpoint *ep, const indimq_tls *tls, uint32_t t, void **conn) {
    (void)ctx;
    cut = false;
    return real->open(real->ctx, ep, tls, t, conn);
}
static int x_wait(void *c, uint32_t t) { return cut ? INDIMQ_ERR_IO : real->wait(c, t); }
static int x_read(void *c, uint8_t *b, size_t n) { return cut ? INDIMQ_ERR_IO : real->read(c, b, n); }
static int x_write(void *c, const uint8_t *b, size_t n, uint32_t t) { return cut ? INDIMQ_ERR_IO : real->write(c, b, n, t); }
static void x_close(void *c) { real->close(c); }
static indimq_net cuttable = {NULL, x_open, x_wait, x_read, x_write, x_close};

static void will_on_abrupt_loss(void) {
    real = indimq_net_default();
    static inbox_t in;
    inbox_init(&in);
    indimq_client *w = client("will-watch", INDIMQ_V5, &in);
    uint32_t t;
    CHECK_RC(indimq_subscribe(w, "status/#", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(w, t, 5000));
    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tcp;
    o.client_id = "dying";
    indimq_will will = {"status/dying", "gone", 4, 1, false, NULL};
    o.will = &will;
    o.net = &cuttable;
    o.reconnect = false;
    indimq_client *d;
    CHECK_RC(indimq_client_create(&d, &o));
    CHECK_RC(indimq_connect(d));
    CHECK_RC(indimq_start(d));
    cut = true; /* the link dies without DISCONNECT */
    CHECK(payload_is(&in, inbox_next(&in, NULL, 10000), "gone"));
    indimq_client_destroy(d);
    indimq_client_destroy(w);
}

static int events_seen[8];
static void count_event(indimq_client *c, const indimq_event *e, void *user) {
    (void)c;
    (void)user;
    events_seen[e->type]++;
}

static void reconnect_offline_queue_resubscribe(void) {
    static inbox_t mine, watch;
    inbox_init(&mine);
    inbox_init(&watch);
    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tcp;
    o.client_id = "roamer";
    o.on_message = on_msg;
    o.user = &mine;
    o.on_event = count_event;
    o.reconnect_min_ms = 50;
    o.reconnect_max_ms = 200;
    indimq_client *c;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK_RC(indimq_connect(c));
    CHECK_RC(indimq_start(c));
    uint32_t t;
    CHECK_RC(indimq_subscribe(c, "cmd/roamer", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(c, t, 5000));

    broker_stop(&B);
    for (int i = 0; i < 200 && indimq_is_connected(c); i++) indimq_sleep_ms(20);
    CHECK(!indimq_is_connected(c));
    uint32_t t1, t2;
    CHECK_RC(indimq_publish(c, "telemetry/roamer", "while offline", 13, 1, false, NULL, &t1));
    CHECK_RC(indimq_publish(c, "telemetry/roamer", "qos0 offline", 12, 0, false, NULL, &t2));
    broker_spawn(&B);
    indimq_client *w = client("watcher", INDIMQ_V5, &watch);
    CHECK_RC(indimq_subscribe(w, "telemetry/#", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(w, t, 5000));
    /* The watcher subscribed before the roamer came back? Not guaranteed: wait for delivery either way. */
    CHECK_RC(indimq_wait(c, t1, 10000));
    CHECK_RC(indimq_wait(c, t2, 10000));
    CHECK(events_seen[INDIMQ_EV_DISCONNECTED] >= 1 && events_seen[INDIMQ_EV_CONNECTED] >= 1);
    /* Subscriptions were restored on the new broker. */
    CHECK_RC(indimq_publish(w, "cmd/roamer", "hello again", 11, 1, false, NULL, &t));
    CHECK_RC(indimq_wait(w, t, 5000));
    CHECK(payload_is(&mine, inbox_next(&mine, NULL, 5000), "hello again"));
    indimq_client_destroy(w);
    indimq_client_destroy(c);
}

static void persistent_session_resend(void) {
    static inbox_t in;
    inbox_init(&in);
    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tcp;
    o.client_id = "durable";
    o.clean_start = false;
    o.session_expiry = 300;
    o.on_message = on_msg;
    o.user = &in;
    o.reconnect_min_ms = 300;
    o.net = &cuttable;
    real = indimq_net_default();
    indimq_client *c;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK_RC(indimq_connect(c));
    CHECK_RC(indimq_start(c));
    uint32_t t;
    CHECK_RC(indimq_subscribe(c, "jobs/#", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(c, t, 5000));
    cut = true;
    for (int i = 0; i < 200 && indimq_is_connected(c); i++) indimq_sleep_ms(10);
    indimq_client *p = client("producer", INDIMQ_V5, NULL);
    CHECK_RC(indimq_publish(p, "jobs/1", "queued", 6, 1, false, NULL, &t));
    CHECK_RC(indimq_wait(p, t, 5000));
    /* x_open clears `cut`: the client reconnects into its kept session. */
    CHECK(payload_is(&in, inbox_next(&in, NULL, 10000), "queued"));
    /* Bulk QoS 1: the in-flight window refills as acks come back. */
    for (int i = 0; i < 2000; i++) {
        char b[16];
        int n = snprintf(b, sizeof b, "%d", i);
        CHECK_RC(indimq_publish(c, "jobs/bulk", b, (size_t)n, 1, false, NULL, &t));
    }
    CHECK_RC(indimq_wait(c, t, 20000));
    for (int i = 0; i < 2000; i++) {
        char b[16];
        snprintf(b, sizeof b, "%d", i);
        CHECK(payload_is(&in, inbox_next(&in, NULL, 5000), b));
    }
    indimq_client_destroy(p);
    indimq_client_destroy(c);
}

static void transports(void) {
    if (!B.has_tls) {
        fprintf(stderr, "(no openssl: TLS skipped) ");
        return;
    }
    static inbox_t in;
    inbox_init(&in);
    indimq_client *hub = client("hub", INDIMQ_V5, &in);
    uint32_t t;
    CHECK_RC(indimq_subscribe(hub, "via/#", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(hub, t, 5000));
    const char *urls[] = {B.tls, B.unix_url};
    for (int i = 0; i < 2; i++) {
        indimq_options o;
        indimq_options_init(&o);
        o.url = urls[i];
        o.tls.ca_file = B.ca;
        indimq_client *c;
        CHECK_RC(indimq_client_create(&c, &o));
        CHECK_RC(indimq_connect(c));
        CHECK_RC(indimq_publish(c, i ? "via/unix" : "via/tls", urls[i], strlen(urls[i]), 1, false, NULL, &t));
        CHECK_RC(indimq_wait(c, t, 5000));
        CHECK(payload_is(&in, inbox_next(&in, NULL, 5000), urls[i]));
        indimq_client_destroy(c);
    }
    /* Untrusted certificate; post-quantum key exchange on this OpenSSL. */
    indimq_options o;
    indimq_options_init(&o);
    o.url = B.tls;
    indimq_client *c;
    CHECK_RC(indimq_client_create(&c, &o));
    CHECK(indimq_connect(c) == INDIMQ_ERR_TLS);
    indimq_client_destroy(c);
    o.tls.ca_file = B.ca;
    o.tls.key_exchange = INDIMQ_KX_HYBRID;
    CHECK_RC(indimq_client_create(&c, &o));
    int rc = indimq_connect(c);
    fprintf(stderr, "(hybrid post-quantum: %s) ", rc == INDIMQ_OK ? "connected" : indimq_strerror(rc));
    CHECK(rc == INDIMQ_OK || rc == INDIMQ_ERR_UNSUPPORTED);
    indimq_client_destroy(c);
    indimq_client_destroy(hub);
}

/* ---------------------------------------------------------------- Sparkplug */

static int cmd_count;
static char cmd_device[64];
static int64_t cmd_value;
static void on_command(indimq_sp_node *n, const char *device, const indimq_sp_metric *m, size_t count, void *user) {
    (void)n;
    (void)user;
    snprintf(cmd_device, sizeof cmd_device, "%s", device ? device : "");
    cmd_value = count ? m[0].v.i : 0;
    cmd_count++;
}

/* Next Sparkplug message from the node (skipping the host's own commands). */
static int from_node(inbox_t *in, indimq_sp_payload *p, indimq_sp_metric *m) {
    static int calls;
    calls++;
    for (;;) {
        int i = inbox_next(in, NULL, 10000);
        if (i < 0) fprintf(stderr, "no Sparkplug message for call %d\n", calls);
        CHECK(i >= 0);
        if (strstr(in->topic[i], "CMD/")) continue;
        CHECK_RC(indimq_sp_decode(in->payload[i], in->len[i], p, m, 16));
        return i;
    }
}

static int64_t metric_int(const indimq_sp_payload *p, const indimq_sp_metric *m, const char *name) {
    for (size_t i = 0; i < p->metric_count; i++)
        if (m[i].name.len == strlen(name) && !memcmp(m[i].name.data, name, m[i].name.len)) return m[i].v.i;
    return -999;
}

static void sparkplug_edge_node(void) {
    static inbox_t in;
    inbox_init(&in);
    indimq_client *host = client("host", INDIMQ_V5, &in);
    uint32_t t;
    CHECK_RC(indimq_subscribe(host, "spBv1.0/plant1/#", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(host, t, 5000));

    indimq_sp_node_options o;
    indimq_sp_node_options_init(&o);
    o.client.url = B.tcp;
    o.client.reconnect_min_ms = 50;
    o.client.reconnect_max_ms = 200;
    o.group_id = "plant1";
    o.edge_node_id = "gw7";
    o.on_command = on_command;
    indimq_sp_node *node;
    CHECK_RC(indimq_sp_node_create(&node, &o));
    CHECK_RC(indimq_sp_node_connect(node));
    CHECK_RC(indimq_start(indimq_sp_node_client(node)));
    indimq_sp_metric x = indimq_sp_int("x", INDIMQ_SP_INT32, 1);
    CHECK(indimq_sp_node_data(node, &x, 1) == INDIMQ_ERR_NOT_CONNECTED);
    indimq_sp_metric birth = indimq_sp_double("Temperature", 21.5);
    CHECK_RC(indimq_sp_node_birth(node, &birth, 1));
    indimq_sp_metric speed = indimq_sp_int("Speed", INDIMQ_SP_INT32, 1450);
    CHECK_RC(indimq_sp_device_birth(node, "pump", &speed, 1));
    indimq_sp_metric temp = indimq_sp_double("Temperature", 22.0);
    CHECK_RC(indimq_sp_node_data(node, &temp, 1));
    speed.v.i = -3;
    CHECK_RC(indimq_sp_device_data(node, "pump", &speed, 1));

    indimq_sp_payload p;
    indimq_sp_metric m[16];
    int i = from_node(&in, &p, m);
    CHECK(!strcmp(in.topic[i], "spBv1.0/plant1/NBIRTH/gw7") && p.seq == 0 && metric_int(&p, m, "bdSeq") == 0);
    CHECK(p.metric_count == 3 && m[2].v.d == 21.5);
    const char *expect[] = {"spBv1.0/plant1/DBIRTH/gw7/pump", "spBv1.0/plant1/NDATA/gw7", "spBv1.0/plant1/DDATA/gw7/pump"};
    for (int k = 0; k < 3; k++) {
        i = from_node(&in, &p, m);
        CHECK(!strcmp(in.topic[i], expect[k]) && p.seq == (uint64_t)k + 1);
    }
    CHECK(m[0].v.i == -3);

    /* NCMD rebirth, then a DCMD for the application. */
    uint8_t buf[128];
    indimq_sp_metric rb = indimq_sp_bool("Node Control/Rebirth", true);
    int n = indimq_sp_encode(buf, sizeof buf, 0, NULL, &rb, 1);
    CHECK_RC(indimq_publish(host, "spBv1.0/plant1/NCMD/gw7", buf, (size_t)n, 1, false, NULL, NULL));
    i = from_node(&in, &p, m);
    CHECK(!strcmp(in.topic[i], "spBv1.0/plant1/NBIRTH/gw7") && p.seq == 0);
    i = from_node(&in, &p, m);
    CHECK(!strcmp(in.topic[i], "spBv1.0/plant1/DBIRTH/gw7/pump"));
    indimq_sp_metric set = indimq_sp_int("Speed", INDIMQ_SP_INT32, 900);
    n = indimq_sp_encode(buf, sizeof buf, 0, NULL, &set, 1);
    CHECK_RC(indimq_publish(host, "spBv1.0/plant1/DCMD/gw7/pump", buf, (size_t)n, 1, false, NULL, NULL));
    for (int k = 0; k < 200 && !cmd_count; k++) indimq_sleep_ms(10);
    CHECK(cmd_count == 1 && !strcmp(cmd_device, "pump") && cmd_value == 900);

    /* Broker restart: the node comes back with the next bdSeq and births again.
     * The host may resubscribe after that NBIRTH, so it asks for a rebirth,
     * as a Sparkplug host application does. */
    broker_stop(&B);
    broker_spawn(&B);
    CHECK_RC(indimq_subscribe(host, "spBv1.0/plant1/#", 1, NULL, NULL, &t)); /* the new broker lost the host's session */
    CHECK_RC(indimq_wait(host, t, 10000));
    for (int k = 0; k < 500 && !indimq_sp_node_is_born(node); k++) indimq_sleep_ms(20);
    /* bdSeq goes up with every CONNECT attempt, including failed ones while the broker was down. */
    uint64_t bd = indimq_sp_node_bdseq(node);
    CHECK(indimq_sp_node_is_born(node) && bd >= 1);
    n = indimq_sp_encode(buf, sizeof buf, 0, NULL, &rb, 1);
    CHECK_RC(indimq_publish(host, "spBv1.0/plant1/NCMD/gw7", buf, (size_t)n, 1, false, NULL, NULL));
    do {
        i = from_node(&in, &p, m);
    } while (strcmp(in.topic[i], "spBv1.0/plant1/NBIRTH/gw7"));
    CHECK(metric_int(&p, m, "bdSeq") == (int64_t)bd && p.seq == 0);
    i = from_node(&in, &p, m);
    CHECK(!strcmp(in.topic[i], "spBv1.0/plant1/DBIRTH/gw7/pump"));

    CHECK_RC(indimq_sp_device_death(node, "pump"));
    do {
        i = from_node(&in, &p, m);
    } while (strstr(in.topic[i], "BIRTH")); /* a second (automatic) birth may still be in flight */
    CHECK(!strcmp(in.topic[i], "spBv1.0/plant1/DDEATH/gw7/pump"));
    CHECK_RC(indimq_sp_node_disconnect(node));
    do {
        i = from_node(&in, &p, m); /* the requested rebirth may land after DDEATH */
    } while (strstr(in.topic[i], "BIRTH"));
    CHECK(!strcmp(in.topic[i], "spBv1.0/plant1/NDEATH/gw7") && metric_int(&p, m, "bdSeq") == (int64_t)bd && !p.has_seq);
    indimq_sp_node_destroy(node);
    indimq_client_destroy(host);
}

/* ---------------------------------------------------------------- MQTT-SN */

static inbox_t sn_in;
static void sn_msg(indimq_sn *sn, const char *topic, const uint8_t *payload, size_t len, int qos, bool retain, void *user) {
    (void)sn;
    (void)user;
    inbox_add(&sn_in, topic, strlen(topic), payload, len, qos, retain, NULL);
}

static void mqttsn_client(void) {
    static inbox_t tcp;
    inbox_init(&tcp);
    inbox_init(&sn_in);
    indimq_client *w = client("sn-watch", INDIMQ_V5, &tcp);
    uint32_t t;
    CHECK_RC(indimq_subscribe(w, "plant/#", 2, NULL, NULL, &t));
    CHECK_RC(indimq_wait(w, t, 5000));
    CHECK_RC(indimq_subscribe(w, "ab", 1, NULL, NULL, &t));
    CHECK_RC(indimq_wait(w, t, 5000));

    indimq_sn_options o;
    indimq_sn_options_init(&o);
    o.port = B.sn_port;
    o.client_id = "sensor-9";
    const char *pre_t[] = {"plant/line1/temperature"};
    const uint16_t pre_i[] = {100};
    o.predefined_topics = pre_t;
    o.predefined_ids = pre_i;
    o.predefined_count = 1;
    o.will_topic = "plant/status/sensor-9";
    o.will_msg = "offline";
    o.will_len = 7;
    o.will_qos = 1;
    o.retry_ms = 500;
    o.on_message = sn_msg;
    indimq_sn *sn;
    CHECK_RC(indimq_sn_create(&sn, &o));
    CHECK_RC(indimq_sn_connect(sn));
    CHECK(indimq_sn_state(sn) == INDIMQ_SN_ACTIVE);

    CHECK_RC(indimq_sn_publish(sn, "plant/line1/pressure", "1.2", 3, 1, false));
    CHECK_RC(indimq_sn_publish(sn, "plant/line1/temperature", "21.5", 4, 2, false));
    CHECK_RC(indimq_sn_publish(sn, "ab", "short", 5, 0, false));
    int i = inbox_next(&tcp, NULL, 5000);
    CHECK(!strcmp(tcp.topic[i], "plant/line1/pressure") && payload_is(&tcp, i, "1.2"));
    i = inbox_next(&tcp, NULL, 5000);
    CHECK(!strcmp(tcp.topic[i], "plant/line1/temperature") && payload_is(&tcp, i, "21.5"));
    i = inbox_next(&tcp, NULL, 5000);
    CHECK(!strcmp(tcp.topic[i], "ab") && payload_is(&tcp, i, "short"));

    CHECK_RC(indimq_sn_subscribe(sn, "cmd/#", 1));
    CHECK_RC(indimq_publish(w, "cmd/sensor-9/rate", "5s", 2, 1, false, NULL, &t));
    for (int k = 0; k < 50 && sn_in.head == sn_in.tail; k++) indimq_sn_poll(sn, 100);
    i = inbox_next(&sn_in, NULL, 100);
    CHECK(i >= 0 && !strcmp(sn_in.topic[i], "cmd/sensor-9/rate") && payload_is(&sn_in, i, "5s") && sn_in.qos[i] == 1);

    CHECK_RC(indimq_sn_sleep(sn, 30));
    CHECK(indimq_sn_state(sn) == INDIMQ_SN_ASLEEP);
    CHECK(indimq_sn_publish(sn, "x/y", "z", 1, 0, false) == INDIMQ_ERR_NOT_CONNECTED);
    CHECK_RC(indimq_publish(w, "cmd/sensor-9/rate", "10s", 3, 1, false, NULL, &t));
    CHECK_RC(indimq_wait(w, t, 5000));
    indimq_sleep_ms(200);
    CHECK(sn_in.head == sn_in.tail); /* buffered while asleep */
    CHECK_RC(indimq_sn_wake(sn));
    i = inbox_next(&sn_in, NULL, 100);
    CHECK(payload_is(&sn_in, i, "10s"));
    CHECK_RC(indimq_sn_connect(sn));
    CHECK(indimq_sn_state(sn) == INDIMQ_SN_ACTIVE);

    CHECK_RC(indimq_sn_publish_qos_neg1(NULL, "127.0.0.1", B.sn_port, 100, NULL, "-1", 2, false));
    i = inbox_next(&tcp, NULL, 5000);
    CHECK(!strcmp(tcp.topic[i], "plant/line1/temperature") && payload_is(&tcp, i, "-1"));

    CHECK_RC(indimq_sn_disconnect(sn));
    CHECK(indimq_sn_publish(sn, "ab", "x", 1, 0, false) == INDIMQ_ERR_CLOSED);
    CHECK(inbox_next(&tcp, NULL, 300) < 0); /* clean disconnect: no will */
    indimq_sn_destroy(sn);
    indimq_client_destroy(w);
}

int main(void) {
    if (!broker_start(&B, "classic")) {
        fprintf(stderr, "set INDIMQ_BIN to an indimqd binary to run the integration tests\n");
        return 77;
    }
    RUN(pubsub_all_qos);
    RUN(poll_mode_and_errors);
    RUN(request_response);
    RUN(will_on_abrupt_loss);
    RUN(reconnect_offline_queue_resubscribe);
    RUN(persistent_session_resend);
    RUN(transports);
    RUN(sparkplug_edge_node);
    RUN(mqttsn_client);
    broker_stop(&B);
    return 0;
}
