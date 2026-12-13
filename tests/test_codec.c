/* Offline tests: MQTT codec, topics, URLs, Sparkplug protobuf. */
#include <math.h>

#include "check.h"
#include "indimq/indimq.h"
#include "indimq/sparkplug.h"

static void publish_roundtrip(void) {
    uint8_t buf[256];
    indimq_user_prop up = {indimq_str("k"), indimq_str("v")};
    indimq_props p;
    memset(&p, 0, sizeof p);
    p.content_type = indimq_str("text/plain");
    INDIMQ_PROP_SET(&p, INDIMQ_P_CONTENT_TYPE);
    p.message_expiry = 60;
    INDIMQ_PROP_SET(&p, INDIMQ_P_MESSAGE_EXPIRY);
    p.user_props = &up;
    p.user_prop_count = 1;
    for (int v = INDIMQ_V311; v <= INDIMQ_V5; v++) {
        size_t off = 0;
        int n = indimq_encode_publish(buf, sizeof buf, (uint8_t)v, indimq_str("a/b"), "hello", 5, 1, true, false, 7, &p, &off);
        CHECK(n > 0);
        CHECK(buf[off] == 0 && buf[off + 1] == 7);
        indimq_packet pk;
        size_t used = 0;
        CHECK(indimq_decode(buf, (size_t)n - 1, (uint8_t)v, 1024, &pk, &used) == INDIMQ_INCOMPLETE);
        CHECK_RC(indimq_decode(buf, (size_t)n, (uint8_t)v, 1024, &pk, &used));
        CHECK(used == (size_t)n && pk.type == INDIMQ_PUBLISH && pk.qos == 1 && pk.retain && pk.pkid == 7);
        CHECK(pk.topic.len == 3 && !memcmp(pk.topic.data, "a/b", 3) && pk.payload.len == 5 && !memcmp(pk.payload.data, "hello", 5));
        if (v == INDIMQ_V5) {
            indimq_bytes val;
            CHECK(pk.has_props && INDIMQ_PROP_HAS(&pk.props, INDIMQ_P_CONTENT_TYPE) && pk.props.message_expiry == 60);
            CHECK(indimq_props_user_get(&pk.props, "k", &val) && val.len == 1 && val.data[0] == 'v');
            CHECK(!indimq_props_user_get(&pk.props, "x", &val));
        } else {
            CHECK(!pk.has_props);
        }
        CHECK(indimq_decode(buf, (size_t)n, (uint8_t)v, 8, &pk, &used) == INDIMQ_ERR_PROTOCOL);
    }
    CHECK(indimq_encode_publish(buf, 4, INDIMQ_V5, indimq_str("a/b"), "x", 1, 0, false, false, 0, NULL, NULL) == INDIMQ_ERR_NOMEM);
}

static void connect_and_acks(void) {
    uint8_t buf[256];
    indimq_connect_packet c;
    memset(&c, 0, sizeof c);
    c.version = INDIMQ_V5;
    c.client_id = indimq_str("id");
    c.keep_alive = 30;
    c.clean_start = true;
    c.has_username = c.has_password = c.has_will = true;
    c.username = indimq_str("u");
    c.password = indimq_str("p");
    c.will_topic = indimq_str("w");
    c.will_payload = indimq_str("x");
    c.will_qos = 1;
    c.will_retain = true;
    int n = indimq_encode_connect(buf, sizeof buf, &c);
    CHECK(n > 0 && buf[0] == 0x10);
    CHECK(buf[2 + 6 + 1] == (0x02 | 0x04 | 0x08 | 0x20 | 0x80 | 0x40)); /* flags after "MQTT" + level */
    n = indimq_encode_ack(buf, sizeof buf, INDIMQ_V5, INDIMQ_PUBREL, 9, 0);
    CHECK(n == 4 && buf[0] == 0x62);
    uint8_t suback[] = {0x90, 0x04, 0x00, 0x05, 0x00, 0x01};
    indimq_packet pk;
    size_t used;
    CHECK_RC(indimq_decode(suback, sizeof suback, INDIMQ_V5, 64, &pk, &used));
    CHECK(pk.type == INDIMQ_SUBACK && pk.pkid == 5 && pk.code_count == 1 && pk.codes[0] == 1);
}

static bool m(const char *f, const char *t) { return indimq_topic_matches(indimq_str(f), indimq_str(t)); }
static bool vf(const char *f) { return indimq_filter_valid(indimq_str(f)); }

static void topics(void) {
    CHECK(m("a/+/c", "a/b/c") && m("a/#", "a") && m("a/#", "a/b/c") && m("#", "x/y") && m("a/", "a/") && m("+", "a"));
    CHECK(!m("a/+", "a/b/c") && !m("a/+", "a") && !m("#", "$SYS/x") && !m("+/x", "$SYS/x") && !m("a/b", "a/bc"));
    CHECK(m("$share/g/a/+", "a/b") && m("$SYS/#", "$SYS/x"));
    CHECK(vf("a/+/#") && vf("$share/g/a") && !vf("a/#/b") && !vf("a+") && !vf("") && !vf("$share/g") && !vf("$share//a"));
    CHECK(indimq_topic_valid(indimq_str("a/b")) && !indimq_topic_valid(indimq_str("a/+")));
}

static void urls(void) {
    indimq_endpoint e;
    CHECK_RC(indimq_endpoint_parse("mqtt://h:1884", &e));
    CHECK(e.scheme == INDIMQ_SCHEME_TCP && !strcmp(e.host, "h") && e.port == 1884);
    CHECK_RC(indimq_endpoint_parse("localhost", &e));
    CHECK(e.port == 1883);
    CHECK_RC(indimq_endpoint_parse("mqtts://[::1]", &e));
    CHECK(e.scheme == INDIMQ_SCHEME_TLS && !strcmp(e.host, "::1") && e.port == 8883);
    CHECK_RC(indimq_endpoint_parse("unix:///run/x.sock", &e));
    CHECK(e.scheme == INDIMQ_SCHEME_UNIX && !strcmp(e.path, "/run/x.sock"));
    CHECK(indimq_endpoint_parse("ws://h", &e) == INDIMQ_ERR_UNSUPPORTED);
    CHECK(indimq_endpoint_parse("gopher://h", &e) == INDIMQ_ERR_INVALID);
    CHECK(indimq_endpoint_parse("mqtt://h:x", &e) == INDIMQ_ERR_INVALID);
}

static void sparkplug(void) {
    /* Golden bytes, written out from the Sparkplug B .proto by hand. */
    uint8_t buf[512];
    indimq_sp_metric a = indimq_sp_bool("a", true);
    a.timestamp = 1;
    uint64_t seq = 0;
    int n = indimq_sp_encode(buf, sizeof buf, 1, &seq, &a, 1);
    const uint8_t golden[] = {0x08, 0x01, 0x12, 0x09, 0x0a, 0x01, 0x61, 0x18, 0x01, 0x20, 0x0b, 0x70, 0x01, 0x18, 0x00};
    CHECK(n == (int)sizeof golden && !memcmp(buf, golden, sizeof golden));

    indimq_sp_metric ms[] = {
        indimq_sp_int("i8", INDIMQ_SP_INT8, -5),     indimq_sp_int("i32", INDIMQ_SP_INT32, -70000),
        indimq_sp_int("i64", INDIMQ_SP_INT64, -(1LL << 40)), indimq_sp_uint("u64", INDIMQ_SP_UINT64, 1ULL << 63),
        indimq_sp_float("f", 1.5f),                  indimq_sp_double("d", 2.25),
        indimq_sp_string("s", "h\xc3\xa9llo"),       indimq_sp_bytes("b", "\x00\x01", 2),
        indimq_sp_bool("t", false),
    };
    seq = 9;
    n = indimq_sp_encode(buf, sizeof buf, 5, &seq, ms, 9);
    CHECK(n > 0);
    indimq_sp_payload p;
    indimq_sp_metric out[16];
    CHECK_RC(indimq_sp_decode(buf, (size_t)n, &p, out, 16));
    CHECK(p.timestamp == 5 && p.has_seq && p.seq == 9 && p.metric_count == 9);
    CHECK(out[0].v.i == -5 && out[1].v.i == -70000 && out[2].v.i == -(1LL << 40) && out[3].v.u == (1ULL << 63));
    CHECK(out[4].v.f == 1.5f && out[5].v.d == 2.25 && !out[8].v.b);
    CHECK(out[6].v.s.len == 6 && !memcmp(out[6].v.s.data, "h\xc3\xa9llo", 6) && out[7].v.s.len == 2);
    CHECK(out[0].name.len == 2 && !memcmp(out[0].name.data, "i8", 2));
    CHECK(indimq_sp_encode(buf, 8, 5, &seq, ms, 9) == INDIMQ_ERR_NOMEM);
}

int main(void) {
    RUN(publish_roundtrip);
    RUN(connect_and_acks);
    RUN(topics);
    RUN(urls);
    RUN(sparkplug);
    return 0;
}
