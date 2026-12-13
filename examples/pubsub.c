/* Publish and subscribe on a background thread, with reconnect and a will.
 *   ./example_pubsub mqtt://localhost:1883 */
#include <stdio.h>

#include "indimq/indimq.h"

static void on_message(indimq_client *c, const indimq_message *m, void *user) {
    (void)c;
    (void)user;
    printf("%.*s = %.*s\n", (int)m->topic.len, (const char *)m->topic.data, (int)m->payload.len, (const char *)m->payload.data);
}

static void on_event(indimq_client *c, const indimq_event *e, void *user) {
    (void)c;
    (void)user;
    static const char *names[] = {"", "connected", "disconnected", "reconnecting", "closed"};
    fprintf(stderr, "event: %s\n", names[e->type]);
}

int main(int argc, char **argv) {
    indimq_options o;
    indimq_options_init(&o);
    o.url = argc > 1 ? argv[1] : "mqtt://localhost:1883";
    o.client_id = "example-sensor";
    indimq_will will = {"example/status", "offline", 7, 1, true, NULL};
    o.will = &will;
    o.on_message = on_message;
    o.on_event = on_event;

    indimq_client *c;
    int rc = indimq_client_create(&c, &o);
    if (!rc) rc = indimq_connect(c);
    if (rc) {
        fprintf(stderr, "connect: %s\n", indimq_strerror(rc));
        return 1;
    }
    indimq_publish(c, "example/status", "online", 6, 1, true, NULL, NULL);
    indimq_subscribe(c, "example/temperature", 1, NULL, NULL, NULL);
    indimq_start(c);

    double t = 20.0;
    for (int i = 0; i < 30; i++) {
        char buf[32];
        int n = snprintf(buf, sizeof buf, "%.1f", t += 0.1);
        uint32_t tok;
        indimq_publish(c, "example/temperature", buf, (size_t)n, 1, false, NULL, &tok);
        rc = indimq_wait(c, tok, 5000); /* waits in the outbox while offline */
        if (rc) fprintf(stderr, "publish: %s\n", indimq_strerror(rc));
        indimq_sleep_ms(1000);
    }
    indimq_disconnect(c);
    indimq_client_destroy(c);
    return 0;
}
