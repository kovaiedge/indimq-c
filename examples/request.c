/* MQTT 5 request/response: a clock service and a caller.
 *   ./example_request mqtt://localhost:1883 */
#include <stdio.h>
#include <time.h>

#include "indimq/indimq.h"

static void serve(indimq_client *c, const indimq_message *req, void *user) {
    (void)user;
    char now[32];
    int n = snprintf(now, sizeof now, "%ld", (long)time(NULL));
    indimq_respond(c, req, now, (size_t)n, 0);
}

int main(int argc, char **argv) {
    const char *url = argc > 1 ? argv[1] : "mqtt://localhost:1883";
    indimq_options o;
    indimq_options_init(&o);
    o.url = url;
    o.client_id = "example-clock";
    indimq_client *svc, *caller;
    if (indimq_client_create(&svc, &o) || indimq_connect(svc)) return 1;
    indimq_subscribe(svc, "example/clock/now", 1, serve, NULL, NULL);
    indimq_start(svc);

    o.client_id = "example-caller";
    if (indimq_client_create(&caller, &o) || indimq_connect(caller)) return 1;
    indimq_start(caller);
    for (int i = 0; i < 3; i++) {
        indimq_reply r;
        int rc = indimq_request(caller, "example/clock/now", "", 0, 5000, &r);
        if (rc) fprintf(stderr, "request: %s\n", indimq_strerror(rc));
        else printf("server time: %s\n", (const char *)r.payload);
        indimq_reply_free(&r);
        indimq_sleep_ms(1000);
    }
    indimq_client_destroy(caller);
    indimq_client_destroy(svc);
    return 0;
}
