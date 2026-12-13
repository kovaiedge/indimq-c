/* An MQTT-SN sensor talking to a gateway over UDP.
 *   ./example_mqttsn_sensor 127.0.0.1 1884 */
#include <stdio.h>
#include <stdlib.h>

#include "indimq/mqttsn.h"

static void on_message(indimq_sn *sn, const char *topic, const uint8_t *payload, size_t len, int qos, bool retain, void *user) {
    (void)sn;
    (void)qos;
    (void)retain;
    (void)user;
    printf("%s -> %.*s\n", topic, (int)len, (const char *)payload);
}

int main(int argc, char **argv) {
    indimq_sn_options o;
    indimq_sn_options_init(&o);
    o.host = argc > 1 ? argv[1] : "127.0.0.1";
    o.port = (uint16_t)(argc > 2 ? atoi(argv[2]) : 1884);
    o.client_id = "example-sn-sensor";
    o.will_topic = "example/sn/status";
    o.will_msg = "offline";
    o.will_len = 7;
    o.will_qos = 1;
    o.on_message = on_message;
    indimq_sn *sn;
    if (indimq_sn_create(&sn, &o) || indimq_sn_connect(sn)) {
        fprintf(stderr, "could not connect to the gateway\n");
        return 1;
    }
    indimq_sn_subscribe(sn, "example/sn/cmd/#", 1);
    for (int v = 1; v <= 30; v++) {
        char buf[16];
        int n = snprintf(buf, sizeof buf, "%d", v);
        indimq_sn_publish(sn, "example/sn/counter", buf, (size_t)n, 1, false);
        indimq_sn_poll(sn, 2000); /* incoming messages and keep-alive */
    }
    indimq_sn_disconnect(sn);
    indimq_sn_destroy(sn);
    return 0;
}
