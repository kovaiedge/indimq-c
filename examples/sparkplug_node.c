/* A Sparkplug B edge node with one device.
 *   ./example_sparkplug_node mqtt://localhost:1883 */
#include <stdio.h>

#include "indimq/sparkplug.h"

static void on_command(indimq_sp_node *node, const char *device, const indimq_sp_metric *m, size_t n, void *user) {
    (void)node;
    (void)user;
    printf("command for %s:", device ? device : "(node)");
    for (size_t i = 0; i < n; i++) printf(" %.*s", (int)m[i].name.len, (const char *)m[i].name.data);
    printf("\n");
}

int main(int argc, char **argv) {
    indimq_sp_node_options o;
    indimq_sp_node_options_init(&o);
    o.client.url = argc > 1 ? argv[1] : "mqtt://localhost:1883";
    o.group_id = "plant1";
    o.edge_node_id = "example-gateway";
    o.on_command = on_command;
    indimq_sp_node *node;
    if (indimq_sp_node_create(&node, &o) || indimq_sp_node_connect(node)) {
        fprintf(stderr, "could not connect\n");
        return 1;
    }
    indimq_start(indimq_sp_node_client(node));
    indimq_sp_metric birth[] = {indimq_sp_double("Temperature", 21.5), indimq_sp_string("Firmware", "1.4.2")};
    indimq_sp_node_birth(node, birth, 2);
    indimq_sp_metric dev[] = {indimq_sp_int("Speed", INDIMQ_SP_INT32, 1450), indimq_sp_bool("Running", true)};
    indimq_sp_device_birth(node, "pump-1", dev, 2);
    double t = 21.5;
    for (int i = 0; i < 30; i++) {
        indimq_sleep_ms(2000);
        indimq_sp_metric m = indimq_sp_double("Temperature", t += 0.2);
        int rc = indimq_sp_node_data(node, &m, 1);
        if (rc) fprintf(stderr, "not sent: %s\n", indimq_strerror(rc)); /* offline: the node births again later */
    }
    indimq_sp_node_disconnect(node);
    indimq_sp_node_destroy(node);
    return 0;
}
