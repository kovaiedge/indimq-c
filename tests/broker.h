/* Start a real IndiMQ broker (INDIMQ_BIN) for the integration tests. */
#ifndef BROKER_H
#define BROKER_H

#include <netinet/in.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include "indimq/indimq.h"

typedef struct {
    char dir[256], cfg[300];
    char tcp[64], tls[64], unix_url[300];
    uint16_t tcp_port, sn_port;
    bool has_tls;
    char ca[300];
    pid_t pid;
} broker_t;

static uint16_t free_port(int type) {
    int fd = socket(AF_INET, type, 0);
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    bind(fd, (struct sockaddr *)&a, sizeof a);
    socklen_t l = sizeof a;
    getsockname(fd, (struct sockaddr *)&a, &l);
    close(fd);
    return ntohs(a.sin_port);
}

static bool port_open(uint16_t port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = htons(port);
    bool ok = connect(fd, (struct sockaddr *)&a, sizeof a) == 0;
    close(fd);
    return ok;
}

static void broker_spawn(broker_t *b) {
    const char *bin = getenv("INDIMQ_BIN");
    b->pid = fork();
    if (b->pid == 0) {
        if (!freopen("/dev/null", "w", stdout)) _exit(127);
        if (!freopen("/dev/null", "w", stderr)) _exit(127);
        execl(bin, bin, "-c", b->cfg, (char *)NULL);
        _exit(127);
    }
    for (int i = 0; i < 300; i++) {
        if (port_open(b->tcp_port)) return;
        usleep(50000);
    }
    fprintf(stderr, "indimqd did not start\n");
    exit(1);
}

static void broker_stop(broker_t *b) {
    if (b->pid > 0) {
        kill(b->pid, SIGTERM);
        waitpid(b->pid, NULL, 0);
        b->pid = 0;
    }
}

static int sh(const char *cmd) { return system(cmd); }

/* key_exchange: "classic", "hybrid" or "pq_only". */
static bool broker_start(broker_t *b, const char *key_exchange) {
    if (!getenv("INDIMQ_BIN")) return false;
    memset(b, 0, sizeof *b);
    snprintf(b->dir, sizeof b->dir, "/tmp/indimq-c-test-XXXXXX");
    if (!mkdtemp(b->dir)) return false;
    char cmd[2048];
    snprintf(cmd, sizeof cmd,
             "cd %s && openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj /CN=test-ca "
             "-addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign -keyout ca.key -out ca.pem "
             ">/dev/null 2>&1 && openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj /CN=localhost -keyout server.key "
             "-out server.csr >/dev/null 2>&1 && printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\\nkeyUsage=critical,digitalSignature\\n"
             "extendedKeyUsage=serverAuth\\n' > ext.cnf && openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial "
             "-days 2 -extfile ext.cnf -out server.pem >/dev/null 2>&1",
             b->dir);
    b->has_tls = sh(cmd) == 0;
    snprintf(b->ca, sizeof b->ca, "%s/ca.pem", b->dir);
    b->tcp_port = free_port(SOCK_STREAM);
    uint16_t tls = free_port(SOCK_STREAM);
    b->sn_port = free_port(SOCK_DGRAM);
    snprintf(b->tcp, sizeof b->tcp, "mqtt://127.0.0.1:%u", b->tcp_port);
    snprintf(b->tls, sizeof b->tls, "mqtts://localhost:%u", tls);
    snprintf(b->unix_url, sizeof b->unix_url, "unix://%s/mqtt.sock", b->dir);
    snprintf(b->cfg, sizeof b->cfg, "%s/indimq.toml", b->dir);
    FILE *f = fopen(b->cfg, "w");
    fprintf(f,
            "[broker]\nallow_anonymous = true\nsys_interval_secs = 0\nresponse_information = \"responses/{client_id}\"\n\n"
            "[tls]\nkey_exchange = \"%s\"\n\n"
            "[[listeners]]\nname = \"tcp\"\ntype = \"tcp\"\nbind = \"127.0.0.1:%u\"\n\n"
            "[[listeners]]\nname = \"unix\"\ntype = \"unix\"\nsocket = \"%s/mqtt.sock\"\n\n"
            "[persistence]\npath = \"%s/data.redb\"\n\n"
            "[mqttsn]\nbind = \"127.0.0.1:%u\"\nmax_qos = 2\nretry_ms = 500\n\n[mqttsn.predefined]\n100 = \"plant/line1/temperature\"\n",
            key_exchange, b->tcp_port, b->dir, b->dir, b->sn_port);
    if (b->has_tls)
        fprintf(f, "\n[[listeners]]\nname = \"tls\"\ntype = \"tls\"\nbind = \"127.0.0.1:%u\"\ncert = \"%s/server.pem\"\nkey = \"%s/server.key\"\n",
                tls, b->dir, b->dir);
    fclose(f);
    broker_spawn(b);
    return true;
}

#endif
