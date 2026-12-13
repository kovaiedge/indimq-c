/*
 * IndiMQ C client: platform layer.
 *
 * Everything the client needs from the operating system is here, so it can
 * be ported to Zephyr, FreeRTOS, ESP-IDF or bare metal by implementing these
 * functions (see docs/porting.md). src/platform_posix.c implements them for
 * Linux, macOS and other POSIX systems, with OpenSSL for TLS.
 */
#ifndef INDIMQ_PLATFORM_H
#define INDIMQ_PLATFORM_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ---------------------------------------------------------------- memory */

#ifndef INDIMQ_MALLOC
#include <stdlib.h>
#define INDIMQ_MALLOC(n) malloc(n)
#define INDIMQ_FREE(p) free(p)
#endif

/* ---------------------------------------------------------------- endpoints and TLS */

enum { INDIMQ_SCHEME_TCP, INDIMQ_SCHEME_TLS, INDIMQ_SCHEME_UNIX };

typedef struct {
    int scheme;
    char host[256];
    uint16_t port;
    char path[108]; /* unix socket path */
} indimq_endpoint;

/* "mqtt://host:1883", "mqtts://host:8883", "unix:///path" or "host:port".
 * ws:// and wss:// are not supported by the C client. */
int indimq_endpoint_parse(const char *url, indimq_endpoint *ep);

enum {
    INDIMQ_KX_DEFAULT = 0, /* the TLS library's default (hybrid post-quantum on OpenSSL 3.5+) */
    INDIMQ_KX_CLASSIC,     /* X25519, P-256, P-384 */
    INDIMQ_KX_HYBRID,      /* X25519MLKEM768 first, classic fallback; needs OpenSSL 3.5+ */
    INDIMQ_KX_PQ_ONLY      /* ML-KEM groups only, TLS 1.3; needs OpenSSL 3.5+ */
};

typedef struct {
    const char *ca_file;     /* PEM; NULL = system roots */
    const char *cert_file;   /* client certificate (mutual TLS) */
    const char *key_file;
    const char *server_name; /* name to verify; NULL = URL host */
    int key_exchange;        /* INDIMQ_KX_* */
} indimq_tls;

/* ---------------------------------------------------------------- network */

/* A byte stream to the broker. Return values: bytes (> 0), 0 = would block
 * or timeout, negative = INDIMQ_ERR_*. */
typedef struct indimq_net {
    void *ctx;
    int (*open)(void *ctx, const indimq_endpoint *ep, const indimq_tls *tls, uint32_t timeout_ms, void **conn);
    /* Wait until data can be read: 1 readable, 0 timeout, < 0 error. */
    int (*wait)(void *conn, uint32_t timeout_ms);
    /* Read what is available without blocking: bytes, 0 none, < 0 closed / error. */
    int (*read)(void *conn, uint8_t *buf, size_t len);
    /* Write everything or fail: len on success, < 0 on error. */
    int (*write)(void *conn, const uint8_t *buf, size_t len, uint32_t timeout_ms);
    void (*close)(void *conn);
} indimq_net;

/* The default network for this platform (POSIX sockets + OpenSSL), or NULL
 * if the library was built without one. */
const indimq_net *indimq_net_default(void);

/* Datagrams, for MQTT-SN. */
typedef struct indimq_udp {
    void *ctx;
    int (*open)(void *ctx, const char *host, uint16_t port, void **sock);
    int (*send)(void *sock, const uint8_t *buf, size_t len);
    /* Receive one datagram: bytes, 0 on timeout, < 0 on error. */
    int (*recv)(void *sock, uint8_t *buf, size_t cap, uint32_t timeout_ms);
    void (*close)(void *sock);
} indimq_udp;

const indimq_udp *indimq_udp_default(void);

/* ---------------------------------------------------------------- time, randomness, threads */

uint64_t indimq_now_ms(void);   /* monotonic milliseconds */
uint32_t indimq_random(void);   /* not cryptographic; for jitter and ids */
void indimq_sleep_ms(uint32_t ms);

/* A recursive mutex and a condition variable. Platforms without threads may
 * implement these as no-ops (then indimq_start() is unavailable). */
typedef struct indimq_lock indimq_lock;
indimq_lock *indimq_lock_new(void);
void indimq_lock_free(indimq_lock *l);
void indimq_lock_acquire(indimq_lock *l);
void indimq_lock_release(indimq_lock *l);
/* Release the lock, wait up to timeout_ms for indimq_lock_notify(), re-acquire. */
void indimq_lock_wait(indimq_lock *l, uint32_t timeout_ms);
void indimq_lock_notify(indimq_lock *l);

/* Run fn(arg) on a new thread; returns INDIMQ_ERR_UNSUPPORTED without threads. */
int indimq_thread_start(void **thread, void (*fn)(void *), void *arg);
void indimq_thread_join(void *thread);

#ifdef __cplusplus
}
#endif
#endif
