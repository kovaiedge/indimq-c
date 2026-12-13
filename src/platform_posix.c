/* POSIX platform: sockets, OpenSSL (optional), pthreads, clock. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#include "indimq/indimq.h"

#ifdef INDIMQ_WITH_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#endif

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* ---------------------------------------------------------------- time, random */

uint64_t indimq_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

uint32_t indimq_random(void) {
    static uint64_t s;
    static pthread_mutex_t m = PTHREAD_MUTEX_INITIALIZER;
    pthread_mutex_lock(&m);
    if (!s) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        s = ((uint64_t)ts.tv_nsec << 20) ^ (uint64_t)ts.tv_sec ^ ((uint64_t)getpid() << 40) ^ (uint64_t)(uintptr_t)&ts;
        if (!s) s = 0x9E3779B97F4A7C15ull;
    }
    s ^= s << 13;
    s ^= s >> 7;
    s ^= s << 17;
    uint32_t r = (uint32_t)(s >> 32);
    pthread_mutex_unlock(&m);
    return r;
}

void indimq_sleep_ms(uint32_t ms) {
    struct timespec ts = {(time_t)(ms / 1000), (long)(ms % 1000) * 1000000L};
    while (nanosleep(&ts, &ts) && errno == EINTR) {
    }
}

/* ---------------------------------------------------------------- locks and threads */

struct indimq_lock {
    pthread_mutex_t m;
    pthread_cond_t cv;
};

indimq_lock *indimq_lock_new(void) {
    indimq_lock *l = INDIMQ_MALLOC(sizeof *l);
    if (!l) return NULL;
    pthread_mutexattr_t a;
    pthread_mutexattr_init(&a);
    pthread_mutexattr_settype(&a, PTHREAD_MUTEX_RECURSIVE);
    pthread_mutex_init(&l->m, &a);
    pthread_mutexattr_destroy(&a);
    pthread_condattr_t ca;
    pthread_condattr_init(&ca);
#if !defined(__APPLE__)
    pthread_condattr_setclock(&ca, CLOCK_MONOTONIC);
#endif
    pthread_cond_init(&l->cv, &ca);
    pthread_condattr_destroy(&ca);
    return l;
}

void indimq_lock_free(indimq_lock *l) {
    pthread_cond_destroy(&l->cv);
    pthread_mutex_destroy(&l->m);
    INDIMQ_FREE(l);
}

void indimq_lock_acquire(indimq_lock *l) { pthread_mutex_lock(&l->m); }
void indimq_lock_release(indimq_lock *l) { pthread_mutex_unlock(&l->m); }
void indimq_lock_notify(indimq_lock *l) { pthread_cond_broadcast(&l->cv); }

void indimq_lock_wait(indimq_lock *l, uint32_t timeout_ms) {
    struct timespec ts;
#if defined(__APPLE__)
    clock_gettime(CLOCK_REALTIME, &ts);
#else
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    ts.tv_sec += timeout_ms / 1000;
    ts.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000L;
    }
    pthread_cond_timedwait(&l->cv, &l->m, &ts);
}

typedef struct {
    void (*fn)(void *);
    void *arg;
} thread_arg;

static void *thread_main(void *p) {
    thread_arg a = *(thread_arg *)p;
    INDIMQ_FREE(p);
    a.fn(a.arg);
    return NULL;
}

int indimq_thread_start(void **thread, void (*fn)(void *), void *arg) {
    pthread_t *t = INDIMQ_MALLOC(sizeof *t);
    thread_arg *a = INDIMQ_MALLOC(sizeof *a);
    if (!t || !a) {
        INDIMQ_FREE(t);
        INDIMQ_FREE(a);
        return INDIMQ_ERR_NOMEM;
    }
    a->fn = fn;
    a->arg = arg;
    if (pthread_create(t, NULL, thread_main, a)) {
        INDIMQ_FREE(t);
        INDIMQ_FREE(a);
        return INDIMQ_ERR_IO;
    }
    *thread = t;
    return INDIMQ_OK;
}

void indimq_thread_join(void *thread) {
    if (!thread) return;
    pthread_join(*(pthread_t *)thread, NULL);
    INDIMQ_FREE(thread);
}

/* ---------------------------------------------------------------- sockets */

typedef struct {
    int fd;
#ifdef INDIMQ_WITH_OPENSSL
    SSL_CTX *ctx;
    SSL *ssl;
#endif
    volatile bool pending; /* TLS has decrypted bytes buffered */
} conn_t;

static int poll_fd(int fd, short ev, uint32_t timeout_ms) {
    struct pollfd p = {fd, ev, 0};
    for (;;) {
        int r = poll(&p, 1, (int)timeout_ms);
        if (r < 0 && errno == EINTR) continue;
        if (r < 0) return INDIMQ_ERR_IO;
        if (r == 0) return 0;
        return 1;
    }
}

static void set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, fl | O_NONBLOCK);
#ifdef SO_NOSIGPIPE
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
}

static int connect_fd(int fd, const struct sockaddr *a, socklen_t len, uint32_t timeout_ms) {
    set_nonblock(fd);
    if (connect(fd, a, len) == 0) return INDIMQ_OK;
    if (errno != EINPROGRESS) return INDIMQ_ERR_IO;
    if (poll_fd(fd, POLLOUT, timeout_ms) <= 0) return INDIMQ_ERR_TIMEOUT;
    int err = 0;
    socklen_t el = sizeof err;
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &el) || err) return INDIMQ_ERR_IO;
    return INDIMQ_OK;
}

static int tcp_connect(const char *host, uint16_t port, uint32_t timeout_ms, int *out) {
    char ps[8];
    snprintf(ps, sizeof ps, "%u", port);
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, ps, &hints, &res) || !res) return INDIMQ_ERR_IO;
    int rc = INDIMQ_ERR_IO;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        rc = connect_fd(fd, ai->ai_addr, ai->ai_addrlen, timeout_ms);
        if (rc == INDIMQ_OK) {
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
            *out = fd;
            break;
        }
        close(fd);
    }
    freeaddrinfo(res);
    return rc;
}

#ifdef INDIMQ_WITH_OPENSSL
static int tls_setup(conn_t *c, const char *host, const indimq_tls *t, uint32_t timeout_ms) {
    c->ctx = SSL_CTX_new(TLS_client_method());
    if (!c->ctx) return INDIMQ_ERR_TLS;
    SSL_CTX_set_min_proto_version(c->ctx, TLS1_2_VERSION);
    SSL_CTX_set_verify(c->ctx, SSL_VERIFY_PEER, NULL);
    if (t->ca_file) {
        if (SSL_CTX_load_verify_locations(c->ctx, t->ca_file, NULL) != 1) return INDIMQ_ERR_TLS;
    } else if (SSL_CTX_set_default_verify_paths(c->ctx) != 1) {
        return INDIMQ_ERR_TLS;
    }
    if (t->cert_file) {
        if (SSL_CTX_use_certificate_chain_file(c->ctx, t->cert_file) != 1) return INDIMQ_ERR_TLS;
        if (SSL_CTX_use_PrivateKey_file(c->ctx, t->key_file ? t->key_file : t->cert_file, SSL_FILETYPE_PEM) != 1) return INDIMQ_ERR_TLS;
    }
    switch (t->key_exchange) {
    case INDIMQ_KX_CLASSIC:
        if (SSL_CTX_set1_groups_list(c->ctx, "X25519:P-256:P-384") != 1) return INDIMQ_ERR_TLS;
        break;
    case INDIMQ_KX_HYBRID:
        if (SSL_CTX_set1_groups_list(c->ctx, "X25519MLKEM768:X25519:P-256:P-384") != 1) return INDIMQ_ERR_UNSUPPORTED;
        break;
    case INDIMQ_KX_PQ_ONLY:
        if (SSL_CTX_set1_groups_list(c->ctx, "X25519MLKEM768:SecP256r1MLKEM768:MLKEM768") != 1) return INDIMQ_ERR_UNSUPPORTED;
        SSL_CTX_set_min_proto_version(c->ctx, TLS1_3_VERSION);
        break;
    default:
        break;
    }
    ERR_clear_error();
    c->ssl = SSL_new(c->ctx);
    if (!c->ssl) return INDIMQ_ERR_TLS;
    const char *name = t->server_name ? t->server_name : host;
    SSL_set_tlsext_host_name(c->ssl, name);
    if (SSL_set1_host(c->ssl, name) != 1) return INDIMQ_ERR_TLS;
    SSL_set_fd(c->ssl, c->fd);
    uint64_t deadline = indimq_now_ms() + timeout_ms;
    for (;;) {
        int r = SSL_connect(c->ssl);
        if (r == 1) return INDIMQ_OK;
        int e = SSL_get_error(c->ssl, r);
        uint64_t now = indimq_now_ms();
        if (now >= deadline) return INDIMQ_ERR_TIMEOUT;
        if (e == SSL_ERROR_WANT_READ) {
            if (poll_fd(c->fd, POLLIN, (uint32_t)(deadline - now)) <= 0) return INDIMQ_ERR_TIMEOUT;
        } else if (e == SSL_ERROR_WANT_WRITE) {
            if (poll_fd(c->fd, POLLOUT, (uint32_t)(deadline - now)) <= 0) return INDIMQ_ERR_TIMEOUT;
        } else {
            return INDIMQ_ERR_TLS;
        }
    }
}
#endif

static void p_close(void *conn) {
    conn_t *c = conn;
    if (!c) return;
#ifdef INDIMQ_WITH_OPENSSL
    if (c->ssl) {
        SSL_shutdown(c->ssl);
        SSL_free(c->ssl);
    }
    if (c->ctx) SSL_CTX_free(c->ctx);
#endif
    if (c->fd >= 0) close(c->fd);
    INDIMQ_FREE(c);
}

static int p_open(void *ctx, const indimq_endpoint *ep, const indimq_tls *tls, uint32_t timeout_ms, void **out) {
    (void)ctx;
    conn_t *c = INDIMQ_MALLOC(sizeof *c);
    if (!c) return INDIMQ_ERR_NOMEM;
    memset(c, 0, sizeof *c);
    c->fd = -1;
    int rc;
    if (ep->scheme == INDIMQ_SCHEME_UNIX) {
        struct sockaddr_un a;
        memset(&a, 0, sizeof a);
        a.sun_family = AF_UNIX;
        if (strlen(ep->path) >= sizeof a.sun_path) {
            INDIMQ_FREE(c);
            return INDIMQ_ERR_INVALID;
        }
        strcpy(a.sun_path, ep->path);
        c->fd = socket(AF_UNIX, SOCK_STREAM, 0);
        rc = c->fd < 0 ? INDIMQ_ERR_IO : connect_fd(c->fd, (struct sockaddr *)&a, sizeof a, timeout_ms);
    } else {
        rc = tcp_connect(ep->host, ep->port, timeout_ms, &c->fd);
    }
    if (rc == INDIMQ_OK && ep->scheme == INDIMQ_SCHEME_TLS) {
#ifdef INDIMQ_WITH_OPENSSL
        static bool once;
        if (!once) {
            once = true;
            struct sigaction sa;
            if (sigaction(SIGPIPE, NULL, &sa) == 0 && sa.sa_handler == SIG_DFL) signal(SIGPIPE, SIG_IGN);
        }
        rc = tls_setup(c, ep->host, tls, timeout_ms);
#else
        (void)tls;
        rc = INDIMQ_ERR_UNSUPPORTED;
#endif
    }
    if (rc != INDIMQ_OK) {
        p_close(c);
        return rc;
    }
    *out = c;
    return INDIMQ_OK;
}

static int p_wait(void *conn, uint32_t timeout_ms) {
    conn_t *c = conn;
    if (c->pending) return 1;
    int r = poll_fd(c->fd, POLLIN, timeout_ms);
    return r;
}

static int p_read(void *conn, uint8_t *buf, size_t len) {
    conn_t *c = conn;
    if (!len) return 0;
#ifdef INDIMQ_WITH_OPENSSL
    if (c->ssl) {
        ERR_clear_error();
        int n = SSL_read(c->ssl, buf, len > INT32_MAX ? INT32_MAX : (int)len);
        if (n > 0) {
            c->pending = SSL_pending(c->ssl) > 0;
            return n;
        }
        c->pending = false;
        int e = SSL_get_error(c->ssl, n);
        return (e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE) ? 0 : INDIMQ_ERR_IO;
    }
#endif
    for (;;) {
        ssize_t n = recv(c->fd, buf, len, 0);
        if (n > 0) return (int)n;
        if (n == 0) return INDIMQ_ERR_IO;
        if (errno == EINTR) continue;
        return (errno == EAGAIN || errno == EWOULDBLOCK) ? 0 : INDIMQ_ERR_IO;
    }
}

static int p_write(void *conn, const uint8_t *buf, size_t len, uint32_t timeout_ms) {
    conn_t *c = conn;
    uint64_t deadline = indimq_now_ms() + timeout_ms;
    size_t off = 0;
    while (off < len) {
        short want = POLLOUT;
#ifdef INDIMQ_WITH_OPENSSL
        if (c->ssl) {
            ERR_clear_error();
            size_t chunk = len - off > INT32_MAX ? INT32_MAX : len - off;
            int n = SSL_write(c->ssl, buf + off, (int)chunk);
            if (n > 0) {
                off += (size_t)n;
                continue;
            }
            int e = SSL_get_error(c->ssl, n);
            if (e == SSL_ERROR_WANT_READ) want = POLLIN;
            else if (e != SSL_ERROR_WANT_WRITE) return INDIMQ_ERR_IO;
        } else
#endif
        {
            ssize_t n = send(c->fd, buf + off, len - off, MSG_NOSIGNAL);
            if (n > 0) {
                off += (size_t)n;
                continue;
            }
            if (n < 0 && errno == EINTR) continue;
            if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) return INDIMQ_ERR_IO;
        }
        uint64_t now = indimq_now_ms();
        if (now >= deadline || poll_fd(c->fd, want, (uint32_t)(deadline - now)) <= 0) return INDIMQ_ERR_TIMEOUT;
    }
    return (int)len;
}

static const indimq_net posix_net = {NULL, p_open, p_wait, p_read, p_write, p_close};

const indimq_net *indimq_net_default(void) { return &posix_net; }

/* ---------------------------------------------------------------- UDP */

static int u_open(void *ctx, const char *host, uint16_t port, void **sock) {
    (void)ctx;
    char ps[8];
    snprintf(ps, sizeof ps, "%u", port);
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    if (getaddrinfo(host, ps, &hints, &res) || !res) return INDIMQ_ERR_IO;
    int fd = socket(res->ai_family, SOCK_DGRAM, 0);
    if (fd < 0 || connect(fd, res->ai_addr, res->ai_addrlen)) {
        if (fd >= 0) close(fd);
        freeaddrinfo(res);
        return INDIMQ_ERR_IO;
    }
    freeaddrinfo(res);
    int *p = INDIMQ_MALLOC(sizeof *p);
    if (!p) {
        close(fd);
        return INDIMQ_ERR_NOMEM;
    }
    *p = fd;
    *sock = p;
    return INDIMQ_OK;
}

static int u_send(void *sock, const uint8_t *buf, size_t len) {
    ssize_t n = send(*(int *)sock, buf, len, MSG_NOSIGNAL);
    return n < 0 ? INDIMQ_ERR_IO : (int)n;
}

static int u_recv(void *sock, uint8_t *buf, size_t cap, uint32_t timeout_ms) {
    int fd = *(int *)sock;
    int r = poll_fd(fd, POLLIN, timeout_ms);
    if (r <= 0) return r;
    ssize_t n = recv(fd, buf, cap, 0);
    if (n < 0) return (errno == EAGAIN || errno == ECONNREFUSED) ? 0 : INDIMQ_ERR_IO;
    return (int)n;
}

static void u_close(void *sock) {
    if (!sock) return;
    close(*(int *)sock);
    INDIMQ_FREE(sock);
}

static const indimq_udp posix_udp = {NULL, u_open, u_send, u_recv, u_close};

const indimq_udp *indimq_udp_default(void) { return &posix_udp; }
