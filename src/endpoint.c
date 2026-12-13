/* URL parsing (shared by every platform). */
#include <stdlib.h>
#include <string.h>

#include "indimq/indimq.h"

int indimq_endpoint_parse(const char *url, indimq_endpoint *ep) {
    if (!url || !ep) return INDIMQ_ERR_INVALID;
    memset(ep, 0, sizeof *ep);
    const char *rest = strstr(url, "://");
    size_t slen = rest ? (size_t)(rest - url) : 0;
    rest = rest ? rest + 3 : url;
    uint16_t def = 1883;
    if (!slen || (slen == 4 && !strncmp(url, "mqtt", 4)) || (slen == 3 && !strncmp(url, "tcp", 3))) {
        ep->scheme = INDIMQ_SCHEME_TCP;
    } else if ((slen == 5 && !strncmp(url, "mqtts", 5)) || (slen == 3 && (!strncmp(url, "ssl", 3) || !strncmp(url, "tls", 3)))) {
        ep->scheme = INDIMQ_SCHEME_TLS;
        def = 8883;
    } else if (slen == 4 && !strncmp(url, "unix", 4)) {
        ep->scheme = INDIMQ_SCHEME_UNIX;
        size_t n = strlen(rest);
        if (!n || n >= sizeof ep->path) return INDIMQ_ERR_INVALID;
        memcpy(ep->path, rest, n + 1);
        return INDIMQ_OK;
    } else if ((slen == 2 && !strncmp(url, "ws", 2)) || (slen == 3 && !strncmp(url, "wss", 3)) ||
               (slen == 4 && !strncmp(url, "quic", 4))) {
        return INDIMQ_ERR_UNSUPPORTED;
    } else {
        return INDIMQ_ERR_INVALID;
    }
    const char *end = rest + strcspn(rest, "/?");
    const char *at = memchr(rest, '@', (size_t)(end - rest));
    if (at) rest = at + 1;
    const char *host = rest, *hend, *port = NULL;
    if (*rest == '[') {
        host = rest + 1;
        hend = memchr(host, ']', (size_t)(end - host));
        if (!hend) return INDIMQ_ERR_INVALID;
        if (hend + 1 < end && hend[1] == ':') port = hend + 2;
    } else {
        const char *colon = NULL;
        for (const char *p = rest; p < end; p++)
            if (*p == ':') colon = p;
        hend = colon ? colon : end;
        if (colon) port = colon + 1;
    }
    size_t hl = (size_t)(hend - host);
    if (!hl || hl >= sizeof ep->host) return INDIMQ_ERR_INVALID;
    memcpy(ep->host, host, hl);
    ep->host[hl] = 0;
    ep->port = def;
    if (port) {
        char *e;
        long v = strtol(port, &e, 10);
        if (e == port || e != end || v <= 0 || v > 65535) return INDIMQ_ERR_INVALID;
        ep->port = (uint16_t)v;
    }
    return INDIMQ_OK;
}
