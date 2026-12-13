/* Tiny test helpers. */
#ifndef CHECK_H
#define CHECK_H
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int check_failures;
#define CHECK(cond)                                                                    \
    do {                                                                               \
        if (!(cond)) {                                                                 \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);   \
            exit(1);                                                                   \
        }                                                                              \
    } while (0)
#define CHECK_RC(expr)                                                                                   \
    do {                                                                                                 \
        int rc_ = (expr);                                                                                \
        if (rc_ != 0) {                                                                                  \
            fprintf(stderr, "%s:%d: %s returned %d (%s)\n", __FILE__, __LINE__, #expr, rc_, indimq_strerror(rc_)); \
            exit(1);                                                                                     \
        }                                                                                                \
    } while (0)
#define RUN(fn)                                  \
    do {                                         \
        fprintf(stderr, "test %s ... ", #fn);    \
        fn();                                    \
        fprintf(stderr, "ok\n");                 \
    } while (0)
#endif
