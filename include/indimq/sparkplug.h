/*
 * IndiMQ C client: Sparkplug B payloads and edge nodes.
 *
 * The payload codec writes and reads the Sparkplug B protobuf directly (no
 * protobuf library). Scalar metrics only: datasets, templates and property
 * sets are skipped when decoding.
 *
 * indimq_sp_node takes care of the parts of Sparkplug B 3.0 that are easy to
 * get wrong: NDEATH as the MQTT will with a bdSeq that goes up per
 * connection; NBIRTH with bdSeq and "Node Control/Rebirth"; the seq counter
 * across NDATA, DBIRTH, DDATA and DDEATH; rebirth on reconnect and on an NCMD
 * rebirth request; no stale data (publishing while offline fails).
 */
#ifndef INDIMQ_SPARKPLUG_H
#define INDIMQ_SPARKPLUG_H

#include "indimq/indimq.h"

#ifdef __cplusplus
extern "C" {
#endif

enum {
    INDIMQ_SP_INT8 = 1, INDIMQ_SP_INT16, INDIMQ_SP_INT32, INDIMQ_SP_INT64, INDIMQ_SP_UINT8, INDIMQ_SP_UINT16,
    INDIMQ_SP_UINT32, INDIMQ_SP_UINT64, INDIMQ_SP_FLOAT, INDIMQ_SP_DOUBLE, INDIMQ_SP_BOOLEAN, INDIMQ_SP_STRING,
    INDIMQ_SP_DATETIME, INDIMQ_SP_TEXT, INDIMQ_SP_UUID, INDIMQ_SP_DATASET, INDIMQ_SP_BYTES, INDIMQ_SP_FILE, INDIMQ_SP_TEMPLATE
};

typedef struct {
    indimq_bytes name;     /* empty when only an alias is used */
    bool has_alias;
    uint64_t alias;
    uint64_t timestamp;    /* ms since the epoch; 0 = now (when encoding) */
    uint32_t datatype;     /* INDIMQ_SP_* */
    bool is_null;
    union {
        int64_t i;         /* INT8..INT64 */
        uint64_t u;        /* UINT8..UINT64, DATETIME */
        float f;
        double d;
        bool b;
        indimq_bytes s;    /* STRING, TEXT, UUID, BYTES, FILE */
    } v;
} indimq_sp_metric;

/* Metric constructors (name is a C string, kept by pointer). */
indimq_sp_metric indimq_sp_int(const char *name, uint32_t datatype, int64_t v);
indimq_sp_metric indimq_sp_uint(const char *name, uint32_t datatype, uint64_t v);
indimq_sp_metric indimq_sp_float(const char *name, float v);
indimq_sp_metric indimq_sp_double(const char *name, double v);
indimq_sp_metric indimq_sp_bool(const char *name, bool v);
indimq_sp_metric indimq_sp_string(const char *name, const char *v);
indimq_sp_metric indimq_sp_bytes(const char *name, const void *data, size_t len);

uint64_t indimq_sp_now_ms(void);

/* Encode a payload. seq may be NULL (NDEATH). Returns the length or INDIMQ_ERR_NOMEM. */
int indimq_sp_encode(uint8_t *buf, size_t cap, uint64_t timestamp, const uint64_t *seq, const indimq_sp_metric *m, size_t n);

typedef struct {
    uint64_t timestamp;
    bool has_seq;
    uint64_t seq;
    size_t metric_count; /* may exceed max_metrics; only the first max_metrics are filled in */
} indimq_sp_payload;

/* Decode a payload; metric names and strings point into buf. */
int indimq_sp_decode(const uint8_t *buf, size_t len, indimq_sp_payload *p, indimq_sp_metric *metrics, size_t max_metrics);

/* ---------------------------------------------------------------- edge node */

typedef struct indimq_sp_node indimq_sp_node;

/* An NCMD (device == NULL) or DCMD. Rebirth requests are handled by the node. */
typedef void (*indimq_sp_command_cb)(indimq_sp_node *node, const char *device, const indimq_sp_metric *metrics, size_t n, void *user);

typedef struct {
    const char *group_id;
    const char *edge_node_id;
    /* Broker settings (url, credentials, tls, keep_alive, reconnect, ...). The
     * node sets client_id (if empty: "<group>-<node>"), the will, clean_start
     * and queue_when_offline = false. on_event is still called. */
    indimq_options client;
    indimq_sp_command_cb on_command;
    void *user;
    size_t max_metrics; /* per decoded command, default 64 */
} indimq_sp_node_options;

void indimq_sp_node_options_init(indimq_sp_node_options *o);
int indimq_sp_node_create(indimq_sp_node **out, const indimq_sp_node_options *o);
/* Connect and subscribe to NCMD and DCMD. Then call indimq_sp_node_birth, and
 * run the client (indimq_start or indimq_poll on indimq_sp_node_client()). */
int indimq_sp_node_connect(indimq_sp_node *node);
indimq_client *indimq_sp_node_client(indimq_sp_node *node);
uint64_t indimq_sp_node_bdseq(indimq_sp_node *node);
bool indimq_sp_node_is_born(indimq_sp_node *node);

/* NBIRTH with these metrics (bdSeq and Node Control/Rebirth are added). They
 * are kept and sent again on every rebirth. */
int indimq_sp_node_birth(indimq_sp_node *node, const indimq_sp_metric *m, size_t n);
int indimq_sp_node_data(indimq_sp_node *node, const indimq_sp_metric *m, size_t n);
int indimq_sp_node_rebirth(indimq_sp_node *node);
int indimq_sp_device_birth(indimq_sp_node *node, const char *device_id, const indimq_sp_metric *m, size_t n);
int indimq_sp_device_data(indimq_sp_node *node, const char *device_id, const indimq_sp_metric *m, size_t n);
int indimq_sp_device_death(indimq_sp_node *node, const char *device_id);
/* Publish NDEATH and disconnect (a clean disconnect suppresses the will). */
int indimq_sp_node_disconnect(indimq_sp_node *node);
void indimq_sp_node_destroy(indimq_sp_node *node);

#ifdef __cplusplus
}
#endif
#endif
