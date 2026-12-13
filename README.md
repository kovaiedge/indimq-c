# indimq-c

An MQTT 3.1.1 and 5 client library in C11, from the [IndiMQ](https://github.com/kovaiedge/IndiMQ) project.
It works with any MQTT broker. It runs on Linux and macOS out of the box, and on Zephyr, FreeRTOS or bare
metal through a small platform layer.

- **Footprint:** the core (codec + client) is 22 KB of code, measured on x86-64 with `-Os`. Sparkplug B and
  MQTT-SN together add 19 KB. Buffers are allocated once, with sizes you choose.
- **Dependencies:** libc and pthreads. OpenSSL is optional, for TLS.
- **Threading:** run the client on a background thread (`indimq_start`), or call `indimq_poll` from your
  own loop.

## Features

| | |
| --- | --- |
| **Protocol** | MQTT 3.1.1 and 5: QoS 0/1/2 both ways, retained messages, will, MQTT 5 properties and user properties, server-assigned client ids. |
| **Transports** | `mqtt://`, `mqtts://` (OpenSSL; mutual TLS; post-quantum key exchange on OpenSSL 3.5+), `unix://`. |
| **Reconnect** | Backoff with jitter. The client subscribes again when the server lost the session, and resends unacknowledged messages with DUP when the session was kept. |
| **Outbox** | A fixed-size buffer for queued and in-flight messages. Messages published while offline go out after reconnecting, in order. |
| **Request/response** | MQTT 5 response topic and correlation data: `indimq_request`, `indimq_respond`. |
| **Sparkplug B** | Payload codec (no protobuf library) and an edge node that handles bdSeq, seq, the NDEATH will and rebirths. |
| **MQTT-SN** | A UDP client with topic registration, predefined and short topics, QoS -1 to 2, sleep and wake, and keep-alive with reconnect. |

## Build

```sh
cmake -S . -B build && cmake --build build
cmake --install build            # headers, libindimq, CMake package indimq-c
```

| CMake option | Default | |
| --- | --- | --- |
| `INDIMQ_WITH_OPENSSL` | `ON` | `mqtts://` |
| `INDIMQ_WITH_POSIX` | `ON` | POSIX platform layer; turn off when porting |
| `INDIMQ_BUILD_TESTS`, `INDIMQ_BUILD_EXAMPLES` | top-level builds only | |
| `INDIMQ_WERROR` | `OFF` | |

In your CMake project, use either of these:

```cmake
find_package(indimq-c REQUIRED)      # after cmake --install
# or: add_subdirectory(indimq-c)  /  FetchContent_Declare(indimq-c GIT_REPOSITORY ...)
target_link_libraries(app PRIVATE indimq::indimq)
```

## Quick start

```c
#include "indimq/indimq.h"

static void on_message(indimq_client *c, const indimq_message *m, void *user) {
    printf("%.*s = %.*s\n", (int)m->topic.len, m->topic.data, (int)m->payload.len, m->payload.data);
}

int main(void) {
    indimq_options o;
    indimq_options_init(&o);
    o.url = "mqtt://localhost:1883";
    o.client_id = "sensor-1";
    o.on_message = on_message;

    indimq_client *c;
    if (indimq_client_create(&c, &o) || indimq_connect(c)) return 1;
    indimq_subscribe(c, "cmd/#", 1, NULL, NULL, NULL);
    indimq_start(c);                                   /* background thread */

    uint32_t tok;
    indimq_publish(c, "plant/line1/temperature", "21.5", 4, 1, false, NULL, &tok);
    int rc = indimq_wait(c, tok, 5000);                /* INDIMQ_OK once the PUBACK arrives */

    indimq_disconnect(c);
    indimq_client_destroy(c);
}
```

**Results.** Every call returns `INDIMQ_OK` (0) or a negative `INDIMQ_ERR_*`; `indimq_strerror()` gives
the text. Publish, subscribe and unsubscribe hand back a token. Use it in one of two ways:

- **Wait:** `indimq_wait(c, token, timeout)` waits for the result.
- **Callback:** set `on_complete` to be told instead.

Results by QoS:

- **QoS 0:** complete when written.
- **QoS 1:** complete on PUBACK.
- **QoS 2:** complete on PUBCOMP.

A refused message gives `INDIMQ_ERR_REJECTED`, and `indimq_last_reason()` returns the reason code.

**Without threads:** skip `indimq_start` and call `indimq_poll(c, timeout_ms)` from your main loop. It
reads, sends keep-alive pings, sends queued messages and reconnects. `indimq_wait` calls it for you in this
mode.

**Callbacks** run on the client's thread, with the client locked.

- You can publish or subscribe from inside a callback.
- Don't wait inside one: `indimq_wait` and `indimq_request` return `INDIMQ_ERR_INVALID` there, because
  waiting would deadlock.
- Message views (`indimq_bytes`) are valid only during the callback, so copy what you keep.

### Memory

Buffers are allocated once, in `indimq_client_create`:

| Option | Default | Holds |
| --- | --- | --- |
| `max_packet_size` | 64 KiB | The largest incoming packet. |
| `outbox_size` | 256 KiB | Queued plus unacknowledged outgoing messages. When it is full, publishing returns `INDIMQ_ERR_NOMEM`. |
| `max_subscriptions` | 32 | Subscription slots. |
| `receive_maximum` | 16 | Incoming QoS 2 tracking. |

Other allocations:

- `indimq_subscribe` copies the filter string.
- `indimq_request` copies the reply.

All of them go through `INDIMQ_MALLOC` and `INDIMQ_FREE`, which you can redefine.

### Reconnect and the outbox

- **Reconnect:** set `reconnect`, `reconnect_min_ms` and `reconnect_max_ms`. The wait doubles between
  attempts, and jitter spreads clients out.
- **Session kept** (`clean_start = false` with `session_expiry`): after a reconnect, unacknowledged
  messages are resent with DUP set.
- **Session lost:** the client subscribes again and resends unacknowledged messages as new messages.
- **Publishing while offline:** messages wait in the outbox. Set `queue_when_offline = false` to get
  `INDIMQ_ERR_NOT_CONNECTED` instead.
- **Backpressure:** `indimq_set_paused(c, true)` stops reading from the network while keep-alive pings
  continue. Call it from any thread, for example when your own message queue is full.
- **Events:** `on_event` reports `INDIMQ_EV_CONNECTED` (with `session_present`), `DISCONNECTED`,
  `RECONNECTING` and `CLOSED`.

### TLS and post-quantum key exchange

```c
o.url = "mqtts://broker.example.com";
o.tls.ca_file = "ca.pem";                  /* NULL: system roots */
o.tls.cert_file = "device.pem";            /* mutual TLS */
o.tls.key_file = "device.key";
o.tls.key_exchange = INDIMQ_KX_HYBRID;     /* X25519MLKEM768 first */
```

| `key_exchange` | Behaviour |
| --- | --- |
| `INDIMQ_KX_DEFAULT` | OpenSSL's default. OpenSSL 3.5 and later already offer X25519MLKEM768. |
| `INDIMQ_KX_CLASSIC` | X25519, P-256, P-384. |
| `INDIMQ_KX_HYBRID` | Post-quantum first, classic fallback. Needs OpenSSL 3.5+; otherwise `INDIMQ_ERR_UNSUPPORTED`. |
| `INDIMQ_KX_PQ_ONLY` | ML-KEM groups only, TLS 1.3. Needs OpenSSL 3.5+. |

## Request / response

```c
indimq_reply r;
if (indimq_request(c, "svc/clock/now", "", 0, 5000, &r) == INDIMQ_OK) {
    printf("%s\n", (char *)r.payload);     /* NUL-terminated copy */
    indimq_reply_free(&r);
}
/* service side, in a message callback: */
indimq_respond(c, request, "12:00", 5, 0);
```

## Sparkplug B

```c
#include "indimq/sparkplug.h"

indimq_sp_node_options o;
indimq_sp_node_options_init(&o);
o.client.url = "mqtt://localhost:1883";
o.group_id = "plant1";
o.edge_node_id = "gateway-7";
o.on_command = on_command;                 /* NCMD / DCMD */

indimq_sp_node *node;
indimq_sp_node_create(&node, &o);
indimq_sp_node_connect(node);
indimq_start(indimq_sp_node_client(node));

indimq_sp_metric birth[] = {indimq_sp_double("Temperature", 21.5), indimq_sp_bool("Running", true)};
indimq_sp_node_birth(node, birth, 2);
indimq_sp_metric speed = indimq_sp_int("Speed", INDIMQ_SP_INT32, 1450);
indimq_sp_device_birth(node, "pump-1", &speed, 1);
indimq_sp_metric t = indimq_sp_double("Temperature", 21.7);
indimq_sp_node_data(node, &t, 1);
```

The node follows these Sparkplug B 3.0 rules for you:

- **Death certificate:** NDEATH is the MQTT will, rebuilt for every CONNECT. `bdSeq` goes up with every
  attempt, as the spec requires.
- **Birth:** NBIRTH carries `bdSeq` and `Node Control/Rebirth`.
- **Sequence numbers:** `seq` runs 0 to 255 across NBIRTH, NDATA, DBIRTH, DDATA and DDEATH.
- **Rebirth:** after a reconnect, and on an NCMD rebirth request, the node sends NBIRTH followed by every
  device's DBIRTH.
- **No stale data:** data is not queued while offline; `indimq_sp_node_data` returns
  `INDIMQ_ERR_NOT_CONNECTED`.
- **Clean shutdown:** `indimq_sp_node_disconnect` publishes NDEATH.

`indimq_sp_encode` and `indimq_sp_decode` also work on their own. They support the scalar types; datasets
and templates are not supported.

## MQTT-SN

```c
#include "indimq/mqttsn.h"

indimq_sn_options o;
indimq_sn_options_init(&o);
o.host = "10.0.0.1";
o.port = 1884;
o.client_id = "sensor-9";
o.on_message = on_message;

indimq_sn *sn;
indimq_sn_create(&sn, &o);
indimq_sn_connect(sn);
indimq_sn_publish(sn, "plant/line1/pressure", "1.2", 3, 1, false);   /* REGISTERed on first use */
indimq_sn_subscribe(sn, "cmd/sensor-9/#", 1);
for (;;) indimq_sn_poll(sn, 1000);                                  /* messages, keep-alive, reconnect */
```

- **Sleeping devices:** `indimq_sn_sleep()` tells the gateway to buffer messages, and `indimq_sn_wake()`
  collects them.
- **QoS -1:** `indimq_sn_publish_qos_neg1()` sends one datagram with no connection.
- **Threads:** the MQTT-SN client is single-threaded.
- **Datagram size:** set the largest datagram with `-DINDIMQ_SN_BUF=...` (default 1024).

## Porting (Zephyr, FreeRTOS, bare metal)

Build with `INDIMQ_WITH_POSIX=OFF` and implement the functions in `include/indimq/platform.h`:

- the clock, randomness and sleep;
- a lock and a condition variable (no-ops if you only use `indimq_poll`);
- the `indimq_net` functions over your TCP stack (and TLS, for example mbedTLS);
- optionally, `indimq_udp` for MQTT-SN.

See [docs/porting.md](docs/porting.md). The codec (`codec.h`) needs no platform at all.

## Tests

The tests start a real IndiMQ broker. Build one from the [IndiMQ repository](https://github.com/kovaiedge/IndiMQ):

```sh
cmake -S . -B build -DCMAKE_C_FLAGS="-fsanitize=address,undefined"
cmake --build build
INDIMQ_BIN=/path/to/indimqd ctest --test-dir build --output-on-failure
```

Without `INDIMQ_BIN`, only the codec tests run and the integration test is reported as skipped.

## Limits

- **No WebSocket or QUIC.** Use the Rust or Python clients for those.
- **No MQTT 5 enhanced authentication** (AUTH), and no outgoing topic aliases.
- **The outbox lives in RAM.** A store that survives restarts is planned.

License: MIT OR Apache-2.0.

## Community and support

- **Questions:** [GitHub Discussions](https://github.com/kovaiedge/IndiMQ/discussions/categories/q-a), searchable, so each answer helps the next person.
- **Chat:** [Discord](https://discord.gg/your-invite), with `#help`, `#edge-iot`, `#sparkplug` and `#clients`.
- **Bugs and feature requests:** [issues](https://github.com/kovaiedge/indimq-c/issues/new/choose).
- **Security:** security@kovaiedge.io or a private advisory, never a public issue.
- **Contact:** hello@kovaiedge.io; code of conduct reports: conduct@kovaiedge.io.

See [SUPPORT.md](SUPPORT.md) and the [code of conduct](CODE_OF_CONDUCT.md).

## Sponsors

IndiMQ is free and open source. Sponsorship pays for maintenance, CI hardware and release work.
Sponsor through [GitHub Sponsors](https://github.com/sponsors/kovaiedge) or [Open Collective](https://opencollective.com/your-collective)
(invoices for companies). Write to sponsors@kovaiedge.io for anything else. Paid support, SLAs and long-term-support
releases: hello@kovaiedge.io.

<!-- sponsors:start -->
Become the first sponsor: your logo here.
<!-- sponsors:end -->
