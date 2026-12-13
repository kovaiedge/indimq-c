# Porting indimq-c to an RTOS or bare metal

The client core uses three files: `src/codec.c`, `src/endpoint.c` and `src/client.c`. It touches the
system only through the functions in `include/indimq/platform.h`. The optional Sparkplug B and MQTT-SN
parts work the same way. To port the library:

1. Build with `-DINDIMQ_WITH_POSIX=OFF`, or add the source files to your own build system.
2. Add a `platform_<yours>.c` that implements the functions below.
3. If you have no `malloc`, define `INDIMQ_MALLOC` and `INDIMQ_FREE` before including the headers.

## What to implement

| Function | Notes |
| --- | --- |
| `indimq_now_ms()` | Monotonic milliseconds, for example `k_uptime_get()` on Zephyr or `xTaskGetTickCount() * portTICK_PERIOD_MS` on FreeRTOS. |
| `indimq_random()` | Any PRNG. Used for reconnect jitter and correlation ids. |
| `indimq_sleep_ms()` | `k_msleep`, `vTaskDelay`. |
| `indimq_lock_*` | A recursive mutex and a condition variable. On a single-threaded system that only calls `indimq_poll`, these can be empty functions; `indimq_lock_wait` should then just sleep. |
| `indimq_thread_start/join` | Return `INDIMQ_ERR_UNSUPPORTED` if you do not want `indimq_start()`. |
| `indimq_net_default()` | Returns your `indimq_net`, or set `options.net` per client. |
| `indimq_udp_default()` | Only for MQTT-SN. |

### `indimq_net`

| Member | Contract |
| --- | --- |
| `open(ctx, ep, tls, timeout_ms, &conn)` | Connect (and do the TLS handshake when `ep->scheme == INDIMQ_SCHEME_TLS`). |
| `wait(conn, timeout_ms)` | Return 1 when `read` would return data or an error, 0 on timeout. It is called **without** the client lock, so it must not touch TLS state. Keep a "TLS has buffered bytes" flag that `read` updates. |
| `read(conn, buf, len)` | Do not block. Return the bytes read, 0 if there are none, or a negative error when the connection is closed. |
| `write(conn, buf, len, timeout_ms)` | Write all `len` bytes or fail. |
| `close(conn)` | Release everything. |

On Zephyr, these map to `zsock_socket`, `zsock_connect`, `zsock_poll`, `zsock_recv(..., ZSOCK_MSG_DONTWAIT)`
and `zsock_send`. For TLS, use Zephyr's TLS sockets (`IPPROTO_TLS_1_2` and `TLS_SEC_TAG_LIST`) or
mbedTLS. On FreeRTOS with lwIP, they map to the lwIP sockets API (`lwip_poll`, `MSG_DONTWAIT`).

## Sizing for a microcontroller

```c
o.max_packet_size = 1024;      /* largest incoming packet */
o.outbox_size = 4096;          /* queued + in-flight outgoing */
o.max_subscriptions = 8;
o.receive_maximum = 4;
o.max_inflight = 4;
```

With those settings, `indimq_client_create` allocates about 5.5 KB of buffers plus the client structure
(3.5 KB), so about 9 KB in total. Code size on x86-64 with `-Os` is 22 KB for the codec and client, and 42 KB with Sparkplug B and
MQTT-SN. Thumb-2 code is usually smaller than x86-64, but measure on your own target.

The MQTT-SN client keeps three buffers of `INDIMQ_SN_BUF` bytes (default 1024). Its calls use about the
same amount of stack again. Lower `INDIMQ_SN_BUF` for small datagrams.

## Single-threaded use

Call `indimq_poll(c, timeout_ms)` from your main loop or a dedicated task. `indimq_wait` and
`indimq_request` call `indimq_poll` themselves when no background thread is running.
