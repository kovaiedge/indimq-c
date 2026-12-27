# Changelog

All notable changes are recorded here. Format: [Keep a Changelog](https://keepachangelog.com/), versions follow SemVer.

## [Unreleased]

## [0.1.0] - 2026-12-27

First release.

- Community files: SUPPORT.md, CODE_OF_CONDUCT.md, SECURITY.md, issue forms and a Sponsor button.
- MQTT 3.1.1 and 5 client in C11. No dependencies beyond libc, pthreads, and OpenSSL (OpenSSL optional).
- Transports: `mqtt://`, `mqtts://` (OpenSSL, with mutual TLS and post-quantum key exchange on OpenSSL 3.5+),
  `unix://`.
- Auto-reconnect with backoff and jitter. The client subscribes again when the server lost the session, and
  resends unacknowledged QoS 1/2 messages with DUP when the session was kept.
- A fixed-size outbox for queued and in-flight messages; publishing while offline is optional.
- MQTT 5 properties, request/response, will (static or rebuilt per connection).
- Backpressure: `indimq_set_paused` stops reading while keep-alive continues.
- Background thread (`indimq_start`) or a poll loop for single-threaded and embedded use.
- Platform layer (network, UDP, clock, locks) for porting to Zephyr, FreeRTOS or bare metal.
- Sparkplug B payload codec (no protobuf library) and an edge node (bdSeq, seq, NDEATH will, rebirth).
- MQTT-SN client over UDP (registration, predefined and short topics, QoS -1..2, sleep/wake, keep-alive with
  reconnect).
