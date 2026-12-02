# CLAUDE.md

Commands, fragile invariants and settled decisions. Behaviour is in godoc and the README, plans in TODO.md.

## Overview

`github.com/elojah/mqtt`, an MQTT 3.1.1 client, and a broker in memory for tests and examples. Go 1.26.1, no
dependency. Built after `../modbus`, whose layout, conventions and commands it follows.

Package `mqtt`: `Conn` (`conn.go`), the packets (`packet.go`), topics (`topic.go`), `Broker` (`broker.go`), errors,
and `bound` (`deadline.go`, `../modbus`'s). `examples/` run against a `Broker` over `net.Pipe`.

## Commands

```sh
go test -race ./...                 # always -race
go test -race -run TestName ./...
make check                          # golangci-lint + tests (-shuffle=on -cpu 1,4) + each benchmark once
make fuzz                           # each fuzz target for FUZZ_TIME (30s)
make bench                          # BENCH=regexp
make benchcmp                       # main (BENCH_BASE) vs the working tree, with benchstat
```

Lint (`.golangci.yml`, modbus's) is `default: all` minus a disable list, tests included. Mind `nlreturn`,
`paralleltest` (`t.Parallel()` first), `err113`, `godot`, `funcorder` (exported methods first), `exhaustive` (a switch
on `packetType` or `QoS` lists every constant), `thelper` (a `testing.TB` is `tb`), and `gosec`'s G115: a conversion
masked (`n & 0x7F`) passes, else bound it and `nolint` it. CI runs `make check` with a pinned golangci-lint in `./bin`.

## Conventions

- Comments are short: invariants, non-obvious whys, the public contract. Protocol details that are easy to get wrong
  get a fuller explanation where they are handled.
- Errors are typed structs matching one sentinel with `Is` (`ConnectError` matches its code's, `SubscribeError`
  `ErrSubscriptionRefused`, `RequestError` `ErrInvalidRequest`), so `errors.Is` works. A lost connection's error
  matches `ErrConnectionLost` and wraps its cause. Every error starts with `mqtt: `.
- Options have no prefix: `WithTimeout`, `WithAuthorize`.
- Packets are spelled in hex in tests, as the specification lays them out.

## Invariants

- **One writer goroutine owns the socket's writes** (`Conn.write`, `session.write`). It drains a queue in batches,
  with one `net.Buffers` write. The reader's acks and PINGREQ are queued too, so the reader never blocks on a write,
  which would deadlock two ends each waiting for the other to read.
- **A packet is written whole or not at all.** A request whose caller gave up before the writer took it (`outgoing`'s
  state, a CAS) is skipped, and its identifier freed (`TestPublish_Canceled`). A write that failed or timed out ends the
  connection: the broker would read the rest of a packet as the next.
- **A packet identifier is freed only by its final ack** (PUBACK, PUBCOMP, SUBACK, UNSUBACK) or the connection's end,
  never by its caller giving up: a late ack must not answer the next request (`TestPublish_LateAck`).
- **Keepalive** (`Conn.keepAlive`): PINGREQ once nothing was written, or nothing read, for the keepalive, and the
  connection lost (`ErrKeepAlive`) once nothing was read for it plus the timeout, half the keepalive without one. The
  read side catches a broker gone silent while the client writes at QoS 0, which needs no answer (`TestWithKeepAlive`).
- **Messages reach the handler in order, from the reader.** QoS 1 is acknowledged once the handler returns. QoS 2 is
  delivered on PUBLISH, its identifier held until PUBREL, so that one sent again is not delivered twice
  (`TestReceive_ExactlyOnce`). A PUBLISH past `WithMaxPacketSize` is acknowledged and dropped (`skipPublish`), not a
  protocol violation, so that a large retained message cannot drop a subscriber's connection at each subscription.
- **Close sends DISCONNECT, then waits for the reader and the writer**: once it returns, the handler is not called.
  The handler must not call it. After Close every method returns `ErrClosed`, even for a connection lost before.
- **The Broker queues a session's own packets blocking, others' deliveries not** (`session.send`, `queuePublish`): a
  client reading slowly holds up its own reads, and is disconnected once its queue is full rather than holding up the
  publisher. A subscription's SUBACK and retained messages are queued under the session's lock, so that nothing
  published after it comes before them. RETAIN is set only on those (3.1.1, 3.3.1.3).

## Decisions not to revert

- **No dependency.**
- **MQTT 3.1.1, clean sessions only.** A persistent session needs the in-flight state kept and resent across
  connections: TODO.md.
- **No retry**: a publish whose connection was lost before its ack fails, and may have been delivered.
- **A `Conn` is one connection.** Reconnecting, and subscribing again, is the caller's.
- **A request's timeout is a deadline, not a derived ctx** (`bound`), as in modbus: a timer starts only once a wait
  blocks.

## Tests

- External test package only (`mqtt_test`); `export_test.go` exports `Reencode`, a packet decoded then encoded.
- `Conn` tests run in `synctest` bubbles over `net.Pipe`: against a `Broker` (`connect`), or a raw broker spoken to in
  hex frames (`dialRaw`), which checks what goes on the wire. `TestDial` and `TestDial_TLS` use real sockets on
  127.0.0.1:0, with a certificate made in the test, and are `//go:build !tinygo`.
- Each example has an `Example()` with `// Output:`, which must not depend on scheduling: messages come in the order
  published, and the Broker sends retained ones in their topics' order.
