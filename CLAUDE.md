# CLAUDE.md

Commands, fragile invariants and settled decisions. Behaviour is in godoc and the README, plans in TODO.md.

## Overview

`github.com/elojah/mqtt`, an MQTT 3.1.1 client, and a broker in memory for tests and examples. Go 1.26.1, no
dependency. Built after `../modbus`, whose layout, conventions and commands it follows.

Package `mqtt`: `Conn` (`conn.go`), the packets (`packet.go`), topics (`topic.go`), `Broker` (`broker.go`), errors,
and `bound` (`deadline.go`, `../modbus`'s). `examples/` run against a `Broker` over `net.Pipe`.

Commands: `cmd/mqttd` (holds a broker's connection, serves it on a unix socket) and `cmd/mqtt` (its client, `pub` and
`sub`, for pipelines with `../modbus`, `../alarm` and `../multicast`), each a module nested in this one, with pflag,
and a `replace` to the working tree, so that the library's go.mod lists no dependency. Their `cli.go` and `main.go`
follow `../modbus/cmd`'s. `mqtt` does not import the library: it speaks the wire only, and has its own copy of the
escaping (tested on the same table as mqttd's) and of the topic checks.

## Commands

```sh
go test -race ./...                 # always -race
go test -race -run TestName ./...
make check                          # golangci-lint + tests (-shuffle=on -cpu 1,4) + each benchmark once
make fuzz                           # each fuzz target for FUZZ_TIME (30s)
make bench                          # BENCH=regexp
make benchcmp                       # main (BENCH_BASE) vs the working tree, with benchstat
make install                        # mqttd and mqtt, in GOBIN
make tinygo                         # tinygo-test, tinygo-run (examples, output checked), tinygo-build (Pico)
```

`tidy`, `lint` and `test` loop over the command modules (`CMDS`) too; `go test ./...` from the root skips them.
`make tinygo` does not: they talk over a unix socket, and TinyGo's net has no unix listener.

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

### Commands

- **The wire between `mqtt` and `mqttd` is a line each way**: `pub QOS RETAIN TOPIC PAYLOAD`, `sub QOS FILTER`, `unsub
  FILTER`, each answered `ok [GRANTED]` or `err TEXT`, malformed ones too, in order. `msg QOS RETAIN TOPIC PAYLOAD` and
  `drop N` come between answers, never within a line. `\\`, `\n`, `\r` escape, and `\s` in a topic or filter only.
  mqttd's package doc is its spec; `mqtt`'s copy of the escaping must stay the same.
- **One goroutine writes each client** (`client.write`), and `route`, called from the `Conn`'s reader, only queues:
  a slow client holds up no one. Its messages past `--queue` are dropped and counted, then `drop N` comes before the
  next (`TestClient_Drop`). An answer waits to be written before the next request is read (`queueAnswer`), so that
  answers to a client not reading cannot pile up.
- **A client is in a filter's table before its SUBSCRIBE goes**, so that the retained messages answering it reach it,
  and every `sub` sends one, for those. Table changes, SUBSCRIBE and UNSUBSCRIBE included, are serialized (`changes`),
  and a new connection becomes the session's only once subscribed again (`resubscribe`), so that no request goes
  before.
- **A retained message reaches a client only for a topic it had no message on** (`client.seen`, cleared on
  reconnecting, pruned to the client's filters on unsubscribing; `TestDaemon_Retained`). It relies on RETAIN being set
  only for a new subscription (3.1.1, 3.3.1.3).
- **`mqttd` stops on a CONNACK refusal other than server unavailable** (exit 1): connecting again cannot change it.
  Anything else is retried, 1s doubling to 1m.
- **`mqtt sub` fails if it cannot subscribe at first**; once subscribed, mqttd going away is reported once, then it
  subscribes again every second, silently, and exits 1 in the end.
- **`mqtt` writes each message in one `Write`, at once.** A reader that stops kills it by SIGPIPE, as for any
  command, or ends it with 0 when SIGPIPE is ignored (`write`, EPIPE).

## Decisions not to revert

- **No dependency.**
- **MQTT 3.1.1, clean sessions only.** A persistent session needs the in-flight state kept and resent across
  connections: TODO.md.
- **No retry**: a publish whose connection was lost before its ack fails, and may have been delivered.
- **A `Conn` is one connection.** Reconnecting, and subscribing again, is the caller's.
- **A request's timeout is a deadline, not a derived ctx** (`bound`), as in modbus: a timer starts only once a wait
  blocks.
- **Reconnecting is `mqttd`'s** (`session.run`), until a second user wants it in the library: TODO.md.
- **`mqttd` closes a connection once it read its end**: a client half-closed and one gone look the same, and one gone
  would keep its subscriptions until a message for it failed.

## Tests

- External test package only (`mqtt_test`); `export_test.go` exports `Reencode`, a packet decoded then encoded.
- `Conn` tests run in `synctest` bubbles over `net.Pipe`: against a `Broker` (`connect`), or a raw broker spoken to in
  hex frames (`dialRaw`), which checks what goes on the wire. `TestDial` and `TestDial_TLS` use real sockets on
  127.0.0.1:0, with a certificate made in the test, and are `//go:build !tinygo`: TinyGo's listeners report port 0.
  `make tinygo-test` runs the others with TinyGo.
- Each example has an `Example()` with `// Output:`, which must not depend on scheduling: messages come in the order
  published, and the Broker sends retained ones in their topics' order. `make tinygo-run` diffs `tinygo run`'s output
  with it.
- The commands' tests are package `main`, as `../modbus`'s, through `run` with injected IO, over real unix sockets in
  `os.MkdirTemp` directories: `t.TempDir`'s paths, named for the test, may pass sun_path's 108 bytes. `mqttd`'s run
  against a `Broker` on 127.0.0.1:0, through a `proxy` that cuts connections for the reconnection; `mqtt`'s against a
  `fake` mqttd, whose reply ending in `hangUp` closes the connection.
