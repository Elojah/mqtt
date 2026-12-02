# mqtt

[![CI](https://github.com/Elojah/mqtt/actions/workflows/ci.yml/badge.svg)](https://github.com/Elojah/mqtt/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/elojah/mqtt.svg)](https://pkg.go.dev/github.com/elojah/mqtt)

An MQTT 3.1.1 client in Go, over TCP or TLS, with `context` everywhere, and a broker in memory to test against.

- **Client**: publish at QoS 0, 1 and 2, subscribe with wildcards, wills, keepalive, each request bounded by its `ctx`
  and a timeout.
- **Testing without a broker**: `Broker` serves clients in memory, over a listener or `net.Pipe`.
- **TinyGo**: runs on a microcontroller, over the `net.Conn` its board's network gives `Connect`.
- **Commands**: `mqttd` holds a broker's connection open, and `mqtt` publishes and subscribes through it, a line at a
  time, for pipelines.
- No dependency: the standard library only.

It follows [modbus](https://github.com/elojah/modbus)'s layout and conventions.

```sh
go get github.com/elojah/mqtt
```

## Quick start

```go
conn, err := mqtt.Dial(ctx, "broker.local:1883", mqtt.WithClientID("meter"), mqtt.WithHandler(func(m mqtt.Message) {
	fmt.Printf("%s: %s\n", m.Topic, m.Payload) // in order, from the goroutine reading the connection
}))
if err != nil {
	return err
}
defer conn.Close()

if _, err := conn.Subscribe(ctx, mqtt.Subscription{Filter: "meter/cmd/#", QoS: mqtt.AtLeastOnce}); err != nil {
	return err
}
err = conn.Publish(ctx, mqtt.Message{Topic: "meter/power", Payload: []byte("1500"), QoS: mqtt.AtLeastOnce})
if errors.Is(err, mqtt.ErrConnectionLost) { // the connection ended before the PUBACK: delivered, or not
	...
}
```

## Client

| Method | Returns |
| --- | --- |
| `Dial(ctx, address, ...)` | A `*Conn` over TCP, or TLS with `WithTLS`, once the broker sent CONNACK. |
| `Connect(ctx, conn, ...)` | The same over any `net.Conn`, such as `net.Pipe`'s. |
| `Publish(ctx, message)` | Once written at QoS 0, acknowledged with PUBACK at QoS 1, PUBCOMP at QoS 2. |
| `Subscribe(ctx, subscriptions...)` | The QoS granted each. The broker sends the retained messages, with `Retain` set. |
| `Unsubscribe(ctx, filters...)` | Once acknowledged. |
| `Close()` | After DISCONNECT, so that the broker drops the will. |
| `Done()`, `Err()` | Once the connection ended, and why. |

| Option | Sets |
| --- | --- |
| `WithClientID(id)` | The client identifier, empty for the broker to assign one. |
| `WithCredentials(user, password)` | A user name, and a password unless nil. |
| `WithKeepAlive(d)` | 1m by default. PINGREQ once nothing was written or read for it, lost once nothing was read for it plus the timeout. |
| `WithTimeout(d)` | 10s by default, on each request and write. |
| `WithWill(message)` | The message the broker publishes once the connection is lost. |
| `WithHandler(f)` | What receives the messages, in order. QoS 1 is acknowledged once it returns. |
| `WithTLS(config)` | TLS for `Dial`. |
| `WithMaxPacketSize(n)` | 16 MiB by default: a larger message is acknowledged and dropped. |

A `Conn` is one connection, in a clean session: once lost, dial a new one and subscribe again. Requests are in flight
together, and nothing is retried: a publish whose connection was lost before its ack may have been delivered. Topics
are checked before sending (`CheckTopic`, `CheckFilter`), and `Match` matches a topic with a filter as a broker does:
`+` one level, `#` any number, the parent included, and no wildcard first matches a `$` topic.

## Broker

```go
broker := mqtt.NewBroker(mqtt.WithAuthorize(func(clientID, filter string) bool { return filter != "secret/#" }))
go broker.Serve(ctx, listener)  // or, per connection:
client, server := net.Pipe()
go broker.ServeConn(ctx, server)
conn, err := mqtt.Connect(ctx, client)
```

It serves QoS 0, 1 and 2 both ways, retained messages, wills and the keepalive, and keeps no session.
`WithAuthenticate` and `WithAuthorize` refuse connections and subscriptions, to test a client's errors. A client
reading slower than its messages come is disconnected.

## Errors

| Error | When |
| --- | --- |
| `*mqtt.ConnectError` | The broker refused the connection. Matches `mqtt.ErrBadUsernameOrPassword` and the like. |
| `*mqtt.SubscribeError` | The broker refused a subscription. Matches `mqtt.ErrSubscriptionRefused`. |
| `*mqtt.RequestError` | A request out of the protocol's limits, such as a topic with a wildcard, refused before sending. Matches `mqtt.ErrInvalidRequest`. |
| `mqtt.ErrConnectionLost` | The connection ended other than by `Close`. Wraps its cause: `io.EOF`, `mqtt.ErrKeepAlive`, `mqtt.ErrProtocol`. |
| `mqtt.ErrClosed` | After `Close`. |
| `context.DeadlineExceeded` | No ack before the timeout. |

## Examples

Each runs with `go run ./examples/NN-name`, against a `Broker` in process.

| Example | Shows |
| --- | --- |
| [`01-pubsub`](examples/01-pubsub) | Wildcards, a retained message, and each QoS. |
| [`02-will`](examples/02-will) | A will published once a connection is lost, not once closed. |

## Commands

`mqttd` holds a broker's connection open, and serves it to local clients on a unix socket: one connection, one client
identifier, and the subscriptions of all its clients, made again after each reconnection. `mqtt` publishes and
subscribes through it, so that it fits in a pipeline with [modbus](https://github.com/elojah/modbus),
[alarm](https://github.com/elojah/alarm), which writes a line at each time of a schedule, and
[multicast](https://github.com/elojah/multicast), which fans lines out and sums them up.

```sh
make install                                    # mqttd and mqtt, in GOBIN

mqttd broker.local &                            # on port 1883, or 8883 with --tls
# mqttd -u meter --password-file ~/.config/mqtt/password --ca ca.pem broker.example.com

mqtt pub meter/power 1500                       # once
mqtt pub -r config/x < config.json              # all of standard input, as one retained message
mqtt sub -c 1 config/x                          # its retained value, then exit
mqtt sub -p 'sensors/+/temperature'             # each message's topic, a space, then its payload
# Every 2 s, a reading published, then the median of each minute, retained.
alarm ring --every 2s | modbus read -l input 30775 | mqtt pub -l meter/power
mqtt sub meter/power | multicast quantile -q 0.5 --interval 1m | mqtt pub -lr meter/power/median
mqtt sub -p 'sensors/#' | multicast tee -e 'gzip > sensors.log.gz'
```

A client writes one request per line: `pub QOS RETAIN TOPIC PAYLOAD`, `sub QOS FILTER` or `unsub FILTER`. `mqttd`
answers each with a line, in order, `ok`, then the QoS granted for `sub`, or `err` then what failed. Between answers
come the messages matching the client's filters, `msg QOS RETAIN TOPIC PAYLOAD`, a retained one possibly before the
`ok` of the `sub` it answers. In a topic and a payload, `\\`, `\n` and `\r` stand for a backslash, a line feed and a
carriage return, and in a topic `\s` for a space. Anything that writes lines talks to it:

```sh
$ echo 'pub 1 0 a/b hi' | nc -NU $XDG_RUNTIME_DIR/mqtt.sock
ok
$ echo 'sub 1 config/#' | nc -NU $XDG_RUNTIME_DIR/mqtt.sock
msg 0 1 config/x {"a": 1}
ok 1
```

- `mqttd` listens on `-s PATH`, `$MQTT_SOCKET`, or `mqtt.sock` in `$XDG_RUNTIME_DIR`. Once its connection is lost, it
  connects again, after 1 s, then twice as long each failure up to 1 min, and subscribes again; a broker refusing the
  connection, other than as unavailable, stops it with status 1. Each request waits for the connection, then its ack,
  at most `--timeout`, 10 s by default. The password comes from `--password-file` or `$MQTT_PASSWORD`, never the
  command line.
- Each client gets a message once, however many of its filters match it. A retained message goes to a client only for
  a topic it had no message on yet, so that another client subscribing does not repeat an old value to it. A client
  reading slower than its messages come loses those past `--queue`, 1000 by default, and is told how many: `drop N`.
- `mqtt pub` publishes MESSAGE, all of standard input, or with `-l` each of its lines. A publish that failed is
  reported on standard error, and makes the exit status 1. `mqtt sub` writes each payload and a newline at once; with
  `-c N` it exits after N messages, and with `-R` skips retained ones. Once `mqttd` went away, it says so, subscribes
  again every second until it is back, and exits with 1 in the end: messages were lost meanwhile. A reader that
  stops, as `head` does, ends it, by SIGPIPE as for any command, quietly.
- Both are modules nested in this one, with pflag, so that the library has no dependency. `mqtt` speaks the wire
  only: it does not import the library.

## TinyGo

The library builds and runs with TinyGo 0.45.0: `make tinygo` runs the tests and the examples with it, and builds the
examples for a Raspberry Pi Pico: `examples/01-pubsub` takes 185 KB of flash and 10 KB of static RAM. On a board,
`Connect` takes the `net.Conn` its network driver gives. The commands need Go.

## License

MIT.
