# mqtt

[![CI](https://github.com/Elojah/mqtt/actions/workflows/ci.yml/badge.svg)](https://github.com/Elojah/mqtt/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/elojah/mqtt.svg)](https://pkg.go.dev/github.com/elojah/mqtt)

An MQTT 3.1.1 client in Go, over TCP or TLS, with `context` everywhere, and a broker in memory to test against.

- **Client**: publish at QoS 0, 1 and 2, subscribe with wildcards, wills, keepalive, each request bounded by its `ctx`
  and a timeout.
- **Testing without a broker**: `Broker` serves clients in memory, over a listener or `net.Pipe`.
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

## License

MIT.
