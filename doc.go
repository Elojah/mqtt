// Package mqtt is an MQTT 3.1.1 client, and a broker in memory for tests, with the standard library only.
//
//	conn, err := mqtt.Dial(ctx, "broker.local:1883", mqtt.WithClientID("meter"), mqtt.WithHandler(func(m mqtt.Message) {
//		fmt.Printf("%s: %s\n", m.Topic, m.Payload)
//	}))
//	defer conn.Close()
//	granted, err := conn.Subscribe(ctx, mqtt.Subscription{Filter: "sensors/+/temperature", QoS: mqtt.AtLeastOnce})
//	err = conn.Publish(ctx, mqtt.Message{Topic: "meter/power", Payload: []byte("1500"), QoS: mqtt.AtLeastOnce})
//
// # Conn
//
// A Conn is one connection to a broker, from CONNECT to its end, in a clean session: Dial connects over TCP or TLS,
// Connect over any net.Conn. It ends with Close, or once lost, which Done and Err report: then a new one is dialed, its
// subscriptions made again. Reconnecting is the caller's, as retrying is.
//
// Requests are in flight together, each bounded by its ctx and by WithTimeout's timeout, 10s by default. Publish
// returns once its message is written at QoS 0, acknowledged at QoS 1 and 2. Messages received go to WithHandler's
// handler, in order, from the goroutine reading the connection.
//
// # Topics
//
// A topic is levels separated by /, such as sensors/north/temperature. A filter matches topics: + one level, and # any
// number of them, last. CheckTopic and CheckFilter check them as Conn does before sending, and Match matches them as a
// broker does.
//
// # Broker
//
// Broker serves clients in memory, over a net.Listener or a net.Conn such as net.Pipe's, for tests and examples that
// need no broker running. It keeps no session, and holds retained messages and wills.
//
// # Errors
//
// A broker refusing a connection returns a *ConnectError, matching the sentinel of its code with errors.Is, such as
// ErrBadUsernameOrPassword, and refusing a subscription a *SubscribeError. A request out of the protocol's limits fails
// with a *RequestError before it is sent. A connection lost makes its requests fail with an error matching
// ErrConnectionLost, which wraps its cause. A timeout is context.DeadlineExceeded.
package mqtt
