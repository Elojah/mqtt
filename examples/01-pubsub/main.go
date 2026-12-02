// A sensor publishes readings through a Broker in process, and a dashboard subscribes with wildcards: it gets the
// retained unit first, then each reading, at the least of the QoS it was published with and the one subscribed.
//
// `go run ./examples/01-pubsub`.
package main

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/elojah/mqtt"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	broker := mqtt.NewBroker()
	// dial connects to the broker over net.Pipe, as Dial would over TCP.
	dial := func(options ...mqtt.Option) *mqtt.Conn {
		client, server := net.Pipe()
		go func() { _ = broker.ServeConn(ctx, server) }()
		conn, err := mqtt.Connect(ctx, client, options...)
		if err != nil {
			log.Fatal(err)
		}

		return conn
	}

	sensor := dial(mqtt.WithClientID("sensor"))
	defer func() { _ = sensor.Close() }()
	// Retained: a subscriber to come gets it at once.
	unit := mqtt.Message{Topic: "sensors/north/unit", Payload: []byte("celsius"), QoS: mqtt.AtLeastOnce, Retain: true}
	if err := sensor.Publish(ctx, unit); err != nil {
		log.Fatal(err)
	}

	received := make(chan mqtt.Message, 8)
	dashboard := dial(mqtt.WithClientID("dashboard"), mqtt.WithHandler(func(m mqtt.Message) { received <- m }))
	defer func() { _ = dashboard.Close() }()
	granted, err := dashboard.Subscribe(ctx,
		mqtt.Subscription{Filter: "sensors/+/temperature", QoS: mqtt.AtLeastOnce},
		mqtt.Subscription{Filter: "sensors/north/#", QoS: mqtt.AtMostOnce})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("granted: QoS %s and %s\n", granted[0], granted[1])

	for _, reading := range []mqtt.Message{
		{Topic: "sensors/north/temperature", Payload: []byte("21.5"), QoS: mqtt.ExactlyOnce},
		{Topic: "sensors/south/temperature", Payload: []byte("19.0"), QoS: mqtt.AtLeastOnce},
		{Topic: "sensors/south/humidity", Payload: []byte("40")}, // No filter matches it.
		{Topic: "sensors/north/humidity", Payload: []byte("45")},
	} {
		if err := sensor.Publish(ctx, reading); err != nil {
			log.Fatal(err)
		}
	}

	for range 4 {
		m := <-received
		fmt.Printf("%s: %s, QoS %s, retained %t\n", m.Topic, m.Payload, m.QoS, m.Retain)
	}
}
