// Gateways connect with a will, retained, which the broker publishes once a gateway's connection is lost, but not once
// the gateway closes it. A monitor subscribed to the statuses sees one gateway go offline, and not the one that closed,
// and a monitor subscribing later sees the status it was left in.
//
// `go run ./examples/02-will`.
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
	// dial connects to the broker over net.Pipe, and returns the client's end of it too, to cut it.
	dial := func(options ...mqtt.Option) (*mqtt.Conn, net.Conn) {
		client, server := net.Pipe()
		go func() { _ = broker.ServeConn(ctx, server) }()
		conn, err := mqtt.Connect(ctx, client, options...)
		if err != nil {
			log.Fatal(err)
		}

		return conn, client
	}
	// subscribe subscribes to the statuses, and returns them as they come.
	subscribe := func() (*mqtt.Conn, <-chan mqtt.Message) {
		statuses := make(chan mqtt.Message, 4)
		conn, _ := dial(mqtt.WithHandler(func(m mqtt.Message) { statuses <- m }))
		if _, err := conn.Subscribe(ctx, mqtt.Subscription{Filter: "status/+", QoS: mqtt.AtLeastOnce}); err != nil {
			log.Fatal(err)
		}

		return conn, statuses
	}
	// will is a gateway's.
	will := func(name string) mqtt.Option {
		return mqtt.WithWill(mqtt.Message{Topic: "status/" + name, Payload: []byte("offline"), QoS: mqtt.AtLeastOnce, Retain: true})
	}

	monitor, statuses := subscribe()
	defer func() { _ = monitor.Close() }()

	// The backup gateway closes its connection: DISCONNECT, no will.
	backup, _ := dial(mqtt.WithClientID("backup"), will("backup"))
	if err := backup.Close(); err != nil {
		log.Fatal(err)
	}

	// The main gateway comes online, then its link fails: the broker publishes its will.
	gateway, link := dial(mqtt.WithClientID("gateway"), will("gateway"))
	online := mqtt.Message{Topic: "status/gateway", Payload: []byte("online"), QoS: mqtt.AtLeastOnce, Retain: true}
	if err := gateway.Publish(ctx, online); err != nil {
		log.Fatal(err)
	}
	fmt.Println(status(<-statuses))
	_ = link.Close()
	<-gateway.Done()
	fmt.Println("gateway:", gateway.Err())
	fmt.Println(status(<-statuses))

	// The will was retained.
	later, statuses := subscribe()
	defer func() { _ = later.Close() }()
	fmt.Println("later:", status(<-statuses))
}

// status describes a status message.
func status(m mqtt.Message) string {
	return fmt.Sprintf("%s is %s, retained %t", m.Topic, m.Payload, m.Retain)
}
