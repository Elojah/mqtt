package mqtt_test

import (
	"testing"

	"github.com/elojah/mqtt"
)

// A publish at each QoS, through a Broker over net.Pipe, to a subscriber: QoS 0 returns once written, the others once
// acknowledged.
func BenchmarkPublish(b *testing.B) {
	for _, qos := range []mqtt.QoS{mqtt.AtMostOnce, mqtt.AtLeastOnce, mqtt.ExactlyOnce} {
		b.Run("QoS"+qos.String(), func(b *testing.B) {
			broker := mqtt.NewBroker()
			sub := connect(b, broker, mqtt.WithHandler(func(mqtt.Message) {}))
			if _, err := sub.Subscribe(b.Context(), mqtt.Subscription{Filter: "meter/#", QoS: qos}); err != nil {
				b.Fatal(err)
			}
			pub := connect(b, broker)
			m := mqtt.Message{Topic: "meter/power", Payload: []byte("1500"), QoS: qos}
			b.ReportAllocs()
			for b.Loop() {
				if err := pub.Publish(b.Context(), m); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMatch(b *testing.B) {
	for b.Loop() {
		mqtt.Match("sensors/+/temperature/#", "sensors/north/temperature/celsius")
	}
}
