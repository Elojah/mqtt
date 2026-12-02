package mqtt

import "strconv"

// QoS is a message's quality of service: how many times it may be delivered.
type QoS uint8

// The qualities of service, and Refused, which a broker grants a subscription it refuses.
const (
	AtMostOnce  QoS = 0
	AtLeastOnce QoS = 1
	ExactlyOnce QoS = 2
	Refused     QoS = 0x80
)

// Message is an application message: published, received, or a will.
type Message struct {
	Topic   string
	Payload []byte
	QoS     QoS
	// Retain asks the broker to keep the message for subscriptions to come, when publishing. On a message received, it
	// marks one sent because of a new subscription: a retained message, possibly older than others already received.
	Retain bool
}

// Subscription is a topic filter and the most QoS its messages are delivered with.
type Subscription struct {
	Filter string
	QoS    QoS
}

// String returns the QoS's number, or "refused".
func (q QoS) String() string {
	if q == Refused {
		return "refused"
	}

	return strconv.Itoa(int(q))
}

// valid reports whether q is a QoS a message can have.
func (q QoS) valid() bool {
	return q <= ExactlyOnce
}
