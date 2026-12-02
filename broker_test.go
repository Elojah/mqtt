package mqtt_test

import (
	"bufio"
	"errors"
	"net"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/elojah/mqtt"
)

// rawClient connects to b over net.Pipe as a client spoken for frame by frame, and returns its end, and ServeConn's
// result.
func rawClient(t *testing.T, b *mqtt.Broker) (*raw, <-chan error) {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })

	return &raw{t: t, conn: client, r: bufio.NewReader(client)}, result(func() error { return b.ServeConn(t.Context(), server) })
}

func TestBroker_TakeOver(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker()
		first := connect(t, b, mqtt.WithClientID("meter"))
		connect(t, b, mqtt.WithClientID("meter"))
		<-first.Done()
		if err := first.Err(); !errors.Is(err, mqtt.ErrConnectionLost) {
			t.Errorf("got %v, want the first connection lost", err)
		}
	})
}

func TestBroker_KeepAlive(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker()
		var in inbox
		if _, err := connect(t, b, in.handler()).Subscribe(t.Context(), mqtt.Subscription{Filter: "#"}); err != nil {
			t.Fatal(err)
		}

		// Keepalive 2s, client c, will "bye" to w: silent past 3s, it is gone.
		c, served := rawClient(t, b)
		c.send("10 15 00 04 4d 51 54 54 04 06 00 02 00 01 63 00 01 77 00 03 62 79 65")
		c.expect("20 02 00 00")
		time.Sleep(2 * time.Second)
		c.send("c0 00")
		c.expect("d0 00")
		time.Sleep(3*time.Second - time.Nanosecond)
		synctest.Wait()
		pending(t, served)
		time.Sleep(time.Nanosecond)
		if err := <-served; !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("got %v, want %v", err, os.ErrDeadlineExceeded)
		}
		synctest.Wait()
		if got, want := in.got(), []string{"w bye 0 false"}; !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

func TestBroker_Refused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name, connect, connack string
			code                   mqtt.ConnectCode
		}{
			{"MQTT 3.1", "10 0c 00 06 4d 51 49 73 64 70 03 02 00 3c", "20 02 00 01", mqtt.UnacceptableProtocolVersion},
			{"MQTT 5", "10 0d 00 04 4d 51 54 54 05 02 00 3c 00 00 00", "20 02 00 01", mqtt.UnacceptableProtocolVersion},
			{"no client identifier, not clean", "10 0c 00 04 4d 51 54 54 04 00 00 3c 00 00", "20 02 00 02", mqtt.IdentifierRejected},
		} {
			c, served := rawClient(t, mqtt.NewBroker())
			c.send(tc.connect)
			c.expect(tc.connack)
			var refused *mqtt.ConnectError
			if err := <-served; !errors.As(err, &refused) || refused.Code != tc.code {
				t.Errorf("%s: got %v, want %v", tc.name, err, tc.code)
			}
		}

		// Anything but CONNECT first.
		c, served := rawClient(t, mqtt.NewBroker())
		c.send("c0 00")
		if err := <-served; !errors.Is(err, mqtt.ErrProtocol) {
			t.Errorf("got %v, want %v", err, mqtt.ErrProtocol)
		}
	})
}

// TestBroker_ExactlyOnce checks the Broker's side of QoS 2: a message from a client routed once until its PUBREL, and
// one to a client released once it acknowledges it.
func TestBroker_ExactlyOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker()
		c, _ := rawClient(t, b)
		c.send("10 0d 00 04 4d 51 54 54 04 02 00 00 00 01 63")
		c.expect("20 02 00 00")
		c.send("82 06 00 01 00 01 61 02") // a, at QoS 2
		c.expect("90 03 00 01 02")

		c.send("34 06 00 01 61 00 09 78")
		c.expect("34 06 00 01 61 00 01 78") // Routed back to the client itself, with the Broker's identifier, then acknowledged.
		c.expect("50 02 00 09")
		c.send("3c 06 00 01 61 00 09 78") // Sent again before its PUBREL: not routed again.
		c.expect("50 02 00 09")
		c.send("62 02 00 09")
		c.expect("70 02 00 09")
		c.send("50 02 00 01")
		c.expect("62 02 00 01")
		c.send("70 02 00 01")
		c.send("e0 00")
	})
}
