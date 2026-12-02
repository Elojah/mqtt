package mqtt_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/elojah/mqtt"
)

// errNoSession is TestConnect's for a CONNACK whose session present flag was lost.
var errNoSession = errors.New("no session present")

func TestPublishSubscribe(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker()
		var in inbox
		sub := connect(t, b, in.handler())
		pub := connect(t, b)

		granted, err := sub.Subscribe(t.Context(), mqtt.Subscription{Filter: "sensors/+/temp", QoS: mqtt.AtLeastOnce},
			mqtt.Subscription{Filter: "cmd/#", QoS: mqtt.ExactlyOnce})
		if err != nil || !slices.Equal(granted, []mqtt.QoS{mqtt.AtLeastOnce, mqtt.ExactlyOnce}) {
			t.Fatalf("got %v, %v, want 1 and 2 granted", granted, err)
		}
		for _, m := range []mqtt.Message{
			{Topic: "sensors/north/temp", Payload: []byte("21"), QoS: mqtt.ExactlyOnce},
			{Topic: "sensors/north/humidity", Payload: []byte("40")},
			{Topic: "cmd/reboot", QoS: mqtt.AtLeastOnce},
			{Topic: "cmd", Payload: []byte("x"), QoS: mqtt.ExactlyOnce},
			{Topic: "sensors/south/temp", Payload: []byte("19")},
		} {
			if err := pub.Publish(t.Context(), m); err != nil {
				t.Fatalf("%s: %v", m.Topic, err)
			}
		}
		synctest.Wait()

		// Each at the least of its QoS and its subscription's, in the order published.
		want := []string{"sensors/north/temp 21 1 false", "cmd/reboot  1 false", "cmd x 2 false", "sensors/south/temp 19 0 false"}
		if got := in.got(); !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}

		if err := sub.Unsubscribe(t.Context(), "cmd/#"); err != nil {
			t.Fatal(err)
		}
		if err := pub.Publish(t.Context(), mqtt.Message{Topic: "cmd/stop", QoS: mqtt.AtLeastOnce}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := in.got(); len(got) != len(want) {
			t.Errorf("got %q after unsubscribing, want nothing more", got[len(want):])
		}
	})
}

func TestRetained(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker()
		pub := connect(t, b)
		for _, m := range []mqtt.Message{
			{Topic: "config/b", Payload: []byte("2"), QoS: mqtt.AtLeastOnce, Retain: true},
			{Topic: "config/a", Payload: []byte("1"), QoS: mqtt.ExactlyOnce, Retain: true},
			{Topic: "config/c", Payload: []byte("3"), Retain: true},
			{Topic: "config/c", Retain: true}, // An empty payload deletes it.
		} {
			if err := pub.Publish(t.Context(), m); err != nil {
				t.Fatal(err)
			}
		}

		var in inbox
		sub := connect(t, b, in.handler())
		if _, err := sub.Subscribe(t.Context(), mqtt.Subscription{Filter: "config/#", QoS: mqtt.AtLeastOnce}); err != nil {
			t.Fatal(err)
		}
		if err := pub.Publish(t.Context(), mqtt.Message{Topic: "config/a", Payload: []byte("4"), Retain: true}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// The retained ones first, with Retain, then live ones without, whatever they were published with.
		want := []string{"config/a 1 1 true", "config/b 2 1 true", "config/a 4 0 false"}
		if got := in.got(); !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}

		// Subscribing again sends the retained messages again.
		if _, err := sub.Subscribe(t.Context(), mqtt.Subscription{Filter: "config/a"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := in.got(); len(got) != 4 || got[3] != "config/a 4 0 true" {
			t.Errorf("got %q, want config/a 4 again, retained", got)
		}
	})
}

func TestWithWill(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker()
		var in inbox
		sub := connect(t, b, in.handler())
		if _, err := sub.Subscribe(t.Context(), mqtt.Subscription{Filter: "status/#"}); err != nil {
			t.Fatal(err)
		}
		will := mqtt.WithWill(mqtt.Message{Topic: "status/gateway", Payload: []byte("offline"), Retain: true})

		// Close sends DISCONNECT: no will.
		closed := connect(t, b, mqtt.WithClientID("closed"), will)
		if err := closed.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := in.got(); len(got) != 0 {
			t.Fatalf("got %q after Close, want no will", got)
		}

		// The network failing: the will, retained as it asks.
		client, server := net.Pipe()
		served := result(func() error { return b.ServeConn(t.Context(), server) })
		if _, err := mqtt.Connect(t.Context(), client, mqtt.WithClientID("lost"), will); err != nil {
			t.Fatal(err)
		}
		_ = client.Close()
		if err := <-served; !errors.Is(err, io.EOF) {
			t.Errorf("ServeConn returned %v, want %v", err, io.EOF)
		}
		synctest.Wait()
		if got, want := in.got(), []string{"status/gateway offline 0 false"}; !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
		var later inbox
		if _, err := connect(t, b, later.handler()).Subscribe(t.Context(), mqtt.Subscription{Filter: "status/+"}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got, want := later.got(), []string{"status/gateway offline 0 true"}; !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

func TestConnect_Refused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker(mqtt.WithAuthenticate(func(clientID, username string, password []byte) mqtt.ConnectCode {
			if username == "meter" && string(password) == "secret" {
				return mqtt.Accepted
			}

			return mqtt.BadUsernameOrPassword
		}))
		connect(t, b, mqtt.WithCredentials("meter", []byte("secret")))

		for _, options := range [][]mqtt.Option{{mqtt.WithCredentials("meter", []byte("wrong"))}, nil} {
			client, server := net.Pipe()
			go func() { _ = b.ServeConn(t.Context(), server) }()
			_, err := mqtt.Connect(t.Context(), client, options...)
			var refused *mqtt.ConnectError
			if !errors.As(err, &refused) || refused.Code != mqtt.BadUsernameOrPassword || !errors.Is(err, mqtt.ErrBadUsernameOrPassword) {
				t.Errorf("got %v, want %v", err, mqtt.ErrBadUsernameOrPassword)
			}
		}
	})
}

func TestSubscribe_Refused(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := mqtt.NewBroker(mqtt.WithAuthorize(func(_, filter string) bool { return filter != "secret/#" }))
		c := connect(t, b)
		granted, err := c.Subscribe(t.Context(), mqtt.Subscription{Filter: "a", QoS: mqtt.ExactlyOnce},
			mqtt.Subscription{Filter: "secret/#"})
		var refused *mqtt.SubscribeError
		if !errors.As(err, &refused) || refused.Filter != "secret/#" || !errors.Is(err, mqtt.ErrSubscriptionRefused) {
			t.Errorf("got %v, want secret/# refused", err)
		}
		if !slices.Equal(granted, []mqtt.QoS{mqtt.ExactlyOnce, mqtt.Refused}) {
			t.Errorf("got %v granted, want [2 refused]", granted)
		}
	})
}

func TestPublish_Invalid(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, r := dialRaw(t)
		for _, m := range []mqtt.Message{{Topic: "a/+"}, {Topic: ""}, {Topic: "a", QoS: 3}} {
			if err := c.Publish(t.Context(), m); !errors.Is(err, mqtt.ErrInvalidRequest) {
				t.Errorf("%+v: got %v, want %v", m, err, mqtt.ErrInvalidRequest)
			}
		}
		if _, err := c.Subscribe(t.Context(), mqtt.Subscription{Filter: "a/#/b"}); !errors.Is(err, mqtt.ErrInvalidRequest) {
			t.Errorf("got %v, want %v", err, mqtt.ErrInvalidRequest)
		}
		if _, err := c.Subscribe(t.Context()); !errors.Is(err, mqtt.ErrInvalidRequest) {
			t.Errorf("got %v, want %v", err, mqtt.ErrInvalidRequest)
		}
		if err := c.Unsubscribe(t.Context(), "a+"); !errors.Is(err, mqtt.ErrInvalidRequest) {
			t.Errorf("got %v, want %v", err, mqtt.ErrInvalidRequest)
		}
		// Nothing was sent: the next packet is the one valid.
		done := result(func() error { return c.Publish(t.Context(), mqtt.Message{Topic: "a"}) })
		r.expect("30 03 00 01 61")
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// TestPublish_LateAck checks that a packet identifier stays taken past its request's timeout, until its ack: a late ack
// must not answer the next request.
func TestPublish_LateAck(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, r := dialRaw(t, mqtt.WithTimeout(time.Second))
		first := result(func() error {
			return c.Publish(t.Context(), mqtt.Message{Topic: "a", Payload: []byte("x"), QoS: mqtt.AtLeastOnce})
		})
		r.expect("32 06 00 01 61 00 01 78")
		time.Sleep(time.Second)
		if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want %v", err, context.DeadlineExceeded)
		}

		second := result(func() error {
			return c.Publish(t.Context(), mqtt.Message{Topic: "a", Payload: []byte("y"), QoS: mqtt.AtLeastOnce})
		})
		r.expect("32 06 00 01 61 00 02 79") // Identifier 2: 1 is still in flight.
		r.send("40 02 00 01")               // The first one's ack, late.
		synctest.Wait()
		pending(t, second)
		r.send("40 02 00 02")
		if err := <-second; err != nil {
			t.Errorf("got %v, want the second acknowledged", err)
		}
	})
}

// TestPublish_Canceled checks that a request canceled before the writer takes it is never sent.
func TestPublish_Canceled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, r := dialRaw(t)
		publish := func(ctx context.Context, payload string) <-chan error {
			return result(func() error {
				return c.Publish(ctx, mqtt.Message{Topic: "a", Payload: []byte(payload), QoS: mqtt.AtLeastOnce})
			})
		}
		first := publish(t.Context(), "x")
		synctest.Wait() // The writer holds the first, blocked until the broker reads.
		ctx, cancel := context.WithCancel(t.Context())
		second := publish(ctx, "y")
		synctest.Wait()
		cancel()
		if err := <-second; !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want %v", err, context.Canceled)
		}

		r.expect("32 06 00 01 61 00 01 78")
		third := publish(t.Context(), "z")
		r.expect("32 06 00 01 61 00 03 7a") // Not the second.
		r.send("40 02 00 01")
		r.send("40 02 00 03")
		for _, done := range []<-chan error{first, third} {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	})
}

func TestPublish_ExactlyOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, r := dialRaw(t)
		done := result(func() error {
			return c.Publish(t.Context(), mqtt.Message{Topic: "a", Payload: []byte("x"), QoS: mqtt.ExactlyOnce})
		})
		r.expect("34 06 00 01 61 00 01 78")
		r.send("50 02 00 01") // PUBREC
		r.expect("62 02 00 01")
		synctest.Wait()
		pending(t, done)
		r.send("70 02 00 01") // PUBCOMP
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}

// TestReceive_ExactlyOnce checks that a QoS 2 message sent again before its PUBREL is delivered once.
func TestReceive_ExactlyOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var in inbox
		_, r := dialRaw(t, in.handler())
		r.send("34 06 00 01 61 00 07 78")
		r.expect("50 02 00 07") // PUBREC
		r.send("3c 06 00 01 61 00 07 78")
		r.expect("50 02 00 07")
		r.send("62 02 00 07") // PUBREL
		r.expect("70 02 00 07")
		// Identifier 7 is free again: a new message.
		r.send("34 06 00 01 61 00 07 79")
		r.expect("50 02 00 07")
		synctest.Wait()
		if got, want := in.got(), []string{"a x 2 false", "a y 2 false"}; !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}

		// QoS 1 is acknowledged once the handler returns, QoS 0 not at all.
		r.send("30 03 00 01 62")
		r.send("32 05 00 01 63 00 08")
		r.expect("40 02 00 08")
	})
}

// TestWithKeepAlive checks that a Conn pings once nothing was written or read for the keepalive, and is lost once
// nothing was read for it plus the timeout.
func TestWithKeepAlive(t *testing.T) {
	t.Parallel()
	t.Run("idle", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			c, r := dialRaw(t, mqtt.WithKeepAlive(10*time.Second), mqtt.WithTimeout(2*time.Second))
			for range 3 {
				time.Sleep(10 * time.Second)
				r.expect("c0 00")
				r.send("d0 00")
			}
			time.Sleep(10 * time.Second)
			r.expect("c0 00")
			time.Sleep(2*time.Second - time.Nanosecond)
			synctest.Wait()
			if err := c.Err(); err != nil {
				t.Fatalf("lost early: %v", err)
			}
			time.Sleep(time.Nanosecond)
			<-c.Done()
			if err := c.Err(); !isLost(err, mqtt.ErrKeepAlive) {
				t.Errorf("got %v, want %v", err, mqtt.ErrKeepAlive)
			}
		})
	})
	t.Run("writing", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			// A client writing at QoS 0 needs no ping by the protocol, but a broker that stopped answering is noticed.
			c, r := dialRaw(t, mqtt.WithKeepAlive(10*time.Second), mqtt.WithTimeout(2*time.Second))
			r.drain()
			start := time.Now()
			for c.Err() == nil {
				_ = c.Publish(t.Context(), mqtt.Message{Topic: "a"})
				time.Sleep(time.Second)
			}
			if lost := time.Since(start); !isLost(c.Err(), mqtt.ErrKeepAlive) || lost > 13*time.Second {
				t.Errorf("got %v after %s, want %v after 12s", c.Err(), lost, mqtt.ErrKeepAlive)
			}
		})
	})
}

func TestConn_Lost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, r := dialRaw(t)
		done := result(func() error { return c.Publish(t.Context(), mqtt.Message{Topic: "a", QoS: mqtt.AtLeastOnce}) })
		r.expect("32 05 00 01 61 00 01")
		_ = r.conn.Close()
		if err := <-done; !isLost(err, io.EOF) {
			t.Errorf("got %v, want %v", err, mqtt.ErrConnectionLost)
		}
		<-c.Done()
		if err := c.Err(); !isLost(err, io.EOF) {
			t.Errorf("got %v, want %v", err, mqtt.ErrConnectionLost)
		}
		if err := c.Publish(t.Context(), mqtt.Message{Topic: "a"}); !isLost(err, io.EOF) {
			t.Errorf("got %v, want %v", err, mqtt.ErrConnectionLost)
		}
	})
}

func TestConn_Close(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, r := dialRaw(t)
		pending := result(func() error {
			_, err := c.Subscribe(t.Context(), mqtt.Subscription{Filter: "a"})

			return err
		})
		r.expect("82 06 00 01 00 01 61 00")
		closed := result(c.Close)
		r.expect("e0 00")
		if err := <-closed; err != nil {
			t.Errorf("Close returned %v", err)
		}
		if err := <-pending; !errors.Is(err, mqtt.ErrClosed) {
			t.Errorf("got %v, want %v", err, mqtt.ErrClosed)
		}
		if err := c.Err(); !errors.Is(err, mqtt.ErrClosed) {
			t.Errorf("got %v, want %v", err, mqtt.ErrClosed)
		}
		if err := c.Publish(t.Context(), mqtt.Message{Topic: "a"}); !errors.Is(err, mqtt.ErrClosed) {
			t.Errorf("got %v, want %v", err, mqtt.ErrClosed)
		}
		if err := c.Close(); !errors.Is(err, mqtt.ErrClosed) {
			t.Errorf("got %v, want %v", err, mqtt.ErrClosed)
		}
	})
}

func TestConnect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// The CONNECT, as MQTT 3.1.1 spells it, with every field.
		client, server := net.Pipe()
		r := &raw{t: t, conn: server, r: bufio.NewReader(server)}
		connected := result(func() error {
			c, err := mqtt.Connect(t.Context(), client, mqtt.WithClientID("c"), mqtt.WithKeepAlive(59500*time.Millisecond),
				mqtt.WithWill(mqtt.Message{Topic: "w", Payload: []byte("x"), QoS: mqtt.AtLeastOnce, Retain: true}),
				mqtt.WithCredentials("u", []byte("p")))
			if err == nil {
				if !c.SessionPresent() {
					err = errNoSession
				}
				t.Cleanup(func() { _ = c.Close() })
			}

			return err
		})
		r.expect("10 19 00 04 4d 51 54 54 04 ee 00 3c 00 01 63 00 01 77 00 01 78 00 01 75 00 01 70")
		r.send("20 02 01 00")
		if err := <-connected; err != nil {
			t.Error(err)
		}
		_ = server.Close()

		// No CONNACK in time.
		client, server = net.Pipe()
		r = &raw{t: t, conn: server, r: bufio.NewReader(server)}
		connected = result(func() error {
			_, err := mqtt.Connect(t.Context(), client, mqtt.WithTimeout(time.Second))

			return err
		})
		r.expect("10 0c 00 04 4d 51 54 54 04 02 00 3c 00 00")
		if err := <-connected; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v, want %v", err, context.DeadlineExceeded)
		}

		// Settings the protocol cannot carry.
		for _, option := range []mqtt.Option{
			mqtt.WithKeepAlive(-time.Second), mqtt.WithKeepAlive(1 << 16 * time.Second), mqtt.WithClientID("a\x00"),
			mqtt.WithWill(mqtt.Message{Topic: "#"}), mqtt.WithMaxPacketSize(0),
		} {
			client, _ := net.Pipe()
			if _, err := mqtt.Connect(t.Context(), client, option); !errors.Is(err, mqtt.ErrInvalidRequest) {
				t.Errorf("got %v, want %v", err, mqtt.ErrInvalidRequest)
			}
		}
	})
}
