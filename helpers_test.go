package mqtt_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"

	"github.com/elojah/mqtt"
)

// inbox keeps the messages a handler receives.
type inbox struct {
	mu       sync.Mutex
	messages []mqtt.Message
}

// raw is the broker's end of a connection, spoken to frame by frame.
type raw struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
}

// connect connects to b over net.Pipe, until the test ends.
func connect(tb testing.TB, b *mqtt.Broker, options ...mqtt.Option) *mqtt.Conn {
	tb.Helper()
	client, server := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- b.ServeConn(ctx, server) }()
	c, err := mqtt.Connect(tb.Context(), client, options...)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		_ = c.Close()
		cancel()
		<-served
	})

	return c
}

// dialRaw connects over net.Pipe to a raw broker, which accepts the connection.
func dialRaw(t *testing.T, options ...mqtt.Option) (*mqtt.Conn, *raw) {
	t.Helper()
	client, server := net.Pipe()
	r := &raw{t: t, conn: server, r: bufio.NewReader(server)}
	accepted := make(chan error, 1)
	go func() {
		_, err := r.next()
		if err == nil {
			_, err = server.Write(frame("20 02 00 00"))
		}
		accepted <- err
	}()
	c, err := mqtt.Connect(t.Context(), client, options...)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-accepted; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = server.Close()
		_ = c.Close()
	})

	return c, r
}

// frame returns the bytes hex spells, spaces aside.
func frame(s string) []byte {
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		panic(err)
	}

	return b
}

// handler returns a handler keeping each message in in.
func (in *inbox) handler() mqtt.Option {
	return mqtt.WithHandler(func(m mqtt.Message) {
		in.mu.Lock()
		defer in.mu.Unlock()
		in.messages = append(in.messages, m)
	})
}

// got returns the messages received so far, as "topic payload qos retain".
func (in *inbox) got() []string {
	in.mu.Lock()
	defer in.mu.Unlock()
	got := make([]string, 0, len(in.messages))
	for _, m := range in.messages {
		got = append(got, fmt.Sprintf("%s %s %d %t", m.Topic, m.Payload, m.QoS, m.Retain))
	}

	return got
}

// next reads the next packet whole.
func (r *raw) next() ([]byte, error) {
	header, err := r.r.ReadByte()
	if err != nil {
		return nil, err
	}
	p := []byte{header}
	n := 0
	for i := 0; ; i++ {
		b, err := r.r.ReadByte()
		if err != nil {
			return nil, err
		}
		p = append(p, b)
		n |= int(b&0x7F) << (7 * i)
		if b&0x80 == 0 {
			break
		}
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r.r, body); err != nil {
		return nil, err
	}

	return append(p, body...), nil
}

// expect reads the next packet, and fails the test unless it is want, in hex.
func (r *raw) expect(want string) {
	r.t.Helper()
	got, err := r.next()
	if err != nil {
		r.t.Fatalf("got %v, want % x", err, frame(want))
	}
	if !bytes.Equal(got, frame(want)) {
		r.t.Fatalf("got % x, want % x", got, frame(want))
	}
}

// send writes a packet, in hex.
func (r *raw) send(s string) {
	r.t.Helper()
	if _, err := r.conn.Write(frame(s)); err != nil {
		r.t.Fatal(err)
	}
}

// drain reads and drops every packet until the connection closes.
func (r *raw) drain() {
	go func() {
		for {
			if _, err := r.next(); err != nil {
				return
			}
		}
	}()
}

// result runs f in a goroutine, and returns a channel receiving its error.
func result(f func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- f() }()

	return done
}

// pending fails the test if done received already.
func pending(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("returned %v, want it pending", err)
	default:
	}
}

// isLost reports whether err is a lost connection's, caused by cause.
func isLost(err, cause error) bool {
	return errors.Is(err, mqtt.ErrConnectionLost) && errors.Is(err, cause)
}
