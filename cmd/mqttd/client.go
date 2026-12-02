package main

import (
	"net"
	"sync"
	"time"

	"github.com/elojah/mqtt"
)

// flushTimeout is how long a client going away has to read what is left for it.
const flushTimeout = time.Second

// client is a connection to mqttd: its subscriptions, and what is queued for it, written by its own goroutine so that
// a client reading slowly holds up no one else.
type client struct {
	conn  net.Conn
	limit int

	// filters and seen, the topics it had a message on, are guarded by the session's mu.
	filters map[string]mqtt.QoS
	seen    map[string]struct{}

	// mu guards lines, messages, dropped, answered and closing.
	mu sync.Mutex
	// lines are the answers and the messages queued, in order. messages counts the messages, at most limit, past which
	// dropped counts those dropped.
	lines    [][]byte
	messages int
	dropped  int
	// answered is closed once the answer queued is written.
	answered chan struct{}
	// closing is set once the client goes, or its connection failed: nothing is queued after.
	closing bool
	wake    chan struct{}
	written chan struct{}
}

// newClient returns the client of conn, holding limit messages at most, and starts its writer.
func newClient(conn net.Conn, limit int) *client {
	c := &client{
		conn: conn, limit: limit, filters: make(map[string]mqtt.QoS), seen: make(map[string]struct{}),
		wake: make(chan struct{}, 1), written: make(chan struct{}),
	}
	go c.write()

	return c
}

// matches reports whether one of c's filters matches topic. The session's mu is held.
func (c *client) matches(topic string) bool {
	for filter := range c.filters {
		if mqtt.Match(filter, topic) {
			return true
		}
	}

	return false
}

// queueAnswer queues an answer, which is never dropped, and returns once it is written, so that a client sending
// requests without reading their answers is not read from either, rather than have them pile up.
func (c *client) queueAnswer(line []byte) {
	answered := make(chan struct{})
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()

		return
	}
	c.lines = append(c.lines, line)
	c.answered = answered
	c.mu.Unlock()
	c.signal()
	select {
	case <-answered:
	case <-c.written:
	}
}

// queueMessage queues a message's line, shared with other clients, unless limit are queued already: then it is dropped,
// and the drop line comes after those queued, before the next message.
func (c *client) queueMessage(line []byte) {
	c.mu.Lock()
	switch {
	case c.closing:
	case c.messages >= c.limit:
		c.dropped++
	default:
		if c.dropped > 0 {
			c.lines = append(c.lines, appendDrop(nil, c.dropped))
			c.dropped = 0
		}
		c.lines = append(c.lines, line)
		c.messages++
	}
	c.mu.Unlock()
	c.signal()
}

// close stops queuing, and returns once what was queued is written, or flushTimeout passed, then closes the connection.
func (c *client) close() {
	c.mu.Lock()
	c.closing = true
	c.mu.Unlock()
	c.signal()
	_ = c.conn.SetWriteDeadline(time.Now().Add(flushTimeout))
	<-c.written
	_ = c.conn.Close()
}

// signal wakes the writer.
func (c *client) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// write writes what is queued, each time all of it at once, and the drop line after it, until the client goes.
func (c *client) write() {
	defer close(c.written)
	var buffers net.Buffers
	for {
		c.mu.Lock()
		for len(c.lines) == 0 && c.dropped == 0 && !c.closing {
			c.mu.Unlock()
			<-c.wake
			c.mu.Lock()
		}
		if len(c.lines) == 0 && c.dropped == 0 {
			c.mu.Unlock()

			return
		}
		buffers = append(buffers[:0], c.lines...)
		if c.dropped > 0 {
			buffers = append(buffers, appendDrop(nil, c.dropped))
			c.dropped = 0
		}
		clear(c.lines)
		c.lines, c.messages = c.lines[:0], 0
		answered := c.answered
		c.answered = nil
		c.mu.Unlock()

		// WriteTo consumes what it writes: w, not buffers, whose array the next batch reuses.
		w := buffers
		_, err := w.WriteTo(c.conn)
		clear(buffers)
		if answered != nil && err == nil {
			close(answered)
		}
		if err != nil {
			c.mu.Lock()
			c.closing = true
			clear(c.lines)
			c.lines = nil
			c.mu.Unlock()

			return
		}
	}
}
