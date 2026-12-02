package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/elojah/mqtt"
)

// The wait before connecting again after a failure, doubling from first to last.
const (
	firstBackoff = time.Second
	lastBackoff  = time.Minute
)

// errNotConnected is wrapped by a request's error once its time ran out waiting for the broker's connection.
var errNotConnected = errors.New("not connected to the broker")

// session holds the broker's connection, connected again once lost, and the subscriptions of mqttd's clients.
type session struct {
	address  string
	settings []mqtt.Option
	timeout  time.Duration
	queue    int
	log      *logger

	// changes serializes the subscriptions' changes, SUBSCRIBE and UNSUBSCRIBE sent and acknowledged included, so that
	// the broker sees them in the table's order.
	changes sync.Mutex

	// mu guards conn, connected, lost, clients and filters, and each client's filters and seen.
	mu sync.Mutex
	// conn is nil while not connected. connected is closed once it is set, and replaced once it is lost.
	conn      *mqtt.Conn
	connected chan struct{}
	// lost is why the last connection, or the last try, failed.
	lost    error
	clients map[*client]struct{}
	// filters maps each filter subscribed to its clients, and the QoS each asked.
	filters map[string]map[*client]mqtt.QoS
}

// newSession returns a session to the broker at address, connected with settings.
func newSession(address string, settings []mqtt.Option, timeout time.Duration, queue int, log *logger) *session {
	return &session{
		address: address, settings: settings, timeout: timeout, queue: queue, log: log,
		connected: make(chan struct{}), clients: make(map[*client]struct{}), filters: make(map[string]map[*client]mqtt.QoS),
	}
}

// run connects to the broker, and again once the connection is lost, until ctx is done, and then closes it. It returns
// the error of a broker refusing the connection, other than as unavailable, which connecting again cannot change.
func (s *session) run(ctx context.Context) error {
	settings := append(s.settings[:len(s.settings):len(s.settings)], mqtt.WithHandler(s.route))
	backoff, lost := firstBackoff, false
	for {
		conn, err := mqtt.Dial(ctx, s.address, settings...)
		if ctx.Err() != nil {
			if conn != nil {
				_ = conn.Close()
			}

			return nil
		}
		if err != nil {
			if refused, ok := errors.AsType[*mqtt.ConnectError](err); ok && refused.Code != mqtt.ServerUnavailable {
				return err
			}
			s.mu.Lock()
			s.lost = err
			s.mu.Unlock()
			s.log.logf("cannot connect to %s: %v; trying again in %s", s.address, err, backoff)
			if !sleep(ctx, backoff) {
				return nil
			}
			backoff = min(2*backoff, lastBackoff)

			continue
		}
		if lost {
			s.log.logf("connected to %s again", s.address)
		}
		backoff, lost = firstBackoff, true
		s.resubscribe(ctx, conn)

		select {
		case <-conn.Done():
			s.disconnect(conn.Err())
			s.log.logf("connection to %s lost: %v", s.address, conn.Err())
		case <-ctx.Done():
			s.disconnect(mqtt.ErrClosed)
			_ = conn.Close()

			return nil
		}
	}
}

// publish publishes m, once connected.
func (s *session) publish(ctx context.Context, m mqtt.Message) error {
	ctx, cancel := s.bound(ctx)
	defer cancel()
	conn, err := s.wait(ctx)
	if err != nil {
		return err
	}

	return conn.Publish(ctx, m)
}

// subscribe subscribes c to filter, once connected, and returns the QoS the broker granted. Every subscription sends
// SUBSCRIBE, even for a filter subscribed already, so that the broker sends c the retained messages.
func (s *session) subscribe(ctx context.Context, c *client, filter string, qos mqtt.QoS) (mqtt.QoS, error) {
	if err := mqtt.CheckFilter(filter); err != nil {
		return 0, err
	}
	ctx, cancel := s.bound(ctx)
	defer cancel()
	// Waiting for the connection before changes, which the next connection takes to subscribe again.
	if _, err := s.wait(ctx); err != nil {
		return 0, err
	}
	s.changes.Lock()
	defer s.changes.Unlock()

	// c is in the table before SUBSCRIBE goes, so that the retained messages answering it reach c.
	s.mu.Lock()
	conn := s.conn
	clients := s.filters[filter]
	if clients == nil {
		clients = make(map[*client]mqtt.QoS)
		s.filters[filter] = clients
	}
	clients[c], c.filters[filter] = qos, qos
	asked := qos
	for _, q := range clients {
		asked = max(asked, q)
	}
	s.mu.Unlock()
	if conn == nil {
		_ = s.drop(ctx, nil, c, filter)

		return 0, s.notConnected()
	}

	granted, err := conn.Subscribe(ctx, mqtt.Subscription{Filter: filter, QoS: asked})
	if err != nil {
		// The broker may have subscribed, if only the SUBACK came late: unsubscribing takes a time of its own.
		ctx, cancel := s.bound(context.WithoutCancel(ctx))
		defer cancel()
		_ = s.drop(ctx, conn, c, filter)

		return 0, err
	}

	return granted[0], nil
}

// unsubscribe unsubscribes c from filter. The broker is told once no client has it.
func (s *session) unsubscribe(ctx context.Context, c *client, filter string) error {
	if err := mqtt.CheckFilter(filter); err != nil {
		return err
	}
	ctx, cancel := s.bound(ctx)
	defer cancel()
	s.changes.Lock()
	defer s.changes.Unlock()
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()

	return s.drop(ctx, conn, c, filter)
}

// attach returns the client of conn.
func (s *session) attach(conn net.Conn) *client {
	c := newClient(conn, s.queue)
	s.mu.Lock()
	s.clients[c] = struct{}{}
	s.mu.Unlock()

	return c
}

// detach unsubscribes c from its filters, and lets it go.
func (s *session) detach(ctx context.Context, c *client) {
	s.mu.Lock()
	delete(s.clients, c)
	filters := make([]string, 0, len(c.filters))
	for filter := range c.filters {
		filters = append(filters, filter)
	}
	s.mu.Unlock()

	for _, filter := range filters {
		if ctx.Err() != nil {
			return
		}
		_ = s.unsubscribe(ctx, c, filter)
	}
}

// route sends m to each client with a filter matching its topic, once however many match. A retained message goes to
// a client only for a topic it has had no message on yet: the broker sends one again to each SUBSCRIBE matching it,
// another client's too, and it may be older than one received since.
func (s *session) route(m mqtt.Message) {
	var line []byte
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.clients {
		if !c.matches(m.Topic) {
			continue
		}
		if _, seen := c.seen[m.Topic]; seen && m.Retain {
			continue
		}
		c.seen[m.Topic] = struct{}{}
		if line == nil {
			line = appendMessage(nil, m)
		}
		c.queueMessage(line)
	}
}

// resubscribe subscribes conn, a new connection, to every filter, then makes it the session's. Each client gets the
// retained messages again: they may have changed while the connection was lost.
func (s *session) resubscribe(ctx context.Context, conn *mqtt.Conn) {
	s.changes.Lock()
	defer s.changes.Unlock()

	s.mu.Lock()
	subscriptions := make([]mqtt.Subscription, 0, len(s.filters))
	for filter, clients := range s.filters {
		asked := mqtt.AtMostOnce
		for _, q := range clients {
			asked = max(asked, q)
		}
		subscriptions = append(subscriptions, mqtt.Subscription{Filter: filter, QoS: asked})
	}
	for c := range s.clients {
		clear(c.seen)
	}
	s.mu.Unlock()

	if len(subscriptions) > 0 {
		ctx, cancel := s.bound(ctx)
		granted, err := conn.Subscribe(ctx, subscriptions...)
		cancel()
		switch {
		case errors.Is(err, mqtt.ErrSubscriptionRefused):
			for i, g := range granted {
				if g == mqtt.Refused {
					s.log.logf("subscribing to %q again: %v", subscriptions[i].Filter, mqtt.ErrSubscriptionRefused)
				}
			}
		case err != nil:
			s.log.logf("subscribing again: %v", err)
		}
	}

	s.mu.Lock()
	s.conn = conn
	close(s.connected)
	s.mu.Unlock()
}

// disconnect forgets the connection, lost to err.
func (s *session) disconnect(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn, s.lost = nil, err
	s.connected = make(chan struct{})
}

// drop takes c out of filter's clients, and unsubscribes conn from filter once it has none, unless conn is nil. c
// forgets the topics no filter of its own matches anymore, so that subscribing again gets their retained messages.
// s.changes is held.
func (s *session) drop(ctx context.Context, conn *mqtt.Conn, c *client, filter string) error {
	s.mu.Lock()
	clients := s.filters[filter]
	delete(clients, c)
	delete(c.filters, filter)
	for topic := range c.seen {
		if !c.matches(topic) {
			delete(c.seen, topic)
		}
	}
	last := clients != nil && len(clients) == 0
	if last {
		delete(s.filters, filter)
	}
	s.mu.Unlock()
	if !last || conn == nil {
		return nil
	}

	return conn.Unsubscribe(ctx, filter)
}

// wait returns the connection once there is one, or an error wrapping errNotConnected once ctx is done.
func (s *session) wait(ctx context.Context) (*mqtt.Conn, error) {
	for {
		s.mu.Lock()
		conn, connected := s.conn, s.connected
		s.mu.Unlock()
		if conn != nil {
			return conn, nil
		}
		select {
		case <-connected:
		case <-ctx.Done():
			return nil, s.notConnected()
		}
	}
}

// notConnected returns the error of a request that found no connection: errNotConnected, and why.
func (s *session) notConnected() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lost == nil {
		return errNotConnected
	}

	return fmt.Errorf("%w: %w", errNotConnected, s.lost)
}

// bound returns ctx bounded by the timeout, from now.
func (s *session) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.timeout <= 0 {
		return context.WithCancel(ctx)
	}

	return context.WithTimeout(ctx, s.timeout)
}

// sleep waits for d, and returns false if ctx is done first.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
