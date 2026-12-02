package mqtt

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"
)

// BrokerOption configures a Broker.
type BrokerOption func(config *brokerConfig)

// brokerConfig is what BrokerOptions set.
type brokerConfig struct {
	authenticate func(clientID, username string, password []byte) ConnectCode
	authorize    func(clientID, filter string) bool
}

const (
	// sessionQueue is how many packets a client may have waiting to be written: past it, the client is disconnected.
	sessionQueue = 1024
	// connectTimeout is how long a connection has to send CONNECT.
	connectTimeout = 10 * time.Second
	// maxBatch is how many packets a session's writer writes at once at most.
	maxBatch = 64
)

var (
	// errTakenOver ends a session whose client identifier connected again.
	errTakenOver = errors.New("mqtt: client identifier connected again")
	// errSlow ends a session whose client reads slower than its messages come.
	errSlow = errors.New("mqtt: client reads slower than its messages come")
)

// Broker is a broker in memory, for tests and examples: clean sessions only, CleanSession 0 served as 1, QoS 0, 1 and
// 2 both ways, retained messages, wills, and the keepalive, after which it closes a silent connection. A client
// identifier connecting again takes over its first connection, and a client that reads slower than its messages come
// is disconnected. It neither persists nor retransmits anything.
type Broker struct {
	config brokerConfig

	mu       sync.Mutex
	sessions map[string]*session
	retained map[string]Message
	assigned int
}

// session is a client's connection to a Broker.
type session struct {
	broker    *Broker
	conn      net.Conn
	id        string
	keepAlive time.Duration

	// mu guards will, subscriptions, inflight and nextID, and the order of the PUBLISHes queued: a subscription's
	// retained messages before anything published after it.
	mu            sync.Mutex
	will          *Message
	subscriptions map[string]QoS
	// inflight holds the identifiers of the messages sent at QoS 1 or 2, and the ack awaited for each.
	inflight map[uint16]packetType
	nextID   uint16

	out  chan []byte
	done chan struct{}
	end  sync.Once
	// cause is why the session ended, set before done is closed: nil for a DISCONNECT or ctx.
	cause error

	// received holds the identifiers of the QoS 2 messages routed, until their PUBREL. Only the reader touches it.
	received map[uint16]struct{}
}

// WithAuthenticate makes the Broker accept a connection only once authenticate returns Accepted for it, and refuse it
// with the code returned otherwise. username is empty without one, and password nil.
func WithAuthenticate(authenticate func(clientID, username string, password []byte) ConnectCode) BrokerOption {
	return func(config *brokerConfig) {
		config.authenticate = authenticate
	}
}

// WithAuthorize makes the Broker grant a subscription only once authorize returns true for it, and refuse it otherwise.
func WithAuthorize(authorize func(clientID, filter string) bool) BrokerOption {
	return func(config *brokerConfig) {
		config.authorize = authorize
	}
}

// NewBroker returns a Broker without sessions nor retained messages.
func NewBroker(options ...BrokerOption) *Broker {
	b := &Broker{sessions: make(map[string]*session), retained: make(map[string]Message)}
	for _, option := range options {
		option(&b.config)
	}

	return b
}

// Serve serves each connection l accepts until ctx is done or Accept fails, then closes l and the connections, and
// returns once they are closed: nil once ctx is done.
func (b *Broker) Serve(ctx context.Context, l net.Listener) error {
	// The deferred calls run in reverse: cancel, which ends the connections, then wait.
	var conns sync.WaitGroup
	defer conns.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	context.AfterFunc(ctx, func() { _ = l.Close() })

	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			return err
		}
		conns.Go(func() { _ = b.ServeConn(ctx, conn) })
	}
}

// ServeConn serves conn until the client disconnects or ctx is done, and closes it. It returns nil after a DISCONNECT,
// or once ctx is done, a *ConnectError for a connection it refused, and else what ended it: io.EOF for a client gone
// without a DISCONNECT, whose will it publishes, os.ErrDeadlineExceeded past the keepalive, or a protocol violation.
func (b *Broker) ServeConn(ctx context.Context, conn net.Conn) error {
	r := bufio.NewReaderSize(conn, readBuffer)
	_ = conn.SetReadDeadline(time.Now().Add(connectTimeout))
	s, err := b.accept(conn, r)
	if err != nil {
		_ = conn.Close()

		return err
	}
	stop := context.AfterFunc(ctx, func() { s.close(nil, false) })
	defer stop()

	go s.write()
	s.serve(r)
	<-s.done

	return s.cause
}

// publish keeps m if retained, and sends it to each session subscribed to its topic.
func (b *Broker) publish(m Message) {
	b.mu.Lock()
	if m.Retain {
		if len(m.Payload) == 0 {
			delete(b.retained, m.Topic)
		} else {
			b.retained[m.Topic] = m
		}
	}
	sessions := make([]*session, 0, len(b.sessions))
	for _, s := range b.sessions {
		sessions = append(sessions, s)
	}
	b.mu.Unlock()

	for _, s := range sessions {
		if !s.deliver(m) {
			s.close(fmt.Errorf("%w: %q", errSlow, s.id), true)
		}
	}
}

// accept reads CONNECT from conn, and answers CONNACK: it returns the session, or the refusal.
func (b *Broker) accept(conn net.Conn, r *bufio.Reader) (*session, error) {
	p, err := readPacket(r, defaultMaxPacket)
	if err != nil {
		return nil, err
	}
	if p.kind != connectPacket {
		return nil, protocolErrorf("%s before CONNECT", p.kind)
	}
	c := p.connect
	code := Accepted
	switch {
	case c.protocol != protocolName || c.level != protocolLevel:
		code = UnacceptableProtocolVersion
	case c.clientID == "" && !c.cleanSession:
		code = IdentifierRejected
	case b.config.authenticate != nil:
		code = b.config.authenticate(c.clientID, c.username, c.password)
	}
	if code != Accepted {
		_, _ = conn.Write(appendPacket(nil, &packet{kind: connackPacket, code: code}))

		return nil, &ConnectError{Code: code}
	}

	s := &session{
		broker: b, conn: conn, id: c.clientID, keepAlive: time.Duration(c.keepAlive) * time.Second, will: c.will,
		subscriptions: make(map[string]QoS), inflight: make(map[uint16]packetType),
		out: make(chan []byte, sessionQueue), done: make(chan struct{}), received: make(map[uint16]struct{}),
	}
	s.out <- appendPacket(nil, &packet{kind: connackPacket})

	b.mu.Lock()
	if s.id == "" {
		b.assigned++
		s.id = fmt.Sprintf("mqtt-%d", b.assigned)
	}
	old := b.sessions[s.id]
	b.sessions[s.id] = s
	b.mu.Unlock()
	if old != nil {
		old.close(errTakenOver, true)
	}

	return s, nil
}

// serve reads and handles the client's packets until the session ends.
func (s *session) serve(r *bufio.Reader) {
	for {
		if s.keepAlive > 0 {
			_ = s.conn.SetReadDeadline(time.Now().Add(s.keepAlive * 3 / 2))
		} else {
			_ = s.conn.SetReadDeadline(time.Time{})
		}
		p, err := readPacket(r, defaultMaxPacket)
		if err == nil {
			err = s.handle(&p)
		}
		if errors.Is(err, errDisconnect) {
			s.close(nil, false)

			return
		}
		if err != nil {
			s.close(err, true)

			return
		}
	}
}

// errDisconnect is handle's for a DISCONNECT.
var errDisconnect = errors.New("mqtt: disconnect")

// handle handles a packet from the client.
func (s *session) handle(p *packet) error {
	switch p.kind {
	case publishPacket:
		s.receive(p)
	case pubrelPacket:
		delete(s.received, p.id)
		s.send(appendPacket(nil, &packet{kind: pubcompPacket, id: p.id}))
	case pubackPacket, pubcompPacket:
		s.mu.Lock()
		if s.inflight[p.id] == p.kind {
			delete(s.inflight, p.id)
		}
		s.mu.Unlock()
	case pubrecPacket:
		s.mu.Lock()
		awaited := s.inflight[p.id] == pubrecPacket
		if awaited {
			s.inflight[p.id] = pubcompPacket
		}
		s.mu.Unlock()
		if awaited {
			s.send(appendPacket(nil, &packet{kind: pubrelPacket, id: p.id}))
		}
	case subscribePacket:
		s.subscribe(p)
	case unsubscribePacket:
		s.mu.Lock()
		for _, f := range p.filters {
			delete(s.subscriptions, f)
		}
		s.mu.Unlock()
		s.send(appendPacket(nil, &packet{kind: unsubackPacket, id: p.id}))
	case pingreqPacket:
		s.send(appendPacket(nil, &packet{kind: pingrespPacket}))
	case disconnectPacket:
		return errDisconnect
	case connectPacket, connackPacket, subackPacket, unsubackPacket, pingrespPacket:
		return protocolErrorf("%s from a client", p.kind)
	}

	return nil
}

// receive routes a PUBLISH, then acknowledges it. A QoS 2 message is routed once, until its PUBREL.
func (s *session) receive(p *packet) {
	route := !p.oversize
	switch p.message.QoS {
	case AtMostOnce:
	case AtLeastOnce:
		defer s.send(appendPacket(nil, &packet{kind: pubackPacket, id: p.id}))
	case ExactlyOnce:
		if _, ok := s.received[p.id]; ok {
			route = false
		}
		s.received[p.id] = struct{}{}
		defer s.send(appendPacket(nil, &packet{kind: pubrecPacket, id: p.id}))
	case Refused:
	}
	if route {
		s.broker.publish(p.message)
	}
}

// subscribe grants a SUBSCRIBE's subscriptions, answers SUBACK, then sends the retained messages each matches, in the
// order of their topics.
func (s *session) subscribe(p *packet) {
	codes := make([]QoS, len(p.subscriptions))
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, sub := range p.subscriptions {
		if CheckFilter(sub.Filter) != nil || (s.broker.config.authorize != nil && !s.broker.config.authorize(s.id, sub.Filter)) {
			codes[i] = Refused

			continue
		}
		codes[i] = sub.QoS
		s.subscriptions[sub.Filter] = sub.QoS
	}
	s.send(appendPacket(nil, &packet{kind: subackPacket, id: p.id, codes: codes}))

	s.broker.mu.Lock()
	var retained []Message
	for i, sub := range p.subscriptions {
		if codes[i] == Refused {
			continue
		}
		for topic, m := range s.broker.retained {
			if Match(sub.Filter, topic) {
				m.QoS = min(m.QoS, codes[i])
				retained = append(retained, m)
			}
		}
	}
	s.broker.mu.Unlock()
	slices.SortStableFunc(retained, func(a, b Message) int {
		switch {
		case a.Topic < b.Topic:
			return -1
		case a.Topic > b.Topic:
			return 1
		default:
			return 0
		}
	})
	for _, m := range retained {
		if !s.queuePublish(m, true) {
			return
		}
	}
}

// deliver sends m, a message published, unless no subscription matches it, at the most QoS of those that do. It
// returns false if the session's queue is full: the client reads too slowly.
func (s *session) deliver(m Message) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	granted, matched := AtMostOnce, false
	for filter, qos := range s.subscriptions {
		if Match(filter, m.Topic) {
			granted, matched = max(granted, qos), true
		}
	}
	if !matched {
		return true
	}
	m.QoS, m.Retain = min(m.QoS, granted), false

	return s.queuePublish(m, false)
}

// queuePublish queues a PUBLISH of m, with an identifier unless at QoS 0, and returns false if it cannot: all
// identifiers in flight, or, unless block, the queue full. s.mu is held.
func (s *session) queuePublish(m Message, block bool) bool {
	var id uint16
	if m.QoS != AtMostOnce {
		if len(s.inflight) >= maxInFlight {
			return false
		}
		for {
			s.nextID++
			if _, used := s.inflight[s.nextID]; s.nextID != 0 && !used {
				break
			}
		}
		id = s.nextID
		s.inflight[id] = pubackPacket
		if m.QoS == ExactlyOnce {
			s.inflight[id] = pubrecPacket
		}
	}
	b := appendPublish(nil, &m, id, false)
	if block {
		s.send(b)

		return true
	}
	select {
	case s.out <- b:
		return true
	case <-s.done:
		return true
	default:
		return false
	}
}

// send queues b, waiting for room in the queue: the session's own packets, so that its client reading slowly holds up
// its own reads only.
func (s *session) send(b []byte) {
	select {
	case s.out <- b:
	case <-s.done:
	}
}

// close ends the session with cause, nil for an end the client or ctx asked for, and publishes its will if will.
func (s *session) close(cause error, will bool) {
	s.end.Do(func() {
		s.cause = cause
		_ = s.conn.Close()
		close(s.done)

		b := s.broker
		b.mu.Lock()
		if b.sessions[s.id] == s {
			delete(b.sessions, s.id)
		}
		b.mu.Unlock()

		s.mu.Lock()
		last := s.will
		s.mu.Unlock()
		if will && last != nil {
			b.publish(*last)
		}
	})
}

// write writes the queued packets, in batches, until the session ends.
func (s *session) write() {
	var buffers net.Buffers
	for {
		select {
		case b := <-s.out:
			buffers = append(buffers[:0], b)
		case <-s.done:
			return
		}
		for more := true; more && len(buffers) < maxBatch; {
			select {
			case b := <-s.out:
				buffers = append(buffers, b)
			default:
				more = false
			}
		}
		w := buffers
		_, err := w.WriteTo(s.conn)
		clear(buffers)
		if err != nil {
			s.close(err, true)

			return
		}
	}
}
