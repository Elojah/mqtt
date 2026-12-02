package mqtt

import (
	"bufio"
	"context"
	"crypto/tls"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Option configures a Conn.
type Option func(config *config)

// config is what Options set.
type config struct {
	clientID    string
	hasUsername bool
	username    string
	hasPassword bool
	password    []byte
	keepAlive   time.Duration
	timeout     time.Duration
	will        *Message
	handler     func(Message)
	tls         *tls.Config
	maxPacket   int
}

const (
	defaultKeepAlive = time.Minute
	defaultTimeout   = 10 * time.Second
	defaultMaxPacket = 16 << 20
	// readBuffer is the reader's buffer: a packet larger is read past it, into its own slice.
	readBuffer = 4 << 10
	// maxInFlight is how many requests wait for their ack at most: one per packet identifier.
	maxInFlight = 1<<16 - 1
)

// State of an outgoing packet: queued for the writer, taken by it, or canceled by its sender before.
const (
	queued uint32 = iota
	taken
	canceled
)

// Conn is a connection to a broker, from CONNECT to its end, in a clean session: the broker keeps nothing of it once it
// ends. It is safe for concurrent use: requests are in flight together, each waiting for its own ack.
type Conn struct {
	conn           net.Conn
	config         config
	sessionPresent bool

	// mu guards queue, requests and nextID.
	mu       sync.Mutex
	queue    []*outgoing
	requests map[uint16]*request
	nextID   uint16
	// wake tells the writer the queue has packets, and freed a request waiting for a packet identifier that one was.
	wake  chan struct{}
	freed chan struct{}

	// received holds the identifiers of the QoS 2 messages delivered, until their PUBREL. Only the reader touches it.
	received map[uint16]struct{}

	// lastRead and lastWrite are when a packet was last read and written, in Unix nanoseconds.
	lastRead  atomic.Int64
	lastWrite atomic.Int64

	// closing is set once Close is called. done is closed once the connection ended, after err is set.
	closing atomic.Bool
	done    chan struct{}
	end     sync.Once
	err     error
	// goroutines are the reader and the writer.
	goroutines sync.WaitGroup
}

// outgoing is an encoded packet, queued for the writer.
type outgoing struct {
	b []byte
	// id is the packet's identifier, freed if the packet is canceled before it is written, or 0.
	id    uint16
	state atomic.Uint32
	// written, if not nil, is closed once the packet is written.
	written chan struct{}
}

// request is a request in flight, waiting for its final ack.
type request struct {
	// ack is the final ack's type: PUBACK, PUBCOMP, SUBACK or UNSUBACK.
	ack packetType
	// reply is the ack, set before done is closed.
	reply packet
	done  chan struct{}
}

// WithClientID sets the client identifier, which a broker knows the client by: a second connection with the same one
// takes over the first. It is empty by default, for the broker to assign one, which some brokers refuse.
func WithClientID(id string) Option {
	return func(config *config) {
		config.clientID = id
	}
}

// WithCredentials sends a user name, and a password unless it is nil.
func WithCredentials(username string, password []byte) Option {
	return func(config *config) {
		config.hasUsername, config.username = true, username
		config.hasPassword, config.password = password != nil, password
	}
}

// WithKeepAlive sets the keepalive, rounded up to whole seconds, 18h12m15s at most: the broker closes the connection
// once nothing came from the client for one and a half times it. Conn sends PINGREQ once nothing was written, or
// nothing read, for that long, and closes the connection once nothing was read for it plus the timeout, or half the
// keepalive without one. It is 1m by default, and 0 turns it off.
func WithKeepAlive(keepAlive time.Duration) Option {
	return func(config *config) {
		config.keepAlive = keepAlive
	}
}

// WithTimeout bounds each request, on top of its ctx: Dial and Connect until CONNACK, Publish until written at QoS 0 and
// acknowledged otherwise, Subscribe and Unsubscribe until acknowledged. It bounds each write too, past which the
// connection is lost. It is 10s by default, and 0 leaves only ctx. A request that runs out of time fails with
// context.DeadlineExceeded.
func WithTimeout(timeout time.Duration) Option {
	return func(config *config) {
		config.timeout = timeout
	}
}

// WithWill sets the will: a message the broker publishes once the connection is lost, but not once Close ends it.
func WithWill(will Message) Option {
	return func(config *config) {
		config.will = &will
	}
}

// WithHandler sets the handler of the messages received, nil by default, which drops them. It is called in order, one
// message at a time, from the goroutine reading the connection: while it runs, nothing else is read, acks included, so
// it must not wait on the Conn, nor call Close, which waits for it. A message at QoS 1 is acknowledged once it returns.
// The message is the handler's to keep.
func WithHandler(handler func(Message)) Option {
	return func(config *config) {
		config.handler = handler
	}
}

// WithTLS makes Dial speak TLS with config, whose ServerName defaults to the address's host.
func WithTLS(tlsConfig *tls.Config) Option {
	return func(config *config) {
		config.tls = tlsConfig
	}
}

// WithMaxPacketSize sets the largest packet read, 16 MiB by default. A larger PUBLISH is acknowledged and dropped, so
// that a large retained message cannot make a subscriber lose its connection again at each subscription: any other
// packet larger is a protocol violation.
func WithMaxPacketSize(size int) Option {
	return func(config *config) {
		config.maxPacket = size
	}
}

func newConfig(options []Option) config {
	config := config{keepAlive: defaultKeepAlive, timeout: defaultTimeout, maxPacket: defaultMaxPacket}
	for _, option := range options {
		option(&config)
	}

	return config
}

// Dial connects to the broker at address, a HOST:PORT, over TCP, or TLS with WithTLS, then as Connect does.
func Dial(ctx context.Context, address string, options ...Option) (*Conn, error) {
	config := newConfig(options)
	if err := config.check(); err != nil {
		return nil, err
	}
	b := newBound(ctx, config.timeout)
	dialer := &net.Dialer{Deadline: b.deadline}
	var conn net.Conn
	var err error
	if config.tls != nil {
		conn, err = (&tls.Dialer{NetDialer: dialer, Config: config.tls}).DialContext(ctx, "tcp", address)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", address)
	}
	if err != nil {
		if boundErr := b.err(); boundErr != nil {
			return nil, boundErr
		}

		return nil, err
	}

	return start(b, conn, config)
}

// Connect sends CONNECT over conn, and returns the Conn once the broker accepted it, or else a *ConnectError. It takes
// conn: it closes it if it fails, and Close does.
func Connect(ctx context.Context, conn net.Conn, options ...Option) (*Conn, error) {
	config := newConfig(options)
	if err := config.check(); err != nil {
		_ = conn.Close()

		return nil, err
	}

	return start(newBound(ctx, config.timeout), conn, config)
}

// Publish sends m, and returns once it is written at QoS 0, acknowledged with PUBACK at QoS 1, with PUBCOMP at QoS 2.
// Nothing is retried: a message whose connection was lost before its ack may have been delivered, or not.
func (c *Conn) Publish(ctx context.Context, m Message) error {
	switch err := CheckTopic(m.Topic); {
	case err != nil:
		return err
	case !m.QoS.valid():
		return requestErrorf("QoS %d: want 0, 1 or 2", m.QoS)
	case publishSize(&m) > maxRemainingLength:
		return requestErrorf("message of %d bytes: want %d at most", len(m.Payload), maxRemainingLength-publishSize(&Message{Topic: m.Topic, QoS: m.QoS}))
	}

	if m.QoS == AtMostOnce {
		if err := c.open(); err != nil {
			return err
		}
		b := newBound(ctx, c.config.timeout)
		if err := b.err(); err != nil {
			return err
		}
		o := &outgoing{b: appendPublish(nil, &m, 0, false), written: make(chan struct{})}
		c.enqueue(o)
		if err := c.await(b, o.written); err != nil {
			o.cancel()

			return err
		}

		return nil
	}

	ack := pubackPacket
	if m.QoS == ExactlyOnce {
		ack = pubcompPacket
	}
	_, err := c.do(ctx, ack, func(b []byte, id uint16) []byte { return appendPublish(b, &m, id, false) })

	return err
}

// Subscribe subscribes to each filter, and returns the QoS the broker granted each, Refused for one it refused, in
// which case it returns a *SubscribeError naming the first: the others are subscribed. The broker sends the retained
// messages matching each filter, even one subscribed already, with Retain set.
func (c *Conn) Subscribe(ctx context.Context, subscriptions ...Subscription) ([]QoS, error) {
	if len(subscriptions) == 0 {
		return nil, requestErrorf("no subscription")
	}
	size := 2
	for _, s := range subscriptions {
		if err := CheckFilter(s.Filter); err != nil {
			return nil, err
		}
		if !s.QoS.valid() {
			return nil, requestErrorf("QoS %d: want 0, 1 or 2", s.QoS)
		}
		size += 2 + len(s.Filter) + 1
	}
	if size > maxRemainingLength {
		return nil, requestErrorf("subscriptions of %d bytes: want %d at most", size, maxRemainingLength)
	}

	ack, err := c.do(ctx, subackPacket, func(b []byte, id uint16) []byte {
		return appendPacket(b, &packet{kind: subscribePacket, id: id, subscriptions: subscriptions})
	})
	if err != nil {
		return nil, err
	}
	if len(ack.codes) != len(subscriptions) {
		return nil, protocolErrorf("SUBACK with %d return codes for %d subscriptions", len(ack.codes), len(subscriptions))
	}
	for i, code := range ack.codes {
		if code == Refused {
			return ack.codes, &SubscribeError{Filter: subscriptions[i].Filter}
		}
	}

	return ack.codes, nil
}

// Unsubscribe unsubscribes from each filter, which must be as subscribed: a filter is a string, not a pattern.
func (c *Conn) Unsubscribe(ctx context.Context, filters ...string) error {
	if len(filters) == 0 {
		return requestErrorf("no filter")
	}
	size := 2
	for _, f := range filters {
		if err := CheckFilter(f); err != nil {
			return err
		}
		size += 2 + len(f)
	}
	if size > maxRemainingLength {
		return requestErrorf("filters of %d bytes: want %d at most", size, maxRemainingLength)
	}

	_, err := c.do(ctx, unsubackPacket, func(b []byte, id uint16) []byte {
		return appendPacket(b, &packet{kind: unsubscribePacket, id: id, filters: filters})
	})

	return err
}

// Close sends DISCONNECT, so that the broker drops the will, then closes the connection, and returns once the handler
// is no longer called. Requests in flight fail with ErrClosed. It returns ErrClosed when called again.
func (c *Conn) Close() error {
	if !c.closing.CompareAndSwap(false, true) {
		return ErrClosed
	}
	select {
	case <-c.done:
	default:
		o := &outgoing{b: appendHeader(nil, disconnectPacket, 0, 0), written: make(chan struct{})}
		c.enqueue(o)
		timeout := c.config.timeout
		if timeout <= 0 {
			timeout = defaultTimeout
		}
		timer := time.NewTimer(timeout)
		select {
		case <-o.written:
		case <-c.done:
		case <-timer.C:
		}
		timer.Stop()
	}
	c.fail(ErrClosed)
	c.goroutines.Wait()

	return nil
}

// Done returns a channel closed once the connection ended: lost, or closed.
func (c *Conn) Done() <-chan struct{} {
	return c.done
}

// Err returns why the connection ended: ErrClosed after Close, or else an error matching ErrConnectionLost, which wraps
// its cause. It returns nil while the connection is open.
func (c *Conn) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

// SessionPresent reports whether the broker had a session for the client identifier: never, for a clean session.
func (c *Conn) SessionPresent() bool {
	return c.sessionPresent
}

// check returns a *RequestError for a setting the protocol cannot carry.
func (c *config) check() error {
	switch {
	case !validField(c.clientID):
		return requestErrorf("client identifier %q: want UTF-8 without NUL, %d bytes at most", c.clientID, maxString)
	case c.hasUsername && !validField(c.username):
		return requestErrorf("user name: want UTF-8 without NUL, %d bytes at most", maxString)
	case len(c.password) > maxString:
		return requestErrorf("password of %d bytes: want %d at most", len(c.password), maxString)
	case c.keepAlive < 0 || c.keepAlive > maxString*time.Second:
		return requestErrorf("keepalive %s: want 0 to %s", c.keepAlive, maxString*time.Second)
	case c.maxPacket <= 0:
		return requestErrorf("max packet size %d: want 1 or more", c.maxPacket)
	case c.will == nil:
		return nil
	}
	if err := CheckTopic(c.will.Topic); err != nil {
		return err
	}
	switch {
	case !c.will.QoS.valid():
		return requestErrorf("will QoS %d: want 0, 1 or 2", c.will.QoS)
	case len(c.will.Payload) > maxString:
		return requestErrorf("will of %d bytes: want %d at most", len(c.will.Payload), maxString)
	default:
		return nil
	}
}

// start sends CONNECT over conn, waits for CONNACK, then starts the reader and the writer.
func start(b bound, conn net.Conn, config config) (*Conn, error) {
	config.keepAlive = (config.keepAlive + time.Second - 1).Truncate(time.Second)
	hello := &connect{
		protocol: protocolName, level: protocolLevel, cleanSession: true,
		keepAlive: uint16(config.keepAlive / time.Second), //nolint:gosec // check bounds it
		clientID:  config.clientID, will: config.will,
		hasUsername: config.hasUsername, username: config.username, hasPassword: config.hasPassword, password: config.password,
	}

	r := bufio.NewReaderSize(conn, readBuffer)
	stop := watch(b, conn)
	ack, err := handshake(conn, r, appendConnect(nil, hello), config.maxPacket)
	stop()
	if err != nil {
		_ = conn.Close()
		if boundErr := b.err(); boundErr != nil {
			return nil, boundErr
		}

		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})

	now := time.Now().UnixNano()
	c := &Conn{
		conn: conn, config: config, sessionPresent: ack.sessionPresent,
		requests: make(map[uint16]*request), wake: make(chan struct{}, 1), freed: make(chan struct{}, 1),
		received: make(map[uint16]struct{}), done: make(chan struct{}),
	}
	c.lastRead.Store(now)
	c.lastWrite.Store(now)
	c.goroutines.Go(func() { c.read(r) })
	c.goroutines.Go(c.write)

	return c, nil
}

// handshake writes request, a CONNECT, and reads the CONNACK answering it.
func handshake(conn net.Conn, r *bufio.Reader, request []byte, limit int) (packet, error) {
	if _, err := conn.Write(request); err != nil {
		return packet{}, &lostError{cause: err}
	}
	ack, err := readPacket(r, limit)
	switch {
	case err != nil:
		return packet{}, &lostError{cause: err}
	case ack.kind != connackPacket:
		return packet{}, &lostError{cause: protocolErrorf("%s answering CONNECT", ack.kind)}
	case ack.code != Accepted:
		return packet{}, &ConnectError{Code: ack.code}
	default:
		return ack, nil
	}
}

// validField reports whether s can be a string field of the protocol, empty or not.
func validField(s string) bool {
	return s == "" || checkString("field", s) == nil
}

// open returns ErrClosed once Close was called, or why the connection ended.
func (c *Conn) open() error {
	if c.closing.Load() {
		return ErrClosed
	}

	return c.Err()
}

// do sends the request encode encodes with a packet identifier, and returns its final ack, of type ack.
func (c *Conn) do(ctx context.Context, ack packetType, encode func(b []byte, id uint16) []byte) (packet, error) {
	if err := c.open(); err != nil {
		return packet{}, err
	}
	b := newBound(ctx, c.config.timeout)
	if err := b.err(); err != nil {
		return packet{}, err
	}
	id, r, err := c.reserve(b, ack)
	if err != nil {
		return packet{}, err
	}
	o := &outgoing{b: encode(nil, id), id: id}
	c.enqueue(o)
	if err := c.await(b, r.done); err != nil {
		// Unless the writer took it already, the request is never sent, and the writer frees its identifier. Else only
		// its ack, or the connection's end, does: a late ack must not answer the next request given it.
		o.cancel()

		return packet{}, err
	}

	return r.reply, nil
}

// reserve takes a free packet identifier for a request waiting for ack, waiting for one while all are in flight.
func (c *Conn) reserve(b bound, ack packetType) (uint16, *request, error) {
	for {
		c.mu.Lock()
		if len(c.requests) < maxInFlight {
			for {
				c.nextID++
				if _, used := c.requests[c.nextID]; c.nextID != 0 && !used {
					break
				}
			}
			r := &request{ack: ack, done: make(chan struct{})}
			c.requests[c.nextID] = r
			id, left := c.nextID, len(c.requests) < maxInFlight
			c.mu.Unlock()
			if left {
				// freed wakes one waiter per identifier freed at most: the next waits on this one.
				c.signalFreed()
			}

			return id, r, nil
		}
		c.mu.Unlock()

		if err := c.await(b, c.freed); err != nil {
			return 0, nil, err
		}
	}
}

// free frees the packet identifier id.
func (c *Conn) free(id uint16) {
	c.mu.Lock()
	delete(c.requests, id)
	c.mu.Unlock()
	c.signalFreed()
}

// signalFreed wakes a request waiting for a packet identifier, if any.
func (c *Conn) signalFreed() {
	select {
	case c.freed <- struct{}{}:
	default:
	}
}

// await waits for ready to be closed, or returns b's error, or the connection's once it ended.
func (c *Conn) await(b bound, ready <-chan struct{}) error {
	timeout, stop := b.timer()
	defer stop()
	select {
	case <-ready:
		return nil
	case <-c.done:
		select {
		case <-ready:
			return nil
		default:
		}

		return c.open()
	case <-b.ctx.Done():
		return b.ctx.Err()
	case <-timeout:
		return context.DeadlineExceeded
	}
}

// enqueue queues o for the writer.
func (c *Conn) enqueue(o *outgoing) {
	c.mu.Lock()
	c.queue = append(c.queue, o)
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// send queues the packet b, which no one waits for: an ack, or PINGREQ.
func (c *Conn) send(b []byte) {
	c.enqueue(&outgoing{b: b})
}

// fail ends the connection with err, unless it ended already: ErrClosed once Close was called, err as the cause of a
// lost connection otherwise.
func (c *Conn) fail(err error) {
	c.end.Do(func() {
		if c.closing.Load() {
			err = ErrClosed
		} else {
			err = &lostError{cause: err}
		}
		c.err = err
		_ = c.conn.Close()
		close(c.done)
	})
}

// read reads packets until the connection ends, and handles each.
func (c *Conn) read(r *bufio.Reader) {
	for {
		p, err := readPacket(r, c.config.maxPacket)
		if err == nil {
			c.lastRead.Store(time.Now().UnixNano())
			err = c.handle(&p)
		}
		if err != nil {
			c.fail(err)

			return
		}
	}
}

// handle handles a packet from the broker.
func (c *Conn) handle(p *packet) error {
	switch p.kind {
	case publishPacket:
		c.receive(p)
	case pubrecPacket:
		c.mu.Lock()
		r := c.requests[p.id]
		c.mu.Unlock()
		if r != nil && r.ack == pubcompPacket {
			c.send(appendPacket(nil, &packet{kind: pubrelPacket, id: p.id}))
		}
	case pubrelPacket:
		delete(c.received, p.id)
		c.send(appendPacket(nil, &packet{kind: pubcompPacket, id: p.id}))
	case pubackPacket, pubcompPacket, subackPacket, unsubackPacket:
		c.complete(p)
	case pingrespPacket:
	case connectPacket, connackPacket, subscribePacket, unsubscribePacket, pingreqPacket, disconnectPacket:
		return protocolErrorf("%s from the broker", p.kind)
	}

	return nil
}

// receive delivers a PUBLISH to the handler, then acknowledges it. A QoS 2 message is delivered once, until its PUBREL,
// however many times the broker sends it.
func (c *Conn) receive(p *packet) {
	switch p.message.QoS {
	case AtMostOnce:
		c.deliver(p)
	case AtLeastOnce:
		c.deliver(p)
		c.send(appendPacket(nil, &packet{kind: pubackPacket, id: p.id}))
	case ExactlyOnce:
		if _, ok := c.received[p.id]; !ok {
			c.deliver(p)
			c.received[p.id] = struct{}{}
		}
		c.send(appendPacket(nil, &packet{kind: pubrecPacket, id: p.id}))
	case Refused:
	}
}

// deliver calls the handler with p's message, unless p was too large to read.
func (c *Conn) deliver(p *packet) {
	if c.config.handler != nil && !p.oversize {
		c.config.handler(p.message)
	}
}

// complete answers the request p acknowledges, and frees its identifier. An ack of no request in flight is dropped.
func (c *Conn) complete(p *packet) {
	c.mu.Lock()
	r := c.requests[p.id]
	if r == nil || r.ack != p.kind {
		c.mu.Unlock()

		return
	}
	delete(c.requests, p.id)
	c.mu.Unlock()
	c.signalFreed()
	r.reply = *p
	close(r.done)
}

// write writes the queued packets, in batches, and PINGREQ for the keepalive, until the connection ends.
func (c *Conn) write() {
	var batch []*outgoing
	var buffers net.Buffers
	var lastPing int64
	var timer *time.Timer
	if c.config.keepAlive > 0 {
		timer = time.NewTimer(c.config.keepAlive)
		defer timer.Stop()
	}

	for {
		ping := false
		if timer != nil {
			wait, due, err := c.keepAlive(time.Now().UnixNano(), lastPing)
			if err != nil {
				c.fail(err)

				return
			}
			if ping = due; !ping {
				timer.Reset(wait)
				select {
				case <-c.wake:
				case <-timer.C:
					continue
				case <-c.done:
					return
				}
			}
		} else {
			select {
			case <-c.wake:
			case <-c.done:
				return
			}
		}

		c.mu.Lock()
		batch, c.queue = c.queue, batch[:0]
		c.mu.Unlock()
		buffers = buffers[:0]
		for _, o := range batch {
			if o.state.CompareAndSwap(queued, taken) {
				buffers = append(buffers, o.b)
			} else if o.id != 0 {
				c.free(o.id)
			}
		}
		if ping {
			buffers = append(buffers, appendHeader(nil, pingreqPacket, 0, 0))
		}
		if len(buffers) > 0 {
			now := time.Now()
			if c.config.timeout > 0 {
				_ = c.conn.SetWriteDeadline(now.Add(c.config.timeout))
			}
			// WriteTo consumes what it writes: w, not buffers, whose array the next batch reuses.
			w := buffers
			_, err := w.WriteTo(c.conn)
			clear(buffers)
			if err != nil {
				c.fail(err)

				return
			}
			c.lastWrite.Store(now.UnixNano())
			if ping {
				lastPing = now.UnixNano()
			}
		}
		for _, o := range batch {
			if o.written != nil && o.state.Load() == taken {
				close(o.written)
			}
		}
		clear(batch)
	}
}

// keepAlive returns how long the writer may wait at now before the keepalive needs it, or whether PINGREQ is due, or
// the error of a broker that stopped answering. lastPing is when the last PINGREQ was written.
func (c *Conn) keepAlive(now, lastPing int64) (time.Duration, bool, error) {
	keepAlive := int64(c.config.keepAlive)
	grace := int64(c.config.timeout)
	if grace <= 0 {
		grace = keepAlive / 2
	}
	read, wrote := c.lastRead.Load(), c.lastWrite.Load()

	dead := read + keepAlive + grace
	if now >= dead {
		return 0, false, ErrKeepAlive
	}
	// The protocol pings after nothing written for the keepalive. Pinging after nothing read too, once, catches a broker
	// gone silent while the client writes at QoS 0, which needs no answer.
	ping := wrote + keepAlive
	if lastPing < read {
		ping = min(ping, read+keepAlive)
	}
	if now >= ping {
		return 0, true, nil
	}

	return time.Duration(min(ping, dead) - now), false, nil
}

// cancel cancels o unless the writer took it.
func (o *outgoing) cancel() {
	o.state.CompareAndSwap(queued, canceled)
}
