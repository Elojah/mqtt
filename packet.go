package mqtt

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"unicode/utf8"
)

// packetType is a control packet's type: its fixed header's high nibble.
type packetType uint8

// The control packets of MQTT 3.1.1, section 2.2.1.
const (
	connectPacket     packetType = 1
	connackPacket     packetType = 2
	publishPacket     packetType = 3
	pubackPacket      packetType = 4
	pubrecPacket      packetType = 5
	pubrelPacket      packetType = 6
	pubcompPacket     packetType = 7
	subscribePacket   packetType = 8
	subackPacket      packetType = 9
	unsubscribePacket packetType = 10
	unsubackPacket    packetType = 11
	pingreqPacket     packetType = 12
	pingrespPacket    packetType = 13
	disconnectPacket  packetType = 14
)

const (
	// maxRemainingLength is the most a remaining length's 4 bytes encode: 256 MiB less one.
	maxRemainingLength = 1<<28 - 1
	// maxString is the longest string or binary field, whose length is 2 bytes.
	maxString = 1<<16 - 1
	// protocolName and protocolLevel are MQTT 3.1.1's, in CONNECT.
	protocolName  = "MQTT"
	protocolLevel = 4
)

// Fixed header flags: PUBLISH's, and the reserved ones PUBREL, SUBSCRIBE and UNSUBSCRIBE must have.
const (
	flagRetain   = 0x01
	flagDup      = 0x08
	flagReserved = 0x02
	qosShift     = 1
)

// CONNECT flags.
const (
	connectCleanSession = 0x02
	connectWill         = 0x04
	connectWillRetain   = 0x20
	connectPassword     = 0x40
	connectUsername     = 0x80
	connectWillQoSShift = 3
)

// packetNames are the packets' names, by type.
var packetNames = [...]string{
	"reserved", "CONNECT", "CONNACK", "PUBLISH", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBSCRIBE", "SUBACK",
	"UNSUBSCRIBE", "UNSUBACK", "PINGREQ", "PINGRESP", "DISCONNECT", "reserved",
}

// packet is a decoded control packet. kind says which of its fields are set.
type packet struct {
	kind packetType
	// id is the packet identifier of a PUBLISH at QoS 1 or 2, of its acks, and of SUBSCRIBE, UNSUBSCRIBE and theirs.
	id uint16

	// message and dup are a PUBLISH's. oversize marks one past the reader's limit, whose payload was skipped.
	message  Message
	dup      bool
	oversize bool

	// connect is a CONNECT's.
	connect *connect

	// sessionPresent and code are a CONNACK's.
	sessionPresent bool
	code           ConnectCode

	// subscriptions are a SUBSCRIBE's, filters an UNSUBSCRIBE's, and codes a SUBACK's.
	subscriptions []Subscription
	filters       []string
	codes         []QoS
}

// connect is a CONNECT's content.
type connect struct {
	// protocol and level are 3.1.1's, or else the rest is not read: a broker answers UnacceptableProtocolVersion.
	protocol     string
	level        uint8
	cleanSession bool
	keepAlive    uint16 // in seconds, 0 for none
	clientID     string
	will         *Message
	hasUsername  bool
	username     string
	hasPassword  bool
	password     []byte
}

// decoder reads a packet's body. Its first error sticks, and every read after it returns zero.
type decoder struct {
	b   []byte
	err error
}

func (t packetType) String() string {
	return packetNames[t&0x0F]
}

// readPacket reads a packet from r: its fixed header, then a body of at most limit bytes. A PUBLISH past limit is
// skipped but for its topic and ID, and returned with oversize set; any other packet past it is a protocol violation.
// A connection closed between packets returns io.EOF, and within one io.ErrUnexpectedEOF.
func readPacket(r *bufio.Reader, limit int) (packet, error) {
	header, err := r.ReadByte()
	if err != nil {
		return packet{}, err
	}
	kind, flags := packetType(header>>4), header&0x0F
	n, err := readRemainingLength(r)
	if err != nil {
		return packet{}, err
	}
	if err := checkFlags(kind, flags); err != nil {
		return packet{}, err
	}
	if n > limit {
		if kind != publishPacket {
			return packet{}, protocolErrorf("%s of %d bytes, past the limit of %d", kind, n, limit)
		}

		return skipPublish(r, flags, n)
	}

	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return packet{}, unexpected(err)
	}

	return parsePacket(kind, flags, body)
}

// readRemainingLength reads a fixed header's remaining length: 7 bits a byte, least significant first, 4 bytes at most.
func readRemainingLength(r io.ByteReader) (int, error) {
	n := 0
	for i := range 4 {
		b, err := r.ReadByte()
		if err != nil {
			return 0, unexpected(err)
		}
		n |= int(b&0x7F) << (7 * i)
		if b&0x80 == 0 {
			return n, nil
		}
	}

	return 0, protocolErrorf("remaining length over 4 bytes")
}

// checkFlags returns an error for a fixed header's flags its type does not allow. PUBLISH's are checked with its body.
func checkFlags(kind packetType, flags byte) error {
	switch kind {
	case publishPacket:
		return nil
	case pubrelPacket, subscribePacket, unsubscribePacket:
		if flags == flagReserved {
			return nil
		}
	case connectPacket, connackPacket, pubackPacket, pubrecPacket, pubcompPacket, subackPacket, unsubackPacket,
		pingreqPacket, pingrespPacket, disconnectPacket:
		if flags == 0 {
			return nil
		}
	default:
		return protocolErrorf("reserved packet type %d", uint8(kind))
	}

	return protocolErrorf("%s with flags %#x", kind, flags)
}

// parsePacket parses the body of a packet of kind with flags.
func parsePacket(kind packetType, flags byte, body []byte) (packet, error) {
	d := &decoder{b: body}
	p := packet{kind: kind}
	switch kind {
	case connectPacket:
		p.connect = d.connect()
	case connackPacket:
		ack := d.byte()
		p.sessionPresent, p.code = ack&0x01 != 0, ConnectCode(d.byte())
		if d.err == nil && (ack&^0x01 != 0 || p.code > NotAuthorized) {
			d.fail(protocolErrorf("CONNACK with flags %#x and return code %d", ack, p.code))
		}
	case publishPacket:
		p.message, p.id, p.dup = d.publish(flags)
		p.message.Payload = d.rest()
	case pubackPacket, pubrecPacket, pubrelPacket, pubcompPacket, unsubackPacket:
		p.id = d.id()
	case subscribePacket:
		p.id = d.id()
		for len(d.b) > 0 && d.err == nil {
			filter := d.string("filter")
			qos := QoS(d.byte())
			if d.err == nil && !qos.valid() {
				d.fail(protocolErrorf("SUBSCRIBE asking for QoS %d", qos))
			}
			p.subscriptions = append(p.subscriptions, Subscription{Filter: filter, QoS: qos})
		}
		d.atLeastOne(len(p.subscriptions))
	case subackPacket:
		p.id = d.id()
		for _, c := range d.rest() {
			if code := QoS(c); code.valid() || code == Refused {
				p.codes = append(p.codes, code)
			} else {
				d.fail(protocolErrorf("SUBACK with return code %#x", c))
			}
		}
		d.atLeastOne(len(p.codes))
	case unsubscribePacket:
		p.id = d.id()
		for len(d.b) > 0 && d.err == nil {
			p.filters = append(p.filters, d.string("filter"))
		}
		d.atLeastOne(len(p.filters))
	case pingreqPacket, pingrespPacket, disconnectPacket:
	}
	if d.err == nil && len(d.b) > 0 {
		d.fail(protocolErrorf("%s with %d bytes left over", kind, len(d.b)))
	}

	return p, d.err
}

// skipPublish reads a PUBLISH of n bytes past the reader's limit: its topic and ID, then skips its payload.
func skipPublish(r *bufio.Reader, flags byte, n int) (packet, error) {
	var size [2]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return packet{}, unexpected(err)
	}
	head := 2 + int(binary.BigEndian.Uint16(size[:])) + 2 // the topic, and an ID, which QoS 0 has not
	head = min(head, n)
	body := make([]byte, head)
	copy(body, size[:])
	if _, err := io.ReadFull(r, body[2:]); err != nil {
		return packet{}, unexpected(err)
	}
	d := &decoder{b: body}
	message, id, dup := d.publish(flags)
	if d.err != nil {
		return packet{}, d.err
	}
	if _, err := r.Discard(n - head); err != nil {
		return packet{}, unexpected(err)
	}
	message.Payload = nil

	return packet{kind: publishPacket, id: id, message: message, dup: dup, oversize: true}, nil
}

// unexpected returns err, but io.ErrUnexpectedEOF for io.EOF: the connection closed within a packet.
func unexpected(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}

	return err
}

func (d *decoder) fail(err error) {
	if d.err == nil {
		d.err = err
	}
	d.b = nil
}

func (d *decoder) byte() byte {
	if len(d.b) < 1 {
		d.fail(protocolErrorf("packet too short"))

		return 0
	}
	b := d.b[0]
	d.b = d.b[1:]

	return b
}

func (d *decoder) uint16() uint16 {
	if len(d.b) < 2 {
		d.fail(protocolErrorf("packet too short"))

		return 0
	}
	v := binary.BigEndian.Uint16(d.b)
	d.b = d.b[2:]

	return v
}

// id reads a packet identifier, which is never 0.
func (d *decoder) id() uint16 {
	id := d.uint16()
	if d.err == nil && id == 0 {
		d.fail(protocolErrorf("packet identifier 0"))
	}

	return id
}

// bytes reads a binary field: its length, then as many bytes.
func (d *decoder) bytes() []byte {
	n := int(d.uint16())
	if len(d.b) < n {
		d.fail(protocolErrorf("packet too short"))

		return nil
	}
	b := d.b[:n:n]
	d.b = d.b[n:]

	return b
}

// string reads a string, which what is: UTF-8, without NUL.
func (d *decoder) string(what string) string {
	b := d.bytes()
	if d.err != nil {
		return ""
	}
	if !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 {
		d.fail(protocolErrorf("%s %q is not UTF-8 without NUL", what, b))

		return ""
	}

	return string(b)
}

// rest returns what is left of the body.
func (d *decoder) rest() []byte {
	b := d.b
	d.b = nil

	return b
}

// atLeastOne fails for a list of n elements, which SUBSCRIBE, SUBACK and UNSUBSCRIBE never have empty.
func (d *decoder) atLeastOne(n int) {
	if d.err == nil && n == 0 {
		d.fail(protocolErrorf("empty list"))
	}
}

// publish reads a PUBLISH's topic and ID, of a packet with flags.
func (d *decoder) publish(flags byte) (Message, uint16, bool) {
	m := Message{QoS: QoS(flags >> qosShift & 0x03), Retain: flags&flagRetain != 0}
	dup := flags&flagDup != 0
	switch {
	case !m.QoS.valid():
		d.fail(protocolErrorf("PUBLISH with QoS 3"))
	case m.QoS == AtMostOnce && dup:
		d.fail(protocolErrorf("PUBLISH at QoS 0 marked DUP"))
	}
	m.Topic = d.string("topic")
	if d.err == nil && (m.Topic == "" || strings.ContainsAny(m.Topic, "+#")) {
		d.fail(protocolErrorf("PUBLISH to topic %q", m.Topic))
	}
	var id uint16
	if m.QoS != AtMostOnce {
		id = d.id()
	}
	if d.err != nil {
		return Message{}, 0, false
	}

	return m, id, dup
}

// connect reads a CONNECT's content. A protocol other than 3.1.1 stops it after the protocol level.
func (d *decoder) connect() *connect {
	c := &connect{protocol: d.string("protocol name"), level: d.byte()}
	if d.err != nil || c.protocol != protocolName || c.level != protocolLevel {
		d.b = nil

		return c
	}
	flags := d.byte()
	c.keepAlive = d.uint16()
	c.clientID = d.string("client identifier")
	c.cleanSession = flags&connectCleanSession != 0
	willQoS := QoS(flags >> connectWillQoSShift & 0x03)
	willRetain := flags&connectWillRetain != 0
	if flags&connectWill != 0 {
		c.will = &Message{Topic: d.string("will topic"), QoS: willQoS, Retain: willRetain}
		c.will.Payload = d.bytes()
	}
	if c.hasUsername = flags&connectUsername != 0; c.hasUsername {
		c.username = d.string("user name")
	}
	if c.hasPassword = flags&connectPassword != 0; c.hasPassword {
		c.password = d.bytes()
	}
	switch {
	case d.err != nil:
	case flags&0x01 != 0:
		d.fail(protocolErrorf("CONNECT with the reserved flag set"))
	case c.will == nil && (willQoS != AtMostOnce || willRetain):
		d.fail(protocolErrorf("CONNECT with a will QoS or retain, and no will"))
	case !willQoS.valid():
		d.fail(protocolErrorf("CONNECT with a will at QoS 3"))
	case c.hasPassword && !c.hasUsername:
		d.fail(protocolErrorf("CONNECT with a password, and no user name"))
	case c.will != nil && CheckTopic(c.will.Topic) != nil:
		d.fail(protocolErrorf("CONNECT with a will to topic %q", c.will.Topic))
	}

	return c
}

// appendPacket appends p, encoded, to b. Its fields must be within the protocol's limits: the callers check them.
func appendPacket(b []byte, p *packet) []byte {
	switch p.kind {
	case connectPacket:
		return appendConnect(b, p.connect)
	case connackPacket:
		var ack byte
		if p.sessionPresent {
			ack = 0x01
		}

		return append(appendHeader(b, connackPacket, 0, 2), ack, byte(p.code))
	case publishPacket:
		return appendPublish(b, &p.message, p.id, p.dup)
	case pubackPacket, pubrecPacket, pubcompPacket, unsubackPacket:
		return binary.BigEndian.AppendUint16(appendHeader(b, p.kind, 0, 2), p.id)
	case pubrelPacket:
		return binary.BigEndian.AppendUint16(appendHeader(b, p.kind, flagReserved, 2), p.id)
	case subscribePacket:
		n := 2
		for _, s := range p.subscriptions {
			n += 2 + len(s.Filter) + 1
		}
		b = binary.BigEndian.AppendUint16(appendHeader(b, subscribePacket, flagReserved, n), p.id)
		for _, s := range p.subscriptions {
			b = append(appendString(b, s.Filter), byte(s.QoS))
		}

		return b
	case subackPacket:
		b = binary.BigEndian.AppendUint16(appendHeader(b, subackPacket, 0, 2+len(p.codes)), p.id)
		for _, c := range p.codes {
			b = append(b, byte(c))
		}

		return b
	case unsubscribePacket:
		n := 2
		for _, f := range p.filters {
			n += 2 + len(f)
		}
		b = binary.BigEndian.AppendUint16(appendHeader(b, unsubscribePacket, flagReserved, n), p.id)
		for _, f := range p.filters {
			b = appendString(b, f)
		}

		return b
	case pingreqPacket, pingrespPacket, disconnectPacket:
		return appendHeader(b, p.kind, 0, 0)
	}

	return b
}

// appendConnect appends a CONNECT with c's content.
func appendConnect(b []byte, c *connect) []byte {
	flags := byte(0)
	n := 2 + len(protocolName) + 1 + 1 + 2 + 2 + len(c.clientID)
	if c.cleanSession {
		flags |= connectCleanSession
	}
	if c.will != nil {
		flags |= connectWill | byte(c.will.QoS)<<connectWillQoSShift
		if c.will.Retain {
			flags |= connectWillRetain
		}
		n += 2 + len(c.will.Topic) + 2 + len(c.will.Payload)
	}
	if c.hasUsername {
		flags |= connectUsername
		n += 2 + len(c.username)
	}
	if c.hasPassword {
		flags |= connectPassword
		n += 2 + len(c.password)
	}

	b = appendString(appendHeader(b, connectPacket, 0, n), protocolName)
	b = binary.BigEndian.AppendUint16(append(b, protocolLevel, flags), c.keepAlive)
	b = appendString(b, c.clientID)
	if c.will != nil {
		b = appendBytes(appendString(b, c.will.Topic), c.will.Payload)
	}
	if c.hasUsername {
		b = appendString(b, c.username)
	}
	if c.hasPassword {
		b = appendBytes(b, c.password)
	}

	return b
}

// appendPublish appends a PUBLISH of m, with id unless at QoS 0.
func appendPublish(b []byte, m *Message, id uint16, dup bool) []byte {
	flags := byte(m.QoS) << qosShift
	if m.Retain {
		flags |= flagRetain
	}
	if dup {
		flags |= flagDup
	}
	n := 2 + len(m.Topic) + len(m.Payload)
	if m.QoS != AtMostOnce {
		n += 2
	}
	b = appendString(appendHeader(b, publishPacket, flags, n), m.Topic)
	if m.QoS != AtMostOnce {
		b = binary.BigEndian.AppendUint16(b, id)
	}

	return append(b, m.Payload...)
}

// appendHeader appends a fixed header: the type and flags, then the remaining length n.
func appendHeader(b []byte, kind packetType, flags byte, n int) []byte {
	b = append(b, byte(kind)<<4|flags)
	for {
		digit := byte(n & 0x7F)
		n >>= 7
		if n == 0 {
			return append(b, digit)
		}
		b = append(b, digit|0x80)
	}
}

// appendString appends s with its length, at most maxString.
func appendString(b []byte, s string) []byte {
	return append(binary.BigEndian.AppendUint16(b, uint16(len(s)&maxString)), s...)
}

// appendBytes appends p with its length, at most maxString.
func appendBytes(b, p []byte) []byte {
	return append(binary.BigEndian.AppendUint16(b, uint16(len(p)&maxString)), p...)
}

// publishSize returns the remaining length of a PUBLISH of m.
func publishSize(m *Message) int {
	n := 2 + len(m.Topic) + len(m.Payload)
	if m.QoS != AtMostOnce {
		n += 2
	}

	return n
}
