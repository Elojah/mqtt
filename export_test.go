package mqtt

import (
	"bufio"
	"bytes"
	"errors"
)

// ErrSkipped is Reencode's for a packet it cannot encode back as it came: a CONNECT of another protocol, which is not
// read past its level, or a PUBLISH past the limit, whose payload is skipped.
var ErrSkipped = errors.New("skipped")

// Reencode reads a packet from b, of at most limit bytes, and returns it encoded again.
func Reencode(b []byte, limit int) ([]byte, error) {
	p, err := readPacket(bufio.NewReader(bytes.NewReader(b)), limit)
	switch {
	case err != nil:
		return nil, err
	case p.oversize, p.kind == connectPacket && (p.connect.protocol != protocolName || p.connect.level != protocolLevel):
		return nil, ErrSkipped
	default:
		return appendPacket(nil, &p), nil
	}
}
