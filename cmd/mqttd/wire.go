package main

import (
	"bytes"
	"fmt"
	"strconv"

	"github.com/elojah/mqtt"
)

// verb is what a request asks.
type verb uint8

const (
	publish verb = iota
	subscribe
	unsubscribe
)

// request is a request line, parsed.
type request struct {
	verb verb
	// topic is pub's, and filter sub's and unsub's.
	topic  string
	filter string
	// payload is pub's, unescaped in the line it was read in: valid until the next line is read.
	payload []byte
	qos     mqtt.QoS
	retain  bool
}

// wireError is a request line mqttd cannot read.
type wireError struct {
	msg string
}

func (e *wireError) Error() string {
	return e.msg
}

// parseRequest parses line, a request without its newline. A pub's payload is unescaped in place.
func parseRequest(line []byte) (request, error) {
	line = bytes.TrimSuffix(line, []byte("\r"))
	word, rest, _ := bytes.Cut(line, []byte(" "))
	var r request
	var err error
	switch string(word) {
	case "pub":
		r.verb = publish
		var field []byte
		if r.qos, rest, err = parseQoS(rest); err != nil {
			return r, err
		}
		field, rest, _ = bytes.Cut(rest, []byte(" "))
		switch string(field) {
		case "0":
		case "1":
			r.retain = true
		case "":
			return r, wireErrorf("missing RETAIN")
		default:
			return r, wireErrorf("invalid RETAIN %q: want 0 or 1", field)
		}
		field, rest, _ = bytes.Cut(rest, []byte(" "))
		if r.topic, err = parseName("TOPIC", field); err != nil {
			return r, err
		}
		if r.payload, err = unescape(rest, false); err != nil {
			return r, wireErrorf("PAYLOAD: %v", err)
		}
	case "sub":
		r.verb = subscribe
		if r.qos, rest, err = parseQoS(rest); err != nil {
			return r, err
		}
		r.filter, err = parseLast("FILTER", rest)
	case "unsub":
		r.verb = unsubscribe
		r.filter, err = parseLast("FILTER", rest)
	case "":
		err = wireErrorf("empty request: want pub, sub or unsub")
	default:
		err = wireErrorf("unknown request %q: want pub, sub or unsub", word)
	}

	return r, err
}

// parseQoS parses the QOS field first in line, and returns the rest after it.
func parseQoS(line []byte) (mqtt.QoS, []byte, error) {
	field, rest, _ := bytes.Cut(line, []byte(" "))
	switch string(field) {
	case "0":
		return mqtt.AtMostOnce, rest, nil
	case "1":
		return mqtt.AtLeastOnce, rest, nil
	case "2":
		return mqtt.ExactlyOnce, rest, nil
	case "":
		return 0, nil, wireErrorf("missing QOS")
	default:
		return 0, nil, wireErrorf("invalid QOS %q: want 0, 1 or 2", field)
	}
}

// parseLast parses field, the last of a line, as a name, which what is.
func parseLast(what string, field []byte) (string, error) {
	if _, after, found := bytes.Cut(field, []byte(" ")); found {
		return "", wireErrorf("unexpected field %q after %s", after, what)
	}

	return parseName(what, field)
}

// parseName unescapes field, a topic or a filter, which what is.
func parseName(what string, field []byte) (string, error) {
	if len(field) == 0 {
		return "", wireErrorf("missing %s", what)
	}
	name, err := unescape(field, true)
	if err != nil {
		return "", wireErrorf("%s: %v", what, err)
	}

	return string(name), nil
}

// appendMessage appends m's line, with its newline.
func appendMessage(b []byte, m mqtt.Message) []byte {
	retain := byte('0')
	if m.Retain {
		retain = '1'
	}
	b = append(append(b, "msg "...), byte('0'+m.QoS), ' ', retain, ' ')
	b = append(appendEscaped(b, m.Topic, true), ' ')

	return append(appendEscaped(b, m.Payload, false), '\n')
}

// appendDrop appends the line telling n messages were dropped, with its newline.
func appendDrop(b []byte, n int) []byte {
	return append(strconv.AppendInt(append(b, "drop "...), int64(n), 10), '\n')
}

// appendError appends err's answer line, with its newline: an error's text is one line, but for a broker's that is not.
func appendError(b []byte, err error) []byte {
	b = append(b, "err "...)
	for _, c := range []byte(err.Error()) {
		if c == '\n' || c == '\r' {
			c = ' '
		}
		b = append(b, c)
	}

	return append(b, '\n')
}

// appendEscaped appends s escaped: \\ for a backslash, \n for a line feed, \r for a carriage return, and in a name, a
// topic or a filter, \s for a space.
func appendEscaped[T string | []byte](b []byte, s T, name bool) []byte {
	for i := range len(s) {
		switch c := s[i]; {
		case c == '\\':
			b = append(b, '\\', '\\')
		case c == '\n':
			b = append(b, '\\', 'n')
		case c == '\r':
			b = append(b, '\\', 'r')
		case c == ' ' && name:
			b = append(b, '\\', 's')
		default:
			b = append(b, c)
		}
	}

	return b
}

// unescape returns b unescaped, in place. In a name, \s stands for a space.
func unescape(b []byte, name bool) ([]byte, error) {
	i := bytes.IndexByte(b, '\\')
	if i < 0 {
		return b, nil
	}
	out := b[:i]
	for ; i < len(b); i++ {
		c := b[i]
		if c != '\\' {
			out = append(out, c)

			continue
		}
		if i++; i == len(b) {
			return nil, errEscape(`\`)
		}
		switch b[i] {
		case '\\':
			out = append(out, '\\')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 's':
			if !name {
				return nil, errEscape(`\s`)
			}
			out = append(out, ' ')
		default:
			return nil, errEscape(string(b[i-1 : i+1]))
		}
	}

	return out, nil
}

// errEscape returns the error of s, an escape sequence that is not one.
func errEscape(s string) error {
	return wireErrorf("invalid escape %q: want \\\\, \\n, \\r, or \\s in a name", s)
}

// wireErrorf returns a *wireError.
func wireErrorf(format string, args ...any) error {
	return &wireError{msg: fmt.Sprintf(format, args...)}
}
