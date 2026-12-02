package main

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	// maxLine is the longest request line mqttd takes.
	maxLine = 64 << 20
	// maxName is the longest topic or filter: its length takes 2 bytes in a packet.
	maxName = 1<<16 - 1
)

var (
	// errMessage is wrapped by the error for a msg line mqttd should not have written.
	errMessage = errors.New("invalid message from mqttd")
	// errInvalidEscape is wrapped by the error for an escape sequence that is not one.
	errInvalidEscape = errors.New("invalid escape")
)

// message is a msg line, parsed.
type message struct {
	topic   []byte
	payload []byte
	retain  bool
}

// checkName returns a *usageError for a topic, or a filter, mqttd would refuse: an empty one, one past 65535 bytes,
// one that is not UTF-8 or holds a NUL, or in a topic, a wildcard, and in a filter, one not alone in its level, or a #
// before the last level. It is the check of the library's CheckTopic and CheckFilter, which mqtt does not import.
func checkName(what, name string, filter bool) error {
	switch {
	case name == "":
		return usagef("empty %s", what)
	case len(name) > maxName:
		return usagef("%s too long, %d bytes: want %d at most", what, len(name), maxName)
	case !utf8.ValidString(name):
		return usagef("invalid %s %q: not UTF-8", what, name)
	case strings.IndexByte(name, 0) >= 0:
		return usagef("invalid %s %q: holds a NUL", what, name)
	case !filter && strings.ContainsAny(name, "+#"):
		return usagef("invalid %s %q: + and # are a filter's wildcards", what, name)
	case !filter:
		return nil
	}
	for rest := name; ; {
		level, after, more := strings.Cut(rest, "/")
		if strings.ContainsAny(level, "+#") && len(level) != 1 {
			return usagef("invalid %s %q: a wildcard shares its level", what, name)
		}
		if level == "#" && more {
			return usagef("invalid %s %q: # before the last level", what, name)
		}
		if !more {
			return nil
		}
		rest = after
	}
}

// parseMessage parses line, a msg line without its newline, unescaping its topic and payload in place.
func parseMessage(line []byte) (message, error) {
	var m message
	fields := bytes.SplitN(line, []byte(" "), 5)
	if len(fields) != 5 || string(fields[0]) != "msg" {
		return m, fmt.Errorf("%w: %.80q", errMessage, line)
	}
	switch string(fields[2]) {
	case "0":
	case "1":
		m.retain = true
	default:
		return m, fmt.Errorf("%w: %.80q", errMessage, line)
	}
	var err error
	if m.topic, err = unescape(fields[3], true); err != nil {
		return m, fmt.Errorf("%w: %w", errMessage, err)
	}
	if m.payload, err = unescape(fields[4], false); err != nil {
		return m, fmt.Errorf("%w: %w", errMessage, err)
	}

	return m, nil
}

// appendEscaped appends s escaped: \\ for a backslash, \n for a line feed, \r for a carriage return, and in a name, a
// topic or a filter, \s for a space. mqttd's is the same.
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

// unescape returns b unescaped, in place. In a name, \s stands for a space. mqttd's is the same.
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
	return fmt.Errorf("%w %q: want \\\\, \\n, \\r, or \\s in a name", errInvalidEscape, s)
}
