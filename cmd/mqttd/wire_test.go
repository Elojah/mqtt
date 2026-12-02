package main

import (
	"bufio"
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/elojah/mqtt"
)

// escapes are text and its escaped form, as a payload and as a name, the escaping mqtt shares.
var escapes = []struct {
	text, payload, name string
}{
	{"", "", ""},
	{"plain", "plain", "plain"},
	{"a b", "a b", `a\sb`},
	{"line\nbreak", `line\nbreak`, `line\nbreak`},
	{"crlf\r\n", `crlf\r\n`, `crlf\r\n`},
	{`back\slash`, `back\\slash`, `back\\slash`},
	{`{"json": "a \"b\""}`, `{"json": "a \\"b\\""}`, `{"json":\s"a\s\\"b\\""}`},
	{"\x00\xff", "\x00\xff", "\x00\xff"},
}

func TestEscape(t *testing.T) {
	t.Parallel()
	for _, tc := range escapes {
		if got := string(appendEscaped(nil, tc.text, false)); got != tc.payload {
			t.Errorf("payload %q: got %q, want %q", tc.text, got, tc.payload)
		}
		if got := string(appendEscaped(nil, tc.text, true)); got != tc.name {
			t.Errorf("name %q: got %q, want %q", tc.text, got, tc.name)
		}
		if got, err := unescape([]byte(tc.payload), false); err != nil || string(got) != tc.text {
			t.Errorf("payload %q: got %q, %v, want %q", tc.payload, got, err, tc.text)
		}
		if got, err := unescape([]byte(tc.name), true); err != nil || string(got) != tc.text {
			t.Errorf("name %q: got %q, %v, want %q", tc.name, got, err, tc.text)
		}
	}
	for _, s := range []string{`\`, `a\`, `\t`, `\x41`} {
		if got, err := unescape([]byte(s), true); err == nil {
			t.Errorf("%q: got %q, want an error", s, got)
		}
	}
	if got, err := unescape([]byte(`a\sb`), false); err == nil {
		t.Errorf(`\s in a payload: got %q, want an error`, got)
	}
}

func TestParseRequest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line string
		want request
	}{
		{"pub 0 0 a hello world", request{verb: publish, topic: "a", payload: []byte("hello world")}},
		{"pub 1 1 a/b", request{verb: publish, topic: "a/b", qos: mqtt.AtLeastOnce, retain: true}},
		{`pub 2 0 a\sb x\ny`, request{verb: publish, topic: "a b", payload: []byte("x\ny"), qos: mqtt.ExactlyOnce}},
		{"pub 0 0 a  two spaces\r", request{verb: publish, topic: "a", payload: []byte(" two spaces")}},
		{"sub 1 sensors/+/temp", request{verb: subscribe, filter: "sensors/+/temp", qos: mqtt.AtLeastOnce}},
		{`sub 0 a\sb/#`, request{verb: subscribe, filter: "a b/#"}},
		{"unsub #\r", request{verb: unsubscribe, filter: "#"}},
	} {
		got, err := parseRequest([]byte(tc.line))
		if err != nil || got.verb != tc.want.verb || got.topic != tc.want.topic || got.filter != tc.want.filter ||
			!bytes.Equal(got.payload, tc.want.payload) || got.qos != tc.want.qos || got.retain != tc.want.retain {
			t.Errorf("%q: got %+v, %v, want %+v", tc.line, got, err, tc.want)
		}
	}
}

func TestParseRequest_Invalid(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line, want string
	}{
		{"", "empty request: want pub, sub or unsub"},
		{"get a", `unknown request "get": want pub, sub or unsub`},
		{"pub", "missing QOS"},
		{"pub 3 0 a", `invalid QOS "3": want 0, 1 or 2`},
		{"pub 0", "missing RETAIN"},
		{"pub 0 yes a", `invalid RETAIN "yes": want 0 or 1`},
		{"pub 0 0", "missing TOPIC"},
		{"pub 0 0  x", "missing TOPIC"},
		{`pub 0 0 a x\`, `PAYLOAD: invalid escape "\\": want \\, \n, \r, or \s in a name`},
		{`pub 0 0 a\t x`, `TOPIC: invalid escape "\\t": want \\, \n, \r, or \s in a name`},
		{"sub", "missing QOS"},
		{"sub 1", "missing FILTER"},
		{"sub 1 a b", `unexpected field "b" after FILTER`},
		{"unsub", "missing FILTER"},
	} {
		_, err := parseRequest([]byte(tc.line))
		if _, ok := errors.AsType[*wireError](err); !ok || err.Error() != tc.want {
			t.Errorf("%q: got %v, want %q", tc.line, err, tc.want)
		}
	}
}

func TestAppend(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		got, want string
	}{
		{string(appendMessage(nil, mqtt.Message{Topic: "a b", Payload: []byte("x\ny"), QoS: 2, Retain: true})), "msg 2 1 a\\sb x\\ny\n"},
		{string(appendMessage(nil, mqtt.Message{Topic: "a"})), "msg 0 0 a \n"},
		{string(appendDrop(nil, 12)), "drop 12\n"},
		{string(appendError(nil, &wireError{msg: "two\nlines\r"})), "err two lines \n"},
	} {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}

func TestReadLine(t *testing.T) {
	t.Parallel()
	r := bufio.NewReaderSize(strings.NewReader("short\n"+strings.Repeat("l", 40)+"\n"+strings.Repeat("x", 70)+"\nlast"), 16)
	var long []byte
	for _, want := range []string{"short\n", strings.Repeat("l", 40) + "\n"} {
		if got, err := readLine(r, &long, 64); string(got) != want || err != nil {
			t.Errorf("got %q, %v, want %q", got, err, want)
		}
	}
	if got, err := readLine(r, &long, 64); !errors.Is(err, errLineTooLong) {
		t.Errorf("got %q, %v, want %v", got, err, errLineTooLong)
	}
}

// FuzzUnescape checks that unescaping what was escaped gives it back, and that any line unescapes, or fails, without
// panicking, into what escapes back to a line unescaping the same.
func FuzzUnescape(f *testing.F) {
	for _, tc := range escapes {
		f.Add(tc.text, tc.name)
	}
	f.Fuzz(func(t *testing.T, text, line string) {
		for _, name := range []bool{false, true} {
			escaped := appendEscaped(nil, text, name)
			if got, err := unescape(escaped, name); err != nil || string(got) != text {
				t.Errorf("%q, name %t: escaped as %q, unescaped as %q, %v", text, name, escaped, got, err)
			}
			got, err := unescape([]byte(line), name)
			if err != nil {
				continue
			}
			again, err := unescape(appendEscaped(nil, got, name), name)
			if err != nil || !bytes.Equal(again, got) {
				t.Errorf("%q, name %t: unescaped as %q, then %q, %v", line, name, got, again, err)
			}
		}
	})
}
