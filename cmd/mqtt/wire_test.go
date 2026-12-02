package main

import (
	"bytes"
	"errors"
	"testing"
)

// escapes are text and its escaped form, as a payload and as a name, the same as mqttd's tests.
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

func TestParseMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		line           string
		topic, payload string
		retain         bool
	}{
		{"msg 0 0 a x", "a", "x", false},
		{"msg 2 1 a\\sb/c two words\\n", "a b/c", "two words\n", true},
		{"msg 1 0 a ", "a", "", false},
	} {
		m, err := parseMessage([]byte(tc.line))
		if err != nil || string(m.topic) != tc.topic || string(m.payload) != tc.payload || m.retain != tc.retain {
			t.Errorf("%q: got %q, %q, %t, %v, want %q, %q, %t", tc.line, m.topic, m.payload, m.retain, err, tc.topic, tc.payload, tc.retain)
		}
	}
	for _, line := range []string{"msg 0 0 a", "msg 0 2 a x", "msg 0 0 a\\ x", "ok 0 0 a x"} {
		if m, err := parseMessage([]byte(line)); !errors.Is(err, errMessage) {
			t.Errorf("%q: got %+v, %v, want %v", line, m, err, errMessage)
		}
	}
}

func TestCheckName(t *testing.T) {
	t.Parallel()
	for _, topic := range []string{"a", "a/b", "/", "a b", "$SYS/x", "é"} {
		if err := checkName("topic", topic, false); err != nil {
			t.Errorf("topic %q: got %v, want nil", topic, err)
		}
	}
	for _, filter := range []string{"#", "+", "a/+/b", "a/#", "+/+", "/#"} {
		if err := checkName("filter", filter, true); err != nil {
			t.Errorf("filter %q: got %v, want nil", filter, err)
		}
	}
	if err := checkName("filter", "a/#/", true); err == nil {
		t.Error("a/#/: got nil, want an error")
	}
	if got := appendEscaped(nil, []byte("a\\b"), false); !bytes.Equal(got, []byte(`a\\b`)) {
		t.Errorf("got %q", got)
	}
}
