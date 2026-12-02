package mqtt_test

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/elojah/mqtt"
)

// FuzzReadPacket checks that any bytes read as a packet either fail, or encode back into bytes that read as the same.
func FuzzReadPacket(f *testing.F) {
	for _, p := range packets {
		f.Add(frame(p))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		once, err := mqtt.Reencode(b, 1<<16)
		if err != nil {
			return
		}
		twice, err := mqtt.Reencode(once, 1<<16)
		if err != nil || !bytes.Equal(once, twice) {
			t.Errorf("% x: encoded as % x, then % x, %v", b, once, twice, err)
		}
	})
}

// FuzzMatch checks Match against a definition by levels: each matches the filter's, + any, until a # matching the
// rest, the parent included, and a $ topic matched by no wildcard at its first level.
func FuzzMatch(f *testing.F) {
	for _, s := range [][2]string{{"a/+/c", "a/b/c"}, {"a/#", "a"}, {"#", "$SYS/x"}, {"+/+", "/x"}, {"a/b", "a/b/"}} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, filter, topic string) {
		if mqtt.CheckFilter(filter) != nil || mqtt.CheckTopic(topic) != nil {
			return
		}
		if got, want := mqtt.Match(filter, topic), match(filter, topic); got != want {
			t.Errorf("Match(%q, %q) = %t, want %t", filter, topic, got, want)
		}
	})
}

// FuzzBroker checks that the Broker serves any bytes, after a CONNECT, without panicking, and ends the connection.
func FuzzBroker(f *testing.F) {
	for _, p := range packets {
		f.Add(frame(p))
	}
	connect := frame("10 0d 00 04 4d 51 54 54 04 02 00 3c 00 01 63")
	f.Fuzz(func(t *testing.T, b []byte) {
		client, server := net.Pipe()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		served := make(chan error, 1)
		go func() { served <- mqtt.NewBroker().ServeConn(ctx, server) }()
		go func() {
			_, _ = client.Write(append(append([]byte(nil), connect...), b...))
			_ = client.Close()
		}()
		go func() {
			var buf [512]byte
			for {
				if _, err := client.Read(buf[:]); err != nil {
					return
				}
			}
		}()
		<-served
	})
}

// match is Match's definition, by levels.
func match(filter, topic string) bool {
	f, l := strings.Split(filter, "/"), strings.Split(topic, "/")
	if strings.HasPrefix(topic, "$") && (f[0] == "+" || f[0] == "#") {
		return false
	}
	for i, level := range f {
		switch {
		case level == "#":
			return true
		case i >= len(l):
			return false
		case level != "+" && level != l[i]:
			return false
		}
	}

	return len(f) == len(l)
}
