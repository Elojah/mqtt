package main

import (
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/elojah/mqtt"
)

func BenchmarkParseRequest(b *testing.B) {
	line := []byte("pub 1 0 meter/power 1234.5")
	request := make([]byte, len(line))
	b.ReportAllocs()
	for b.Loop() {
		copy(request, line)
		if _, err := parseRequest(request); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRoute routes a message to clients each with a few filters, one of them matching.
func BenchmarkRoute(b *testing.B) {
	s := newSession("", nil, 0, 1<<20, &logger{stderr: io.Discard})
	for i := range 10 {
		far, near := net.Pipe()
		go func() { _, _ = io.Copy(io.Discard, far) }()
		c := s.attach(near)
		b.Cleanup(func() {
			_ = far.Close()
			c.close()
		})
		for _, filter := range []string{fmt.Sprintf("other/%d/#", i), "sensors/+/temperature", "$SYS/#"} {
			c.filters[filter] = mqtt.AtMostOnce
		}
	}
	m := mqtt.Message{Topic: "sensors/kitchen/temperature", Payload: []byte("21.5")}
	b.ReportAllocs()
	for b.Loop() {
		s.route(m)
	}
}
