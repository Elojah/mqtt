package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/elojah/mqtt"
)

func TestDaemon_PubSub(t *testing.T) {
	t.Parallel()
	d := start(t, serveBroker(t, mqtt.WithAuthorize(func(_, filter string) bool {
		return !strings.HasPrefix(filter, "secret/")
	})))
	sub, pub := d.dial(t), d.dial(t)
	for _, tc := range []struct {
		request, want string
	}{
		{"sub 1 sensors/+/temperature", "ok 1"},
		{"sub 2 sensors/#", "ok 2"}, // Matching the same topics: each message still comes once.
		{`sub 0 a\sb/+`, "ok 0"},
		{"sub 1 secret/#", `err mqtt: subscription refused, for "secret/#"`},
		{"sub 1 a/#/b", `err mqtt: invalid request: filter "a/#/b" has a # before its last level`},
		{"sub 1 a b", `err unexpected field "b" after FILTER`},
	} {
		if got := sub.ask(tc.request); got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.request, got, tc.want)
		}
	}

	for _, tc := range []struct {
		request, msg string
	}{
		{"pub 0 0 sensors/kitchen/temperature 21.5", "msg 0 0 sensors/kitchen/temperature 21.5"},
		{"pub 1 0 sensors/kitchen/temperature", "msg 1 0 sensors/kitchen/temperature "},
		{"pub 2 0 sensors/kitchen/humidity 40\r", "msg 2 0 sensors/kitchen/humidity 40"},
		{`pub 2 0 a\sb/c {"x": "a\\b\nc"}`, `msg 0 0 a\sb/c {"x": "a\\b\nc"}`},
	} {
		if got := pub.ask(tc.request); got != "ok" {
			t.Fatalf("%q: got %q, want ok", tc.request, got)
		}
		if got := sub.line(); got != tc.msg {
			t.Errorf("%q: got %q, want %q", tc.request, got, tc.msg)
		}
	}
	if got := pub.ask("pub 0 0 a/+ x"); got != `err mqtt: invalid request: topic "a/+" has a wildcard` {
		t.Errorf("got %q, want the wildcard refused", got)
	}

	// Unsubscribing from one filter leaves the others: sensors/# still matches.
	if got := sub.ask("unsub sensors/+/temperature"); got != "ok" {
		t.Errorf("got %q, want ok", got)
	}
	if got := sub.ask("unsub sensors/#"); got != "ok" {
		t.Errorf("got %q, want ok", got)
	}
	if got := pub.ask("pub 1 0 sensors/kitchen/temperature 22"); got != "ok" {
		t.Fatalf("got %q, want ok", got)
	}
	if got := pub.ask(`pub 1 0 a\sb/c last`); got != "ok" {
		t.Fatalf("got %q, want ok", got)
	}
	if got := sub.line(); got != `msg 0 0 a\sb/c last` {
		t.Errorf("got %q, want only the message a filter left matches", got)
	}
}

// TestDaemon_Retained checks that a retained message goes to each client subscribing, once, but not again to those
// that had it when another subscribes, and again to one subscribing anew.
func TestDaemon_Retained(t *testing.T) {
	t.Parallel()
	d := start(t, serveBroker(t))
	pub, a, b := d.dial(t), d.dial(t), d.dial(t)
	if got := pub.ask("pub 1 1 config/x v1"); got != "ok" {
		t.Fatalf("got %q, want ok", got)
	}
	// The retained message comes with the answer, before or after it.
	want := []string{"msg 1 1 config/x v1", "ok 1"}
	if got := a.askLines("sub 1 config/#", 2); !slices.Equal(got, want) {
		t.Errorf("a: got %q, want %q", got, want)
	}
	if got := b.askLines("sub 1 config/x", 2); !slices.Equal(got, want) {
		t.Errorf("b: got %q, want %q", got, want)
	}

	if got := pub.ask("pub 1 0 config/x v2"); got != "ok" {
		t.Fatalf("got %q, want ok", got)
	}
	for _, c := range []*conn{a, b} {
		if got := c.line(); got != "msg 1 0 config/x v2" {
			t.Errorf("got %q, want v2 alone, v1 not again", got)
		}
	}

	if got := a.ask("unsub config/#"); got != "ok" {
		t.Fatalf("got %q, want ok", got)
	}
	if got := a.askLines("sub 0 config/#", 2); !slices.Equal(got, []string{"msg 0 1 config/x v1", "ok 0"}) {
		t.Errorf("a, subscribing again: got %q, want v1 again", got)
	}
}

// TestDaemon_Drop checks that a client reading slowly loses the messages past --queue, told how many, in order, while
// the others go on.
func TestDaemon_Drop(t *testing.T) {
	t.Parallel()
	d := start(t, "-q", "2", serveBroker(t))
	slow, fast, pub := d.dial(t), d.dial(t), d.dial(t)
	for _, c := range []*conn{slow, fast} {
		if got := c.ask("sub 0 a"); got != "ok 0" {
			t.Fatalf("got %q, want ok 0", got)
		}
	}

	// Past the socket's buffer, which holds a few of them.
	const messages = 40
	payload := strings.Repeat("x", 64<<10)
	for i := range messages {
		if got := pub.ask(fmt.Sprintf("pub 1 0 a %02d%s", i, payload)); got != "ok" {
			t.Fatalf("got %q, want ok", got)
		}
		if got := fast.line(); got != fmt.Sprintf("msg 0 0 a %02d%s", i, payload) {
			t.Fatalf("fast: got %.20q, want message %d", got, i)
		}
	}

	received, dropped, last := 0, 0, -1
	for received+dropped < messages {
		line := slow.line()
		var n int
		if _, err := fmt.Sscanf(line, "drop %d", &n); err == nil {
			dropped += n

			continue
		}
		if _, err := fmt.Sscanf(line, "msg 0 0 a %02d", &n); err != nil || n <= last {
			t.Fatalf("slow: got %.20q after message %d, want a later one", line, last)
		}
		received, last = received+1, n
	}
	if dropped == 0 || received+dropped != messages {
		t.Errorf("got %d messages and %d dropped, want %d in all, some dropped", received, dropped, messages)
	}
}

// TestDaemon_Reconnect checks that a connection lost is made again, subscribed again, and that requests go on.
func TestDaemon_Reconnect(t *testing.T) {
	t.Parallel()
	p := newProxy(t, serveBroker(t))
	d := start(t, p.addr)
	d.logs = func(t *testing.T, stderr string) {
		t.Helper()
		for _, want := range []string{"mqttd: connection to " + p.addr + " lost: ", "mqttd: connected to " + p.addr + " again\n"} {
			if !strings.Contains(stderr, want) {
				t.Errorf("got stderr %q, want %q in it", stderr, want)
			}
		}
	}
	sub, pub := d.dial(t), d.dial(t)
	if got := sub.ask("sub 1 a"); got != "ok 1" {
		t.Fatalf("got %q, want ok 1", got)
	}

	p.cut()
	d.waitLog(t, "connected to "+p.addr+" again")
	if got := pub.ask("pub 1 0 a after"); got != "ok" {
		t.Fatalf("got %q, want ok", got)
	}
	if got := sub.line(); got != "msg 1 0 a after" {
		t.Errorf("got %q, want the message through the new connection", got)
	}
}

// TestDaemon_NotConnected checks that requests fail after --timeout while the broker cannot be reached, telling why.
func TestDaemon_NotConnected(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()

	d := start(t, "-t", "50ms", address)
	d.logs = func(t *testing.T, stderr string) {
		t.Helper()
		if want := "mqttd: cannot connect to " + address + ": "; !strings.HasPrefix(stderr, want) {
			t.Errorf("got stderr %q, want %q first", stderr, want)
		}
	}
	c := d.dial(t)
	for _, request := range []string{"pub 1 0 a x", "sub 1 a"} {
		if got := c.ask(request); !strings.HasPrefix(got, "err not connected to the broker") {
			t.Errorf("%q: got %q, want not connected", request, got)
		}
	}
	if got := c.ask("unsub a"); got != "ok" {
		t.Errorf("got %q, want ok", got)
	}
}

func TestDaemon_Refused(t *testing.T) {
	t.Parallel()
	address := serveBroker(t, mqtt.WithAuthenticate(func(_, username string, password []byte) mqtt.ConnectCode {
		if username == "meter" && string(password) == "secret" {
			return mqtt.Accepted
		}

		return mqtt.BadUsernameOrPassword
	}))
	dir := t.TempDir()
	wrong, right := filepath.Join(dir, "wrong"), filepath.Join(dir, "right")
	if err := os.WriteFile(wrong, []byte("guess\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(right, []byte("secret\r\nnext line\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	path := socketPath(t)
	code, stdout, stderr := runWith(t.Context(), "-s", path, "-u", "meter", "--password-file", wrong, address)
	if want := "mqttd: mqtt: connection refused, bad user name or password\n"; code != exitFailure || stdout != "" || stderr != want {
		t.Errorf("got %d, stdout %q, stderr %q, want %d and %q", code, stdout, stderr, exitFailure, want)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the socket is left: %v", err)
	}

	d := start(t, "-u", "meter", "--password-file", right, address)
	if got := d.dial(t).ask("pub 0 0 a x"); got != "ok" {
		t.Errorf("got %q, want ok", got)
	}
}

// TestDaemon_LastLine checks that a last line without its newline is answered.
func TestDaemon_LastLine(t *testing.T) {
	t.Parallel()
	d := start(t, serveBroker(t))
	c := d.dial(t)
	if _, err := io.WriteString(c, "bogus\npub 0 0 a x"); err != nil {
		t.Fatal(err)
	}
	if err := c.Conn.(interface{ CloseWrite() error }).CloseWrite(); err != nil { //nolint:forcetypeassert // a unix socket
		t.Fatal(err)
	}
	if got := c.line(); got != `err unknown request "bogus": want pub, sub or unsub` {
		t.Errorf("got %q, want bogus refused", got)
	}
	if got := c.line(); got != "ok" {
		t.Errorf("got %q, want ok", got)
	}
	if line, err := c.r.ReadString('\n'); !errors.Is(err, io.EOF) {
		t.Errorf("got %q, %v, want the connection closed", line, err)
	}
}

func TestListen(t *testing.T) {
	t.Parallel()
	t.Run("stale", func(t *testing.T) {
		t.Parallel()
		path := socketPath(t)
		dead, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		if err != nil {
			t.Fatal(err)
		}
		dead.SetUnlinkOnClose(false)
		_ = dead.Close()

		l, err := listen(t.Context(), path)
		if err != nil {
			t.Fatalf("got %v, want the socket of a daemon that died replaced", err)
		}
		_ = l.Close()
	})
	t.Run("live", func(t *testing.T) {
		t.Parallel()
		path := socketPath(t)
		live, err := listen(t.Context(), path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = live.Close() }()

		if l, err := listen(t.Context(), path); !errors.Is(err, errListening) {
			t.Errorf("got %v, %v, want %v", l, err, errListening)
		}
	})
	t.Run("not a socket", func(t *testing.T) {
		t.Parallel()
		path := socketPath(t)
		if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}

		if l, err := listen(t.Context(), path); !errors.Is(err, syscall.EADDRINUSE) {
			t.Errorf("got %v, %v, want %v", l, err, syscall.EADDRINUSE)
		}
		if b, err := os.ReadFile(path); string(b) != "keep" || err != nil { //nolint:gosec // the test's own file
			t.Errorf("the file holds %q, %v, want it kept", b, err)
		}
	})
}
