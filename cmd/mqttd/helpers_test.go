package main

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elojah/mqtt"
)

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

// daemon is mqttd running in the test.
type daemon struct {
	path   string
	stderr syncBuffer
	// logs, if set, checks what the daemon wrote to stderr, which is nothing otherwise.
	logs func(t *testing.T, stderr string)
}

// conn is a client's connection to the daemon.
type conn struct {
	net.Conn

	t *testing.T
	r *bufio.Reader
}

// proxy forwards TCP connections to a broker, until cut.
type proxy struct {
	addr string

	mu    sync.Mutex
	conns []net.Conn
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.String()
}

// runWith runs args until ctx is done, and returns the exit status, stdout and stderr.
func runWith(ctx context.Context, args ...string) (int, string, string) {
	var stdout, stderr syncBuffer
	code := run(ctx, args, env{stdout: &stdout, stderr: &stderr})

	return code, stdout.String(), stderr.String()
}

// socketPath returns a path for a unix socket, short enough for sun_path, which t.TempDir's may not be.
func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "mqttd") //nolint:usetesting // t.TempDir's, named for the test, may pass 108 bytes
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	return filepath.Join(dir, "s")
}

// serveBroker serves a Broker with options on 127.0.0.1 until the test ends, and returns its address.
func serveBroker(t *testing.T, options ...mqtt.BrokerOption) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- mqtt.NewBroker(options...).Serve(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("Serve returned %v, want nil", err)
		}
	})

	return l.Addr().String()
}

// start runs the daemon with args until the test ends, listening on a new socket.
func start(t *testing.T, args ...string) *daemon {
	t.Helper()
	d := &daemon{path: socketPath(t)}
	ctx, cancel := context.WithCancel(context.Background())
	type result struct {
		code   int
		stdout string
	}
	ran := make(chan result, 1)
	go func() {
		var stdout syncBuffer
		code := run(ctx, append([]string{"-s", d.path}, args...), env{stdout: &stdout, stderr: &d.stderr})
		ran <- result{code, stdout.String()}
	}()
	t.Cleanup(func() {
		cancel()
		if r := <-ran; r.code != exitOK || r.stdout != "" {
			t.Errorf("got %d, stdout %q, want %d and nothing written", r.code, r.stdout, exitOK)
		}
		if d.logs != nil {
			d.logs(t, d.stderr.String())
		} else if stderr := d.stderr.String(); stderr != "" {
			t.Errorf("got stderr %q, want nothing", stderr)
		}
		if _, err := os.Stat(d.path); !os.IsNotExist(err) {
			t.Errorf("the socket is left: %v", err)
		}
	})

	return d
}

// dial connects to the daemon, waiting for it to listen.
func (d *daemon) dial(t *testing.T) *conn {
	t.Helper()
	var dialer net.Dialer
	for deadline := time.Now().Add(5 * time.Second); ; {
		c, err := dialer.DialContext(t.Context(), "unix", d.path)
		if err == nil {
			t.Cleanup(func() { _ = c.Close() })

			return &conn{t: t, Conn: c, r: bufio.NewReader(c)}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the daemon does not listen: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitLog waits for the daemon to write s to stderr.
func (d *daemon) waitLog(t *testing.T, s string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(d.stderr.String(), s); {
		if time.Now().After(deadline) {
			t.Fatalf("got stderr %q, want %q in it", d.stderr.String(), s)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// ask sends request, and returns the next line, without its newline.
func (c *conn) ask(request string) string {
	c.t.Helper()
	if _, err := io.WriteString(c, request+"\n"); err != nil {
		c.t.Fatal(err)
	}

	return c.line()
}

// askLines sends request, and returns the next n lines, without their newlines, sorted: messages may come before or
// after the answer.
func (c *conn) askLines(request string, n int) []string {
	c.t.Helper()
	lines := []string{c.ask(request)}
	for len(lines) < n {
		lines = append(lines, c.line())
	}
	slices.Sort(lines)

	return lines
}

// line returns the next line, without its newline.
func (c *conn) line() string {
	c.t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	line, err := c.r.ReadString('\n')
	if err != nil {
		c.t.Fatalf("got %q, %v, want a line", line, err)
	}

	return strings.TrimSuffix(line, "\n")
}

// newProxy forwards the connections it accepts to the broker at target, until the test ends.
func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{addr: l.Addr().String()}
	var forwarding sync.WaitGroup
	t.Cleanup(func() {
		_ = l.Close()
		p.cut()
		forwarding.Wait()
	})
	forwarding.Go(func() {
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			var dialer net.Dialer
			broker, err := dialer.DialContext(context.Background(), "tcp", target)
			if err != nil {
				_ = client.Close()

				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, client, broker)
			p.mu.Unlock()
			forwarding.Go(func() { _, _ = io.Copy(broker, client); _ = broker.Close() })
			forwarding.Go(func() { _, _ = io.Copy(client, broker); _ = client.Close() })
		}
	})

	return p
}

// cut closes every connection forwarded so far, as a network failing.
func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}
