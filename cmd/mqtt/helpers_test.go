package main

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// hangUp, ending a fake's reply, closes the connection after the lines before it.
const hangUp = "\x04"

// syncBuffer is a bytes.Buffer safe for concurrent use.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

// failing is a stdout whose reader stopped, as head does.
type failing struct {
	writes int
}

// fake is an mqttd: it records each request line, and writes what answer returns for it, called one request at a
// time: lines, the answer and messages, or "" to close the connection.
type fake struct {
	path   string
	answer func(request string) string

	l      *net.UnixListener
	served sync.WaitGroup

	mu       sync.Mutex
	requests []string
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

func (f *failing) Write([]byte) (int, error) {
	f.writes++

	return 0, syscall.EPIPE
}

// newFake returns a fake listening until the test ends.
func newFake(t *testing.T, answer func(request string) string) *fake {
	t.Helper()
	f := &fake{path: socketPath(t), answer: answer}
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: f.path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	f.l = l
	f.served.Go(f.serve)
	t.Cleanup(func() {
		_ = l.Close()
		f.served.Wait()
	})

	return f
}

// answerOK answers ok to every request, and ok 0 to sub.
func answerOK(request string) string {
	if strings.HasPrefix(request, "sub ") {
		return "ok 0"
	}

	return "ok"
}

// runWith runs args with stdin, and returns the exit status, stdout and stderr.
func runWith(t *testing.T, stdin io.Reader, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr syncBuffer
	code := run(t.Context(), args, env{stdin: stdin, stdout: &stdout, stderr: &stderr})

	return code, stdout.String(), stderr.String()
}

// runContext runs args until ctx is done, and returns the exit status, stdout and stderr.
func runContext(ctx context.Context, args ...string) (int, string, string) {
	var stdout, stderr syncBuffer
	code := run(ctx, args, env{stdin: strings.NewReader(""), stdout: &stdout, stderr: &stderr})

	return code, stdout.String(), stderr.String()
}

// socketPath returns a path for a unix socket, short enough for sun_path, which t.TempDir's may not be.
func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "mqtt") //nolint:usetesting // t.TempDir's, named for the test, may pass 108 bytes
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	return filepath.Join(dir, "s")
}

// got returns the request lines received so far.
func (f *fake) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.requests...)
}

// serve accepts connections until the listener closes.
func (f *fake) serve() {
	for {
		conn, err := f.l.Accept()
		if err != nil {
			return
		}
		f.served.Go(func() { f.serveConn(conn) })
	}
}

// serveConn answers each request line conn sends.
func (f *fake) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		request := strings.TrimSuffix(line, "\n")
		f.mu.Lock()
		f.requests = append(f.requests, request)
		answer := f.answer(request)
		f.mu.Unlock()
		if answer == "" {
			return
		}
		answer, closing := strings.CutSuffix(answer, hangUp)
		if _, err := io.WriteString(conn, answer+"\n"); err != nil || closing {
			return
		}
	}
}
