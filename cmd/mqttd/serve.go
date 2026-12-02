package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"

	"github.com/elojah/mqtt"
)

const (
	// maxLine is the longest request line: a payload of 32 MiB, escaped at worst.
	maxLine = 64 << 20
	// readBuffer is a connection's buffer, which a longer line grows past.
	readBuffer = 64 << 10
)

var (
	// errListening is returned for a socket another daemon still listens on.
	errListening = errors.New("another daemon listens on the socket")
	// errLineTooLong is a line past maxLine.
	errLineTooLong = errors.New("line too long")
)

// listen listens on the unix socket at path. A socket left by a daemon that died is removed first, but not one a
// daemon still listens on, nor a file that is not a socket.
func listen(ctx context.Context, path string) (*net.UnixListener, error) {
	addr := &net.UnixAddr{Name: path, Net: "unix"}
	l, err := net.ListenUnix("unix", addr)
	if err == nil || !errors.Is(err, syscall.EADDRINUSE) {
		return l, err
	}
	if info, statErr := os.Lstat(path); statErr != nil || info.Mode()&os.ModeSocket == 0 {
		return nil, err
	}
	var dialer net.Dialer
	conn, dialErr := dialer.DialContext(ctx, "unix", path)
	if dialErr == nil {
		_ = conn.Close()

		return nil, fmt.Errorf("%w: %s", errListening, path)
	}
	if !errors.Is(dialErr, syscall.ECONNREFUSED) {
		return nil, err
	}
	if err := os.Remove(path); err != nil {
		return nil, err
	}

	return net.ListenUnix("unix", addr)
}

// serve answers the requests of each connection l accepts, with a goroutine per connection, until ctx is done or
// Accept fails. Then it closes l and the connections, and returns once their goroutines have.
func serve(ctx context.Context, l net.Listener, s *session) error {
	// The deferred calls run in reverse: cancel, which closes the connections, then wait.
	var conns sync.WaitGroup
	defer conns.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	context.AfterFunc(ctx, func() { _ = l.Close() })

	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}

			return err
		}
		conns.Go(func() { serveConn(ctx, conn, s) })
	}
}

// serveConn answers each request line conn sends, in order, until it closes or ctx is done. A line past maxLine closes
// it, since where the next one starts is unknown.
func serveConn(ctx context.Context, conn net.Conn, s *session) {
	c := s.attach(conn)
	defer c.close()
	defer s.detach(ctx, c)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	r := bufio.NewReaderSize(conn, readBuffer)
	var long []byte
	for {
		line, err := readLine(r, &long, maxLine)
		if err != nil {
			if errors.Is(err, errLineTooLong) {
				c.queueAnswer(appendError(nil, err))
			}

			return
		}
		c.queueAnswer(answer(ctx, s, c, line))
		if len(line) == 0 || line[len(line)-1] != '\n' { // The last line, without its newline.
			return
		}
	}
}

// answer serves the request line holds, and returns the answer's line.
func answer(ctx context.Context, s *session, c *client, line []byte) []byte {
	r, err := parseRequest(line[:len(line)-len(trailingNewline(line))])
	if err != nil {
		return appendError(nil, err)
	}
	switch r.verb {
	case publish:
		err = s.publish(ctx, mqtt.Message{Topic: r.topic, Payload: r.payload, QoS: r.qos, Retain: r.retain})
	case subscribe:
		var granted mqtt.QoS
		if granted, err = s.subscribe(ctx, c, r.filter, r.qos); err == nil {
			return append(strconv.AppendUint([]byte("ok "), uint64(granted), 10), '\n')
		}
	case unsubscribe:
		err = s.unsubscribe(ctx, c, r.filter)
	}
	if err != nil {
		return appendError(nil, err)
	}

	return []byte("ok\n")
}

// readLine returns the next line, with its newline, or the last without one, valid until the next call, or
// errLineTooLong past limit bytes. A line past r's buffer is gathered in long.
func readLine(r *bufio.Reader, long *[]byte, limit int) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		*long = append((*long)[:0], line...)
		for errors.Is(err, bufio.ErrBufferFull) && len(*long) <= limit {
			line, err = r.ReadSlice('\n')
			*long = append(*long, line...)
		}
		line = *long
	}
	switch {
	case len(line) > limit:
		return nil, errLineTooLong
	case errors.Is(err, io.EOF) && len(line) > 0:
		return line, nil
	default:
		return line, err
	}
}

// trailingNewline returns line's newline, if it has one.
func trailingNewline(line []byte) []byte {
	if len(line) > 0 && line[len(line)-1] == '\n' {
		return line[len(line)-1:]
	}

	return nil
}
