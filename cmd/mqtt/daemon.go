package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
)

// readBuffer is the connection's buffer, which a longer line grows past: mqttd's lines have no bound of their own.
const readBuffer = 64 << 10

var (
	// errHungUp is returned once mqttd closed the connection.
	errHungUp = errors.New("mqttd closed the connection")
	// errAnswer is wrapped by the error for a line that is neither an answer nor a message where one is due.
	errAnswer = errors.New("unexpected line from mqttd")
)

// daemon is the connection to mqttd: dialed on the first request, kept for the next ones, and dialed again after one
// failed, so that mqttd restarting costs a request, not the pipeline.
type daemon struct {
	path string

	conn net.Conn
	r    *bufio.Reader
	// long gathers a line past r's buffer.
	long []byte
	// stop unregisters what closes conn once ctx is done.
	stop func() bool
}

// failure is an err answer: what failed, as mqttd wrote it, such as the broker's refusal.
type failure struct {
	msg string
}

func (f *failure) Error() string {
	return f.msg
}

// ask sends request, a line, and returns what follows ok in its answer, valid until the next call, or its err answer
// as a *failure. The msg and drop lines coming before the answer go to message, valid until it returns: an error it
// returns is ask's.
func (d *daemon) ask(ctx context.Context, request []byte, message func(line []byte) error) ([]byte, error) {
	if d.conn == nil {
		if err := d.dial(ctx); err != nil {
			return nil, err
		}
	}
	if _, err := d.conn.Write(request); err != nil {
		d.close()

		return nil, err
	}
	for {
		line, err := d.line()
		if err != nil {
			return nil, err
		}
		switch {
		case string(line) == "ok":
			return nil, nil
		case bytes.HasPrefix(line, []byte("ok ")):
			return line[len("ok "):], nil
		case bytes.HasPrefix(line, []byte("err ")):
			return nil, &failure{msg: string(line[len("err "):])}
		case message != nil && isMessage(line):
			if err := message(line); err != nil {
				return nil, err
			}
		default:
			return nil, d.outOfStep(line)
		}
	}
}

// receive returns the next msg or drop line, valid until the next call.
func (d *daemon) receive() ([]byte, error) {
	line, err := d.line()
	if err != nil {
		return nil, err
	}
	if !isMessage(line) {
		return nil, d.outOfStep(line)
	}

	return line, nil
}

// close closes the connection, if any, which the next request dials again.
func (d *daemon) close() {
	if d.conn == nil {
		return
	}
	d.stop()
	_ = d.conn.Close()
	d.conn = nil
}

// dial connects to mqttd. The connection is closed once ctx is done, which ends a request waiting for its answer.
func (d *daemon) dial(ctx context.Context) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", d.path)
	if err != nil {
		return err
	}
	d.conn = conn
	if d.r == nil {
		d.r = bufio.NewReaderSize(conn, readBuffer)
	} else {
		d.r.Reset(conn)
	}
	d.stop = context.AfterFunc(ctx, func() { _ = conn.Close() })

	return nil
}

// line returns the next line, without its newline, valid until the next call. On an error, the connection is closed.
func (d *daemon) line() ([]byte, error) {
	if d.conn == nil {
		return nil, errHungUp
	}
	line, err := d.r.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		d.long = append(d.long[:0], line...)
		for errors.Is(err, bufio.ErrBufferFull) {
			line, err = d.r.ReadSlice('\n')
			d.long = append(d.long, line...)
		}
		line = d.long
	}
	if err != nil {
		d.close()
		if errors.Is(err, io.EOF) {
			err = errHungUp
		}

		return nil, err
	}

	return line[:len(line)-1], nil
}

// outOfStep closes the connection, out of step with mqttd after line, and returns the error: the next request starts
// afresh.
func (d *daemon) outOfStep(line []byte) error {
	d.close()

	return fmt.Errorf("%w: %.80q", errAnswer, line)
}

// isMessage reports whether line is a msg or a drop line, which come between answers.
func isMessage(line []byte) bool {
	return bytes.HasPrefix(line, []byte("msg ")) || bytes.HasPrefix(line, []byte("drop "))
}
