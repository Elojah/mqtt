package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/spf13/pflag"
)

// Exit statuses, as grep and diff use them. main makes a signal's 128 plus its number.
const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

// env is where a command reads and writes.
type env struct {
	stdin  io.Reader
	stdout io.Writer
	stderr io.Writer
}

// command is a subcommand.
type command struct {
	name string
	// operands follow [OPTION]... in the synopsis.
	operands string
	// summary is the command's line in mqtt --help, about what follows its synopsis in its own.
	summary string
	about   string
	// define defines the command's own flags on fs, and returns its body, called with the operands once they are
	// parsed. It returns a *usageError for a flag's value or an operand it rejects.
	define func(fs *pflag.FlagSet, s *session) func(ctx context.Context, operands []string) error
}

// usageError is a mistake on the command line, for which a command exits with exitUsage.
type usageError struct {
	msg string
}

// session is one run of a command: its env, the flags every command takes, and how it went.
type session struct {
	env

	// name starts every diagnostic, such as "mqtt pub".
	name   string
	socket string

	failed atomic.Bool
	// mu keeps each diagnostic on its own line.
	mu sync.Mutex
}

// commands are the subcommands, in the order mqtt --help lists them.
var commands = []command{pubCommand, subCommand}

func (e *usageError) Error() string {
	return e.msg
}

// run runs the command args names with the rest of args, and returns the exit status.
func run(ctx context.Context, args []string, e env) int {
	if len(args) == 0 {
		_, _ = fmt.Fprint(e.stderr, "mqtt: missing command\nTry 'mqtt --help' for more information.\n")

		return exitUsage
	}
	switch args[0] {
	case "-h", "--help":
		writeUsage(e.stdout)

		return exitOK
	case "help":
		if len(args) == 1 {
			writeUsage(e.stdout)

			return exitOK
		}
		args = []string{args[1], "--help"}
	case "--version":
		_, _ = fmt.Fprintln(e.stdout, "mqtt", version())

		return exitOK
	}
	i := slices.IndexFunc(commands, func(c command) bool { return c.name == args[0] })
	if i < 0 {
		_, _ = fmt.Fprintf(e.stderr, "mqtt: unknown command %q\nTry 'mqtt --help' for more information.\n", args[0])

		return exitUsage
	}

	return commands[i].run(ctx, args[1:], e)
}

// writeUsage writes mqtt --help to w.
func writeUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: mqtt COMMAND [OPTION]... TOPIC|FILTER...
Publish or subscribe through mqttd, which holds an MQTT broker's connection.

Commands:
`)
	for _, c := range commands {
		_, _ = fmt.Fprintf(w, "  %-5s%s\n", c.name, c.summary)
	}
	_, _ = fmt.Fprint(w, `
TOPIC names where a message goes, such as sensors/kitchen/temperature. A FILTER matches topics: +
stands for one level, and # for all those after it, as in sensors/+/temperature or sensors/#. mqttd
holds the broker's connection, and mqtt connects to it on its socket. Exit status is 0 on success, 1
once a request failed or messages were lost, 2 for a mistake on the command line.

Run 'mqtt COMMAND --help' for a command's options.
`)
}

// version returns the module's version, "(devel)" when built from a working tree.
func version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "(unknown)"
	}

	return info.Main.Version
}

// usagef returns a *usageError.
func usagef(format string, args ...any) error {
	return &usageError{msg: fmt.Sprintf(format, args...)}
}

// run parses args as c's flags and operands, calls c's body, and returns the exit status.
func (c *command) run(ctx context.Context, args []string, e env) int {
	s := &session{env: e, name: "mqtt " + c.name}
	fs := pflag.NewFlagSet(s.name, pflag.ContinueOnError)
	fs.SortFlags = false
	fs.Usage = func() {} // run writes the help itself, to stdout, or the error to stderr.
	fs.StringVarP(&s.socket, "socket", "s", defaultSocket(), "connect to mqttd on the unix socket `PATH`, which $MQTT_SOCKET sets the default of")
	body := c.define(fs, s)
	help := fs.BoolP("help", "h", false, "write this help and exit")
	err := fs.Parse(args)
	switch {
	case err != nil:
		return s.usage(err)
	case *help:
		_, _ = fmt.Fprintf(e.stdout, "Usage: mqtt %s [OPTION]... %s\n%s\n\nOptions:\n%s", c.name, c.operands, c.about, fs.FlagUsages())

		return exitOK
	}

	err = checkSocket(s.socket)
	if err == nil {
		err = body(ctx, fs.Args())
	}
	if _, ok := errors.AsType[*usageError](err); ok {
		return s.usage(err)
	}
	switch {
	case err != nil:
		s.warnf("%v", err)

		return exitFailure
	case s.failed.Load():
		return exitFailure
	default:
		return exitOK
	}
}

// parseQoS checks a --qos flag's value.
func parseQoS(qos uint8) error {
	if qos > 2 {
		return usagef("invalid QoS %d: want 0, at most once, 1, at least once, or 2, exactly once", qos)
	}

	return nil
}

// write writes out to stdout in one Write, so that a reader gets each line as it comes. It returns false once stdout
// failed: a reader that stopped, as head does, is no failure.
func (s *session) write(out []byte) bool {
	if _, err := s.stdout.Write(out); err != nil {
		if !errors.Is(err, syscall.EPIPE) {
			s.warnf("standard output: %v", err)
		}

		return false
	}

	return true
}

// input returns each line of standard input, without its newline, nor a carriage return before it, until its end or
// ctx is done. A goroutine reads them, so that a read blocked on a pipe never holds up a signal.
func (s *session) input(ctx context.Context) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		lines := make(chan []byte)
		go s.read(ctx, lines)

		for {
			select {
			case line, ok := <-lines:
				if !ok || !yield(line) {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}
}

// read sends each line of standard input on lines, then closes it.
func (s *session) read(ctx context.Context, lines chan<- []byte) {
	defer close(lines)
	scanner := bufio.NewScanner(s.stdin)
	scanner.Buffer(nil, maxLine)
	for scanner.Scan() {
		select {
		case lines <- bytes.Clone(scanner.Bytes()):
		case <-ctx.Done():
			return
		}
	}
	if err := scanner.Err(); err != nil && ctx.Err() == nil {
		s.warnf("standard input: %v", err)
	}
}

// readAll returns all of standard input, or nil once ctx is done. A goroutine reads it, as for input.
func (s *session) readAll(ctx context.Context) ([]byte, error) {
	type result struct {
		b   []byte
		err error
	}
	read := make(chan result, 1)
	go func() {
		b, err := io.ReadAll(io.LimitReader(s.stdin, maxLine+1))
		read <- result{b, err}
	}()
	select {
	case r := <-read:
		if r.err != nil {
			return nil, fmt.Errorf("standard input: %w", r.err)
		}

		return r.b, nil
	case <-ctx.Done():
		return nil, nil
	}
}

// logf writes a diagnostic to stderr.
func (s *session) logf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = fmt.Fprintf(s.stderr, s.name+": "+format+"\n", args...)
}

// warnf writes a diagnostic to stderr, and makes the command exit with exitFailure.
func (s *session) warnf(format string, args ...any) {
	s.failed.Store(true)
	s.logf(format, args...)
}

// usage writes err to stderr with a pointer to --help, and returns exitUsage.
func (s *session) usage(err error) int {
	s.logf("%v\nTry '%s --help' for more information.", err, s.name)

	return exitUsage
}
