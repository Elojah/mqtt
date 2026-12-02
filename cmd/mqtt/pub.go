package main

import (
	"context"
	"fmt"

	"github.com/spf13/pflag"
)

var pubCommand = command{
	name:     "pub",
	operands: "TOPIC [MESSAGE]",
	summary:  "publish a message, all of standard input, or each of its lines",
	about: `Publish MESSAGE to TOPIC, through mqttd: once, or with --lines once per line of standard input.
Without MESSAGE, publish all of standard input as one message, as it is, or with --lines each of its
lines, skipping empty ones, so that --retain never clears a retained message by mistake: an empty
MESSAGE does. It writes nothing to standard output.`,
	define: definePub,
}

// pubOptions are pub's own flags.
type pubOptions struct {
	qos    uint8
	retain bool
	lines  bool

	// head is the request line up to its payload: pub, the QoS, RETAIN and the topic.
	head []byte
}

func definePub(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var o pubOptions
	fs.Uint8VarP(&o.qos, "qos", "q", 0, "publish at QoS `N`: 0, at most once, 1, at least once, or 2, exactly once")
	fs.BoolVarP(&o.retain, "retain", "r", false, "have the broker keep the message, for those subscribing later, in place of the last")
	fs.BoolVarP(&o.lines, "lines", "l", false, "publish once per line of standard input, such as each time alarm ring writes: MESSAGE,\nor else the line")

	return func(ctx context.Context, operands []string) error { return o.run(ctx, s, operands) }
}

// run publishes once, or once per line of standard input, until its end or ctx is done.
func (o *pubOptions) run(ctx context.Context, s *session, operands []string) error {
	if err := o.check(operands); err != nil {
		return err
	}
	d := &daemon{path: s.socket}
	defer d.close()

	if len(operands) == 2 {
		request := o.request(nil, []byte(operands[1]))
		if !o.lines {
			s.ask(ctx, d, request)

			return nil
		}
		for range s.input(ctx) {
			s.ask(ctx, d, request)
		}

		return nil
	}
	if !o.lines {
		payload, err := s.readAll(ctx)
		if err != nil || ctx.Err() != nil {
			return err
		}
		s.ask(ctx, d, o.request(nil, payload))

		return nil
	}

	var request []byte
	for line := range s.input(ctx) {
		if len(line) > 0 {
			request = o.request(request[:0], line)
			s.ask(ctx, d, request)
		}
	}

	return nil
}

// check checks the flags and the operands.
func (o *pubOptions) check(operands []string) error {
	switch {
	case len(operands) == 0:
		return usagef("missing TOPIC")
	case len(operands) > 2:
		return usagef("unexpected operand %q: quote a MESSAGE holding spaces", operands[2])
	}
	if err := parseQoS(o.qos); err != nil {
		return err
	}
	if err := checkName("topic", operands[0], false); err != nil {
		return err
	}
	retain := 0
	if o.retain {
		retain = 1
	}
	o.head = appendEscaped(fmt.Appendf(nil, "pub %d %d ", o.qos, retain), operands[0], true)

	return nil
}

// request appends to b the request line publishing payload.
func (o *pubOptions) request(b, payload []byte) []byte {
	b = append(append(b, o.head...), ' ')

	return append(appendEscaped(b, payload, false), '\n')
}

// ask sends request through d. A failure is reported, but not once ctx is done: a signal stopped the command.
func (s *session) ask(ctx context.Context, d *daemon, request []byte) {
	if len(request) > maxLine {
		s.warnf("message too long, %d bytes escaped: want %d at most", len(request), maxLine)

		return
	}
	if _, err := d.ask(ctx, request, nil); err != nil && ctx.Err() == nil {
		s.warnf("%v", err)
	}
}
