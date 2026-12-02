package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/spf13/pflag"
)

// redial is how often sub tries mqttd again once it went away.
const redial = time.Second

// errDone ends sub without a failure: it wrote its --count of messages, or stdout's reader stopped.
var errDone = errors.New("done")

var subCommand = command{
	name:     "sub",
	operands: "FILTER...",
	summary:  "write the messages on the topics matching filters, one per line",
	about: `Write the payload of each message on a topic matching a FILTER, through mqttd, then a newline: with
--prefix, after its topic and a space. The broker sends the last retained message of each topic first,
which may be old. Once mqttd went away, subscribe again every second, until it is back: messages
meanwhile are lost.`,
	define: defineSub,
}

// subOptions are sub's own flags.
type subOptions struct {
	qos        uint8
	prefix     bool
	count      int
	noRetained bool

	filters []string
	// written counts the messages written, and out is the last one's line.
	written int
	out     []byte
}

func defineSub(fs *pflag.FlagSet, s *session) func(context.Context, []string) error {
	var o subOptions
	fs.Uint8VarP(&o.qos, "qos", "q", 0, "subscribe at QoS `N`, at most: 0, at most once, 1, at least once, or 2, exactly once")
	fs.BoolVarP(&o.prefix, "prefix", "p", false, "write each message's topic, and a space, before it")
	fs.IntVarP(&o.count, "count", "c", 0, "exit after `N` messages, such as 1 to read a retained one; 0 for never")
	fs.BoolVarP(&o.noRetained, "no-retained", "R", false, "skip retained messages, sent for subscribing rather than published since")

	return func(ctx context.Context, operands []string) error { return o.run(ctx, s, operands) }
}

// run subscribes, then writes the messages until ctx is done, or --count of them.
func (o *subOptions) run(ctx context.Context, s *session, operands []string) error {
	if err := o.check(operands); err != nil {
		return err
	}
	d := &daemon{path: s.socket}
	defer d.close()

	// Failing to subscribe at first fails: mqttd is not there, or it refused. Once subscribed, mqttd going away only
	// stops the messages, for a while.
	if err := o.subscribe(ctx, s, d); err != nil {
		if ctx.Err() != nil || errors.Is(err, errDone) {
			return nil
		}

		return err
	}
	for {
		err := o.receive(s, d)
		if ctx.Err() != nil || errors.Is(err, errDone) {
			return nil
		}
		s.warnf("%v; subscribing again every %s", err, redial)
		for {
			if !sleep(ctx, redial) {
				return nil
			}
			d.close()
			err := o.subscribe(ctx, s, d)
			if err == nil {
				break
			}
			if ctx.Err() != nil || errors.Is(err, errDone) {
				return nil
			}
		}
		s.logf("subscribed again")
	}
}

// check checks the flags and the operands.
func (o *subOptions) check(operands []string) error {
	if len(operands) == 0 {
		return usagef("missing FILTER: such as sensors/+/temperature, or # for all topics")
	}
	if err := parseQoS(o.qos); err != nil {
		return err
	}
	if o.count < 0 {
		return usagef("invalid count %d: want 1 or more, or 0 for never", o.count)
	}
	for _, filter := range operands {
		if err := checkName("filter", filter, true); err != nil {
			return err
		}
	}
	o.filters = operands

	return nil
}

// subscribe subscribes to each filter, writing the messages coming meanwhile.
func (o *subOptions) subscribe(ctx context.Context, s *session, d *daemon) error {
	var request []byte
	for _, filter := range o.filters {
		request = append(appendEscaped(fmt.Appendf(request[:0], "sub %d ", o.qos), filter, true), '\n')
		if _, err := d.ask(ctx, request, func(line []byte) error { return o.handle(s, line) }); err != nil {
			return err
		}
	}

	return nil
}

// receive writes each message, until mqttd goes away, or errDone.
func (o *subOptions) receive(s *session, d *daemon) error {
	for {
		line, err := d.receive()
		if err != nil {
			return err
		}
		if err := o.handle(s, line); err != nil {
			return err
		}
	}
}

// handle writes line's message, or reports how many were dropped. It returns errDone once done.
func (o *subOptions) handle(s *session, line []byte) error {
	if n, ok := bytes.CutPrefix(line, []byte("drop ")); ok {
		s.warnf("mqttd dropped %s messages: they came faster than read", n)

		return nil
	}
	m, err := parseMessage(line)
	if err != nil {
		s.warnf("%v", err)

		return nil
	}
	if m.retain && o.noRetained {
		return nil
	}
	o.out = o.out[:0]
	if o.prefix {
		o.out = append(append(o.out, m.topic...), ' ')
	}
	o.out = append(append(o.out, m.payload...), '\n')
	if !s.write(o.out) {
		return errDone
	}
	if o.written++; o.written == o.count {
		return errDone
	}

	return nil
}

// sleep waits for d, and returns false if ctx is done first.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
