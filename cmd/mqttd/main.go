// Command mqttd holds an MQTT broker's connection open, and serves it to local clients on a unix socket: the mqtt
// command, or anything that writes lines, such as socat. Its pipelines share one connection, one client identifier,
// and its subscriptions, which it makes again after connecting again.
//
// BROKER is HOST[:PORT], on port 1883 by default, or 8883 with TLS.
//
// A client writes one request per line, and reads one answer per line, in order. Fields are separated by one space:
//
//	pub QOS RETAIN TOPIC PAYLOAD   publish PAYLOAD, the rest of the line, possibly empty, to TOPIC: RETAIN is 0 or 1
//	sub QOS FILTER                 subscribe to FILTER: the answer is the QoS the broker granted
//	unsub FILTER                   unsubscribe from FILTER, as subscribed
//
// The answer is ok, then the QoS granted for sub, or err, then what failed:
//
//	ok 1
//	err mqtt: subscription refused, for "secret/#"
//
// Between answers, never within a line, come the messages matching the connection's filters, once each however many
// match, and how many were lost while it read too slowly, past --queue:
//
//	msg QOS RETAIN TOPIC PAYLOAD
//	drop N
//
// RETAIN 1 marks a retained message: one the broker sends because of a subscription, possibly older than others. One
// goes to a connection only for a topic it has had no message on yet, so that another connection subscribing does not
// send it again to those already subscribed, and after a connection to the broker lost, to every one again.
//
// In TOPIC, FILTER and PAYLOAD, \\ stands for a backslash, \n for a line feed, \r for a carriage return, and in TOPIC
// and FILTER \s for a space. A carriage return ending a line is dropped.
//
// A request waits for the broker's connection, then its ack, at most --timeout from when it came. Messages lost while
// the connection was are not sent again. It exits with 1 once the broker refuses the connection, other than as
// unavailable, or 2 for a mistake on the command line. SIGINT, SIGTERM or SIGHUP stops it, then the process dies of
// that signal.
package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
)

// signalError is ctx's cause once a signal stops the daemon.
type signalError struct {
	sig syscall.Signal
}

func (e *signalError) Error() string {
	return e.sig.String()
}

func main() {
	ctx, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	go relay(signals, cancel)

	code := run(ctx, os.Args[1:], env{stdout: os.Stdout, stderr: os.Stderr})

	if signalled, ok := errors.AsType[*signalError](context.Cause(ctx)); ok {
		// Dying of the signal, as relay left it to its default, tells a calling shell or a supervisor it was stopped.
		// The exit status is the fallback.
		_ = syscall.Kill(syscall.Getpid(), signalled.sig)
		code = 128 + int(signalled.sig)
	}
	os.Exit(code)
}

// relay cancels with the first signal, after which the next one kills, in case stopping hangs.
func relay(signals <-chan os.Signal, cancel context.CancelCauseFunc) {
	for sig := range signals {
		if s, ok := sig.(syscall.Signal); ok {
			signal.Reset(syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
			cancel(&signalError{sig: s})

			return
		}
	}
}
