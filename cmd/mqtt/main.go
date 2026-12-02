// Command mqtt publishes and subscribes through mqttd, which holds an MQTT broker's connection open. pub publishes a
// message: one given, all of standard input, or one per line of it. sub writes the messages of the topics matching
// filters, one per line, until stopped. Either fits in a pipeline:
//
//	alarm ring --every 2s | modbus read -l input 30775 | mqtt pub -l meter/power
//	mqtt sub meter/power | multicast quantile -q 0.5 --interval 1m | mqtt pub -lr meter/power/median
//
// It exits with 0, 1 once a request failed or messages were lost, or 2 for a mistake on the command line. SIGINT,
// SIGTERM or SIGHUP stops it, then the process dies of that signal.
package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"
)

// signalError is ctx's cause once a signal stops the command.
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

	code := run(ctx, os.Args[1:], env{stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr})

	if signalled, ok := errors.AsType[*signalError](context.Cause(ctx)); ok {
		// Dying of the signal, as relay left it to its default, tells a calling shell the user interrupted it, so that
		// a loop stops. The exit status is the fallback.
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
