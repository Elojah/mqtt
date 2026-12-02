package main

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSub(t *testing.T) {
	t.Parallel()
	// A retained message comes with the answer, here before it, and the line breaks in a payload are written as they
	// are.
	answer := func(request string) string {
		return "msg 0 1 a/r retained\nok 0\nmsg 1 0 a\\sb/c x\\ny\nmsg 0 0 a/d last"
	}
	for _, tc := range []struct {
		args   []string
		stdout string
	}{
		{[]string{"-c", "2", "a/#"}, "retained\nx\ny\n"},
		{[]string{"-pc3", "a/#"}, "a/r retained\na b/c x\ny\na/d last\n"},
		{[]string{"-R", "--count", "1", "a/#"}, "x\ny\n"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			t.Parallel()
			f := newFake(t, answer)
			code, stdout, stderr := runWith(t, nil, append([]string{"sub", "-s", f.path}, tc.args...)...)
			if code != exitOK || stdout != tc.stdout || stderr != "" {
				t.Errorf("got %d, stdout %q, stderr %q, want %d and %q", code, stdout, stderr, exitOK, tc.stdout)
			}
		})
	}
}

func TestSub_Filters(t *testing.T) {
	t.Parallel()
	f := newFake(t, func(request string) string {
		if request == `sub 2 c\sd/#` {
			return "ok 1\nmsg 1 0 c\\sd/e x"
		}

		return "ok 2"
	})
	code, stdout, stderr := runWith(t, nil, "sub", "-q", "2", "-c", "1", "-s", f.path, "a/+", "b", "c d/#")
	if code != exitOK || stdout != "x\n" || stderr != "" {
		t.Errorf("got %d, stdout %q, stderr %q, want %d and x", code, stdout, stderr, exitOK)
	}
	if got, want := f.got(), []string{"sub 2 a/+", "sub 2 b", `sub 2 c\sd/#`}; !slices.Equal(got, want) {
		t.Errorf("mqttd got %q, want %q", got, want)
	}
}

// TestSub_Failed checks that failing to subscribe at first fails the command.
func TestSub_Failed(t *testing.T) {
	t.Parallel()
	f := newFake(t, func(request string) string {
		if strings.HasSuffix(request, " secret/#") {
			return `err mqtt: subscription refused, for "secret/#"`
		}

		return "ok 0"
	})
	code, stdout, stderr := runWith(t, nil, "sub", "-s", f.path, "a", "secret/#")
	if want := `mqtt sub: mqtt: subscription refused, for "secret/#"` + "\n"; code != exitFailure || stdout != "" || stderr != want {
		t.Errorf("got %d, stdout %q, stderr %q, want %d and %q", code, stdout, stderr, exitFailure, want)
	}

	path := socketPath(t)
	code, _, stderr = runWith(t, nil, "sub", "-s", path, "a")
	if want := "mqtt sub: dial unix " + path + ": connect: no such file or directory\n"; code != exitFailure || stderr != want {
		t.Errorf("got %d, stderr %q, want %d and %q", code, stderr, exitFailure, want)
	}
}

// TestSub_Lost checks that messages dropped, or a line mqttd should not have written, are reported, and the next
// messages written.
func TestSub_Lost(t *testing.T) {
	t.Parallel()
	f := newFake(t, func(string) string {
		return "ok 0\ndrop 3\nmsg 0 0 a \\q\nmsg 0 0 a x"
	})
	code, stdout, stderr := runWith(t, nil, "sub", "-c", "1", "-s", f.path, "a")
	want := "mqtt sub: mqttd dropped 3 messages: they came faster than read\n" +
		`mqtt sub: invalid message from mqttd: invalid escape "\\q": want \\, \n, \r, or \s in a name` + "\n"
	if code != exitFailure || stdout != "x\n" || stderr != want {
		t.Errorf("got %d, stdout %q, stderr %q, want %d, x and %q", code, stdout, stderr, exitFailure, want)
	}
}

// TestSub_Again checks that once mqttd went away, sub subscribes again once it is back.
func TestSub_Again(t *testing.T) {
	t.Parallel()
	var subs atomic.Int32
	f := newFake(t, func(string) string {
		switch subs.Add(1) {
		case 1:
			return "ok 0\nmsg 0 0 a one" + hangUp
		case 2:
			return "err not connected to the broker"
		default:
			return "ok 0\nmsg 0 0 a two"
		}
	})
	code, stdout, stderr := runWith(t, nil, "sub", "-c", "2", "-s", f.path, "a")
	want := "mqtt sub: mqttd closed the connection; subscribing again every 1s\nmqtt sub: subscribed again\n"
	if code != exitFailure || stdout != "one\ntwo\n" || stderr != want {
		t.Errorf("got %d, stdout %q, stderr %q, want %d, one and two, and %q", code, stdout, stderr, exitFailure, want)
	}
}

// TestSub_Stopped checks that a reader of stdout stopping, or a signal, ends sub, quietly.
func TestSub_Stopped(t *testing.T) {
	t.Parallel()
	f := newFake(t, func(string) string { return "ok 0\nmsg 0 0 a x\nmsg 0 0 a y" })
	var stdout failing
	var stderr syncBuffer
	code := run(t.Context(), []string{"sub", "-s", f.path, "a"}, env{stdout: &stdout, stderr: &stderr})
	if code != exitOK || stdout.writes != 1 || stderr.String() != "" {
		t.Errorf("got %d, %d writes, stderr %q, want %d and one write", code, stdout.writes, stderr.String(), exitOK)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	code, out, errs := runContext(ctx, "sub", "-s", f.path, "a")
	if code != exitOK || out != "x\ny\n" || errs != "" {
		t.Errorf("got %d, stdout %q, stderr %q, want %d and x, y", code, out, errs, exitOK)
	}
}
