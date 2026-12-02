package main

import (
	"slices"
	"strings"
	"testing"
)

func TestPub(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args     []string
		stdin    string
		requests []string
	}{
		{[]string{"meter/power", "1234.5"}, "ignored\n", []string{"pub 0 0 meter/power 1234.5"}},
		{[]string{"-q", "1", "-r", "a b", "hello world"}, "", []string{`pub 1 1 a\sb hello world`}},
		{[]string{"--qos=2", "a", ""}, "", []string{"pub 2 0 a "}},
		{[]string{"-r", "config/x"}, "{\n  \"path\": \"C:\\\\x\"\r\n}\n", []string{`pub 0 1 config/x {\n  "path": "C:\\\\x"\r\n}\n`}},
		{[]string{"a"}, "", []string{"pub 0 0 a "}},
		{[]string{"-l", "meter/power"}, "1\n\n2\r\n 3 \n", []string{"pub 0 0 meter/power 1", "pub 0 0 meter/power 2", "pub 0 0 meter/power  3 "}},
		{[]string{"-lq1", "tick", "x"}, "t1\nt2", []string{"pub 1 0 tick x", "pub 1 0 tick x"}},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			t.Parallel()
			f := newFake(t, answerOK)
			code, stdout, stderr := runWith(t, strings.NewReader(tc.stdin), append([]string{"pub", "-s", f.path}, tc.args...)...)
			if code != exitOK || stdout != "" || stderr != "" {
				t.Errorf("got %d, stdout %q, stderr %q, want %d and nothing written", code, stdout, stderr, exitOK)
			}
			if got := f.got(); !slices.Equal(got, tc.requests) {
				t.Errorf("mqttd got %q, want %q", got, tc.requests)
			}
		})
	}
}

// TestPub_Failed checks that a failed publish is reported, and the next lines still published.
func TestPub_Failed(t *testing.T) {
	t.Parallel()
	f := newFake(t, func(request string) string {
		if strings.HasSuffix(request, " fail") {
			return "err mqtt: connection lost: EOF"
		}

		return "ok"
	})
	code, stdout, stderr := runWith(t, strings.NewReader("1\nfail\n2\n"), "pub", "-l", "-s", f.path, "a")
	if want := "mqtt pub: mqtt: connection lost: EOF\n"; code != exitFailure || stdout != "" || stderr != want {
		t.Errorf("got %d, stdout %q, stderr %q, want %d and %q", code, stdout, stderr, exitFailure, want)
	}
	if got := f.got(); len(got) != 3 {
		t.Errorf("mqttd got %q, want each line", got)
	}
}

// TestPub_HungUp checks that mqttd closing the connection costs a line, not the next ones.
func TestPub_HungUp(t *testing.T) {
	t.Parallel()
	f := newFake(t, func(request string) string {
		if strings.HasSuffix(request, " 1") {
			return ""
		}

		return "ok"
	})
	code, _, stderr := runWith(t, strings.NewReader("1\n2\n3\n"), "pub", "-l", "-s", f.path, "a")
	if want := "mqtt pub: mqttd closed the connection\n"; code != exitFailure || stderr != want {
		t.Errorf("got %d, stderr %q, want %d and %q", code, stderr, exitFailure, want)
	}
	if got, want := f.got(), []string{"pub 0 0 a 1", "pub 0 0 a 2", "pub 0 0 a 3"}; !slices.Equal(got, want) {
		t.Errorf("mqttd got %q, want %q", got, want)
	}
}

func TestPub_NoDaemon(t *testing.T) {
	t.Parallel()
	path := socketPath(t)
	code, _, stderr := runWith(t, nil, "pub", "-s", path, "a", "x")
	if want := "mqtt pub: dial unix " + path + ": connect: no such file or directory\n"; code != exitFailure || stderr != want {
		t.Errorf("got %d, stderr %q, want %d and %q", code, stderr, exitFailure, want)
	}
}
