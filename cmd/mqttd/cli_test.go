package main

import (
	"strings"
	"testing"
)

func TestRun_Help(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"--help"}, {"-h"}, {"--help", "-t", "-1s"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runWith(t.Context(), args...)
			if code != exitOK || !strings.HasPrefix(stdout, "Usage: mqttd ") || stderr != "" {
				t.Errorf("got %d, stdout %q, stderr %q, want %d and the help on stdout", code, stdout, stderr, exitOK)
			}
		})
	}
}

func TestRun_Version(t *testing.T) {
	t.Parallel()
	code, stdout, _ := runWith(t.Context(), "--version")
	if code != exitOK || !strings.HasPrefix(stdout, "mqttd ") {
		t.Errorf("got %d, %q, want %d and the version", code, stdout, exitOK)
	}
}

func TestRun_Usage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "mqttd: missing BROKER: HOST[:PORT], such as localhost or broker.local:1883\n"},
		{[]string{"--bogus"}, "mqttd: unknown flag: --bogus\n"},
		{[]string{"a", "b"}, `mqttd: unexpected operand "b"` + "\n"},
		{[]string{""}, "mqttd: empty BROKER\n"},
		{[]string{"-s", "", "host"}, "mqttd: empty socket path\n"},
		{[]string{"-s", "/" + strings.Repeat("s", 107), "host"}, "mqttd: socket path too long, 108 bytes: want 107 at most\n"},
		{[]string{"-t", "-1s", "host"}, "mqttd: invalid timeout -1s: want 0, never, or more\n"},
		{[]string{"-k", "-1s", "host"}, "mqttd: invalid keepalive -1s: want 0, never, to 18h12m15s\n"},
		{[]string{"-k", "24h", "host"}, "mqttd: invalid keepalive 24h0m0s: want 0, never, to 18h12m15s\n"},
		{[]string{"-q", "0", "host"}, "mqttd: invalid queue 0: want 1 or more\n"},
		{[]string{"--cert", "c.pem", "host"}, "mqttd: --cert and --key go together\n"},
		{[]string{"--password-file", "p", "host"}, "mqttd: --password-file needs --username\n"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			t.Parallel()
			code, stdout, stderr := runWith(t.Context(), tc.args...)
			if code != exitUsage || stdout != "" || stderr != tc.want+"Try 'mqttd --help' for more information.\n" {
				t.Errorf("got %d, stdout %q, stderr %q, want %d and %q", code, stdout, stderr, exitUsage, tc.want)
			}
		})
	}
}

func TestRun_Files(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-u", "meter", "--password-file", "/nonexistent/password", "host"}, "mqttd: open /nonexistent/password: "},
		{[]string{"--ca", "/nonexistent/ca.pem", "host"}, "mqttd: open /nonexistent/ca.pem: "},
		{[]string{"--cert", "/nonexistent/c.pem", "--key", "/nonexistent/k.pem", "host"}, "mqttd: open /nonexistent/c.pem: "},
	} {
		code, stdout, stderr := runWith(t.Context(), append([]string{"-s", socketPath(t)}, tc.args...)...)
		if code != exitFailure || stdout != "" || !strings.HasPrefix(stderr, tc.want) {
			t.Errorf("%q: got %d, stdout %q, stderr %q, want %d and %q", tc.args, code, stdout, stderr, exitFailure, tc.want)
		}
	}
}
