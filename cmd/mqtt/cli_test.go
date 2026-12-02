package main

import (
	"strings"
	"testing"
)

func TestRun_Help(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--help"}, "Usage: mqtt COMMAND "},
		{[]string{"help"}, "Usage: mqtt COMMAND "},
		{[]string{"help", "pub"}, "Usage: mqtt pub [OPTION]... TOPIC [MESSAGE]\n"},
		{[]string{"sub", "-h", "-q", "9"}, "Usage: mqtt sub [OPTION]... FILTER...\n"},
	} {
		code, stdout, stderr := runWith(t, nil, tc.args...)
		if code != exitOK || !strings.HasPrefix(stdout, tc.want) || stderr != "" {
			t.Errorf("%q: got %d, stdout %q, stderr %q, want %d and %q", tc.args, code, stdout, stderr, exitOK, tc.want)
		}
	}
}

func TestRun_Version(t *testing.T) {
	t.Parallel()
	code, stdout, _ := runWith(t, nil, "--version")
	if code != exitOK || !strings.HasPrefix(stdout, "mqtt ") {
		t.Errorf("got %d, %q, want %d and the version", code, stdout, exitOK)
	}
}

func TestRun_Usage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "mqtt: missing command\nTry 'mqtt --help' for more information.\n"},
		{[]string{"publish"}, "mqtt: unknown command \"publish\"\nTry 'mqtt --help' for more information.\n"},
		{[]string{"pub"}, "mqtt pub: missing TOPIC\n"},
		{[]string{"pub", "a", "b", "c"}, `mqtt pub: unexpected operand "c": quote a MESSAGE holding spaces` + "\n"},
		{[]string{"pub", "-q", "3", "a"}, "mqtt pub: invalid QoS 3: want 0, at most once, 1, at least once, or 2, exactly once\n"},
		{[]string{"pub", "-q", "300", "a"}, `mqtt pub: invalid argument "300" for "-q, --qos" flag: strconv.ParseUint: parsing "300": value out of range` + "\n"},
		{[]string{"pub", "", "x"}, "mqtt pub: empty topic\n"},
		{[]string{"pub", "a/+", "x"}, `mqtt pub: invalid topic "a/+": + and # are a filter's wildcards` + "\n"},
		{[]string{"pub", "a\x00", "x"}, `mqtt pub: invalid topic "a\x00": holds a NUL` + "\n"},
		{[]string{"pub", "\xff", "x"}, `mqtt pub: invalid topic "\xff": not UTF-8` + "\n"},
		{[]string{"pub", strings.Repeat("a", 65536), "x"}, "mqtt pub: topic too long, 65536 bytes: want 65535 at most\n"},
		{[]string{"pub", "-s", "", "a"}, "mqtt pub: empty socket path\n"},
		{[]string{"sub"}, "mqtt sub: missing FILTER: such as sensors/+/temperature, or # for all topics\n"},
		{[]string{"sub", "a/b+"}, `mqtt sub: invalid filter "a/b+": a wildcard shares its level` + "\n"},
		{[]string{"sub", "a", "#/b"}, `mqtt sub: invalid filter "#/b": # before the last level` + "\n"},
		{[]string{"sub", "-c", "-1", "a"}, "mqtt sub: invalid count -1: want 1 or more, or 0 for never\n"},
		{[]string{"sub", "--bogus", "a"}, "mqtt sub: unknown flag: --bogus\n"},
	} {
		code, stdout, stderr := runWith(t, nil, tc.args...)
		want := tc.want
		if !strings.HasSuffix(want, "information.\n") {
			want += "Try '" + strings.Join(tc.args[:1], "") + " --help' for more information.\n"
			want = strings.Replace(want, "Try '", "Try 'mqtt ", 1)
		}
		if code != exitUsage || stdout != "" || stderr != want {
			t.Errorf("%.40q: got %d, stdout %q, stderr %.200q, want %d and %.200q", tc.args, code, stdout, stderr, exitUsage, want)
		}
	}
}
