package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/elojah/mqtt"
	"github.com/spf13/pflag"
)

// Exit statuses, as grep and diff use them. main makes a signal's 128 plus its number.
const (
	exitOK      = 0
	exitFailure = 1
	exitUsage   = 2
)

// errNoCertificate is returned for a --ca file holding no PEM certificate.
var errNoCertificate = errors.New("no PEM certificate")

// env is where the daemon writes.
type env struct {
	stdout io.Writer
	stderr io.Writer
}

// usageError is a mistake on the command line, for which the daemon exits with exitUsage.
type usageError struct {
	msg string
}

// options are the daemon's flags.
type options struct {
	socket       string
	clientID     string
	username     string
	passwordFile string
	keepAlive    time.Duration
	timeout      time.Duration
	tls          bool
	ca           string
	cert         string
	key          string
	queue        int
}

// logger writes the daemon's diagnostics to stderr, each on its own line.
type logger struct {
	mu     sync.Mutex
	stderr io.Writer
}

func (e *usageError) Error() string {
	return e.msg
}

// run parses args, serves the broker they name until ctx is done, and returns the exit status.
func run(ctx context.Context, args []string, e env) int {
	fs := pflag.NewFlagSet("mqttd", pflag.ContinueOnError)
	fs.SortFlags = false
	fs.Usage = func() {} // run writes the help itself, to stdout, or the error to stderr.
	var o options
	o.define(fs)
	help := fs.BoolP("help", "h", false, "write this help and exit")
	version := fs.Bool("version", false, "write the version and exit")
	err := fs.Parse(args)
	switch {
	case err != nil:
		return usage(e, err)
	case *help:
		writeUsage(e.stdout, fs)

		return exitOK
	case *version:
		_, _ = fmt.Fprintln(e.stdout, "mqttd", buildVersion())

		return exitOK
	}

	err = o.run(ctx, fs, fs.Args(), &logger{stderr: e.stderr})
	if _, ok := errors.AsType[*usageError](err); ok {
		return usage(e, err)
	}
	if err != nil {
		_, _ = fmt.Fprintf(e.stderr, "mqttd: %v\n", err)

		return exitFailure
	}

	return exitOK
}

// writeUsage writes mqttd --help to w.
func writeUsage(w io.Writer, fs *pflag.FlagSet) {
	_, _ = fmt.Fprintf(w, `Usage: mqttd [OPTION]... BROKER
Hold an MQTT broker's connection open, and serve it to local clients, such as mqtt, on a unix socket.

BROKER is HOST[:PORT], on port 1883 by default, or 8883 with TLS. A client writes one request per line:
pub QOS RETAIN TOPIC PAYLOAD, sub QOS FILTER or unsub FILTER, such as sub 1 sensors/+/temperature. It
reads one answer per line, ok or err then what failed, and between them the messages matching its
filters: msg QOS RETAIN TOPIC PAYLOAD. The password is the first line of --password-file, or else
$MQTT_PASSWORD. Exit status is 1 once the broker refused the connection, 2 for a mistake on the
command line.

Options:
%s`, fs.FlagUsages())
}

// buildVersion returns the module's version, "(devel)" when built from a working tree.
func buildVersion() string {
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

// usage writes err to stderr with a pointer to --help, and returns exitUsage.
func usage(e env, err error) int {
	_, _ = fmt.Fprintf(e.stderr, "mqttd: %v\nTry 'mqttd --help' for more information.\n", err)

	return exitUsage
}

// define defines the flags on fs.
func (o *options) define(fs *pflag.FlagSet) {
	fs.StringVarP(&o.socket, "socket", "s", defaultSocket(), "listen on the unix socket `PATH`, which $MQTT_SOCKET sets the default of")
	fs.StringVarP(&o.clientID, "id", "i", "", "the client identifier `ID`, mqttd-HOST-PID by default: another connection with it takes\nover this one")
	fs.StringVarP(&o.username, "username", "u", "", "the user `NAME`, and the password, if any")
	fs.StringVar(&o.passwordFile, "password-file", "", "read the password from `FILE`'s first line, rather than from $MQTT_PASSWORD")
	fs.DurationVarP(&o.keepAlive, "keepalive", "k", time.Minute, "ping the broker when nothing went for `D`, and reconnect when nothing came for D and\nthe timeout; 0 for never")
	fs.DurationVarP(&o.timeout, "timeout", "t", 10*time.Second, "fail a request not acknowledged within `D`, its wait for the connection included;\n0 for never")
	fs.BoolVar(&o.tls, "tls", false, "speak TLS, checking the broker's certificate with the system's roots")
	fs.StringVar(&o.ca, "ca", "", "check the broker's certificate with the PEM certificates in `FILE` instead; implies --tls")
	fs.StringVar(&o.cert, "cert", "", "present the PEM certificate in `FILE` to the broker, with --key; implies --tls")
	fs.StringVar(&o.key, "key", "", "the PEM private key in `FILE` of --cert")
	fs.IntVarP(&o.queue, "queue", "q", 1000, "hold `N` messages at most for a client reading slower than they come, and drop the\nnext ones")
}

// run connects to the broker operands name, and serves it on the socket until ctx is done.
func (o *options) run(ctx context.Context, fs *pflag.FlagSet, operands []string, log *logger) error {
	address, err := o.check(fs, operands)
	if err != nil {
		return err
	}
	settings, err := o.settings()
	if err != nil {
		return err
	}

	l, err := listen(ctx, o.socket)
	if err != nil {
		return err
	}
	defer func() { _ = l.Close() }()

	s := newSession(address, settings, o.timeout, o.queue, log)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ran := make(chan error, 1)
	go func() {
		err := s.run(ctx)
		cancel()
		ran <- err
	}()
	if err := serve(ctx, l, s); err != nil {
		cancel()
		<-ran

		return err
	}

	return <-ran
}

// check checks the flags and the operands, and returns the broker's address.
func (o *options) check(fs *pflag.FlagSet, operands []string) (string, error) {
	switch {
	case len(operands) == 0:
		return "", usagef("missing BROKER: HOST[:PORT], such as localhost or broker.local:1883")
	case len(operands) > 1:
		return "", usagef("unexpected operand %q", operands[1])
	case operands[0] == "":
		return "", usagef("empty BROKER")
	case o.timeout < 0:
		return "", usagef("invalid timeout %s: want 0, never, or more", o.timeout)
	case o.keepAlive < 0 || o.keepAlive > (1<<16-1)*time.Second:
		return "", usagef("invalid keepalive %s: want 0, never, to 18h12m15s", o.keepAlive)
	case o.queue < 1:
		return "", usagef("invalid queue %d: want 1 or more", o.queue)
	case (o.cert == "") != (o.key == ""):
		return "", usagef("--cert and --key go together")
	case o.passwordFile != "" && !fs.Changed("username"):
		return "", usagef("--password-file needs --username")
	}
	if err := checkSocket(o.socket); err != nil {
		return "", err
	}
	if o.clientID == "" {
		host, _ := os.Hostname()
		o.clientID = fmt.Sprintf("mqttd-%s-%d", host, os.Getpid())
	}
	o.tls = o.tls || o.ca != "" || o.cert != ""

	address := operands[0]
	if _, _, err := net.SplitHostPort(address); err != nil {
		port := "1883"
		if o.tls {
			port = "8883"
		}
		address = net.JoinHostPort(strings.Trim(address, "[]"), port)
	}

	return address, nil
}

// settings returns the options of each connection to the broker, reading the password and the certificates.
func (o *options) settings() ([]mqtt.Option, error) {
	settings := []mqtt.Option{mqtt.WithClientID(o.clientID), mqtt.WithKeepAlive(o.keepAlive), mqtt.WithTimeout(o.timeout)}
	if o.username != "" || o.passwordFile != "" {
		password, err := o.password()
		if err != nil {
			return nil, err
		}
		settings = append(settings, mqtt.WithCredentials(o.username, password))
	}
	if !o.tls {
		return settings, nil
	}

	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if o.ca != "" {
		pem, err := os.ReadFile(o.ca)
		if err != nil {
			return nil, err
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s: %w", o.ca, errNoCertificate)
		}
	}
	if o.cert != "" {
		certificate, err := tls.LoadX509KeyPair(o.cert, o.key)
		if err != nil {
			return nil, err
		}
		config.Certificates = []tls.Certificate{certificate}
	}

	return append(settings, mqtt.WithTLS(config)), nil
}

// password returns the first line of --password-file, or $MQTT_PASSWORD, or nil for none.
func (o *options) password() ([]byte, error) {
	if o.passwordFile == "" {
		if password, ok := os.LookupEnv("MQTT_PASSWORD"); ok {
			return []byte(password), nil
		}

		return nil, nil
	}
	b, err := os.ReadFile(o.passwordFile)
	if err != nil {
		return nil, err
	}
	line, _, _ := bytes.Cut(b, []byte("\n"))

	return bytes.TrimSuffix(line, []byte("\r")), nil
}

// logf writes a diagnostic to stderr.
func (l *logger) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	w := bufio.NewWriter(l.stderr)
	_, _ = fmt.Fprintf(w, "mqttd: "+format+"\n", args...)
	_ = w.Flush()
}
