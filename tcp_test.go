//go:build !tinygo

package mqtt_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/elojah/mqtt"
)

// serve serves b on l until the test ends.
func serve(t *testing.T, b *mqtt.Broker, l net.Listener) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- b.Serve(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Errorf("Serve returned %v, want nil", err)
		}
	})
}

func TestDial(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serve(t, mqtt.NewBroker(), l)
	roundTrip(t, l.Addr().String())
}

func TestDial_TLS(t *testing.T) {
	t.Parallel()
	certificate, roots := selfSigned(t)
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serve(t, mqtt.NewBroker(), tls.NewListener(l, &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS13}))
	roundTrip(t, l.Addr().String(), mqtt.WithTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}))

	// A broker whose certificate is not trusted.
	if _, err := mqtt.Dial(t.Context(), l.Addr().String(), mqtt.WithTLS(&tls.Config{MinVersion: tls.VersionTLS13})); err == nil {
		t.Error("connected to an untrusted broker")
	}
}

func TestDial_Unreachable(t *testing.T) {
	t.Parallel()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()
	if _, err := mqtt.Dial(t.Context(), address); err == nil {
		t.Error("connected to nothing")
	}
}

// roundTrip dials address with options, and publishes a message to itself.
func roundTrip(t *testing.T, address string, options ...mqtt.Option) {
	t.Helper()
	got := make(chan mqtt.Message, 1)
	c, err := mqtt.Dial(t.Context(), address, append(options, mqtt.WithHandler(func(m mqtt.Message) { got <- m }))...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Subscribe(t.Context(), mqtt.Subscription{Filter: "a", QoS: mqtt.AtLeastOnce}); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(t.Context(), mqtt.Message{Topic: "a", Payload: []byte("hi"), QoS: mqtt.AtLeastOnce}); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-got:
		if m.Topic != "a" || !slices.Equal(m.Payload, []byte("hi")) {
			t.Errorf("got %+v, want hi on a", m)
		}
	case <-time.After(5 * time.Second):
		t.Error("no message")
	}
}

// selfSigned returns a certificate for 127.0.0.1, and a pool trusting it.
func selfSigned(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(parsed)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, roots
}
