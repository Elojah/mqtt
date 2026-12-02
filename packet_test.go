package mqtt_test

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/elojah/mqtt"
)

// packets are a packet of each type, as MQTT 3.1.1 encodes them.
var packets = []string{
	"10 0d 00 04 4d 51 54 54 04 02 00 3c 00 01 63",                                     // CONNECT, clean, keepalive 60s, client c
	"10 19 00 04 4d 51 54 54 04 ee 00 3c 00 01 63 00 01 77 00 01 78 00 01 75 00 01 70", // CONNECT, will QoS 1 retained, user and password
	"20 02 01 00",                            // CONNACK, session present
	"20 02 00 05",                            // CONNACK, not authorized
	"30 05 00 01 61 68 69",                   // PUBLISH QoS 0 to a, hi
	"33 07 00 01 61 00 01 68 69",             // PUBLISH QoS 1 retained, id 1
	"3c 06 00 01 61 00 02 78",                // PUBLISH QoS 2 DUP, id 2
	"30 03 00 01 61",                         // PUBLISH QoS 0, empty
	"40 02 00 01",                            // PUBACK
	"50 02 00 02",                            // PUBREC
	"62 02 00 02",                            // PUBREL
	"70 02 00 02",                            // PUBCOMP
	"82 0b 00 03 00 01 61 01 00 02 2f 23 02", // SUBSCRIBE a at 1, /# at 2
	"90 05 00 03 00 01 80",                   // SUBACK
	"a2 05 00 04 00 01 61",                   // UNSUBSCRIBE
	"b0 02 00 04",                            // UNSUBACK
	"c0 00",                                  // PINGREQ
	"d0 00",                                  // PINGRESP
	"e0 00",                                  // DISCONNECT
}

func TestReadPacket(t *testing.T) {
	t.Parallel()
	for _, p := range packets {
		got, err := mqtt.Reencode(frame(p), 1<<20)
		if err != nil || !bytes.Equal(got, frame(p)) {
			t.Errorf("% x: got % x, %v, want it back", frame(p), got, err)
		}
	}
}

func TestReadPacket_Invalid(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, packet string
		want         error
	}{
		{"empty", "", io.EOF},
		{"truncated header", "30", io.ErrUnexpectedEOF},
		{"truncated body", "30 05 00 01 61", io.ErrUnexpectedEOF},
		{"remaining length of 5 bytes", "30 80 80 80 80 01", mqtt.ErrProtocol},
		{"reserved type 0", "00 00", mqtt.ErrProtocol},
		{"reserved type 15", "f0 00", mqtt.ErrProtocol},
		{"PUBREL without its flags", "60 02 00 01", mqtt.ErrProtocol},
		{"PUBACK with flags", "41 02 00 01", mqtt.ErrProtocol},
		{"PUBLISH QoS 3", "36 05 00 01 61 00 01", mqtt.ErrProtocol},
		{"PUBLISH QoS 0 DUP", "38 03 00 01 61", mqtt.ErrProtocol},
		{"PUBLISH to a wildcard", "30 03 00 01 23", mqtt.ErrProtocol},
		{"PUBLISH to no topic", "30 02 00 00", mqtt.ErrProtocol},
		{"PUBLISH with id 0", "32 05 00 01 61 00 00", mqtt.ErrProtocol},
		{"PUBLISH topic not UTF-8", "30 03 00 01 ff", mqtt.ErrProtocol},
		{"PUBLISH topic with NUL", "30 03 00 01 00", mqtt.ErrProtocol},
		{"PUBACK too long", "40 03 00 01 00", mqtt.ErrProtocol},
		{"PINGRESP with a body", "d0 01 00", mqtt.ErrProtocol},
		{"CONNACK unknown code", "20 02 00 06", mqtt.ErrProtocol},
		{"SUBACK unknown code", "90 03 00 01 03", mqtt.ErrProtocol},
		{"SUBACK empty", "90 02 00 01", mqtt.ErrProtocol},
		{"SUBSCRIBE empty", "82 02 00 01", mqtt.ErrProtocol},
		{"SUBSCRIBE QoS 3", "82 06 00 01 00 01 61 03", mqtt.ErrProtocol},
		{"CONNECT reserved flag", "10 0d 00 04 4d 51 54 54 04 03 00 3c 00 01 63", mqtt.ErrProtocol},
		{"CONNECT password without user", "10 10 00 04 4d 51 54 54 04 42 00 3c 00 01 63 00 01 70", mqtt.ErrProtocol},
		{"too large", "a2 41", mqtt.ErrProtocol},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := mqtt.Reencode(frame(tc.packet), 64); !errors.Is(err, tc.want) {
				t.Errorf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestReadPacket_Oversize(t *testing.T) {
	t.Parallel()
	// A PUBLISH past the limit is read, but for its payload: not a protocol violation.
	if _, err := mqtt.Reencode(frame("32 0a 00 01 61 00 01 68 65 6c 6c 6f"), 8); !errors.Is(err, mqtt.ErrSkipped) {
		t.Errorf("got %v, want %v", err, mqtt.ErrSkipped)
	}
	// A CONNECT of another protocol is read up to its level, for the broker to answer UnacceptableProtocolVersion.
	if _, err := mqtt.Reencode(frame("10 0c 00 06 4d 51 49 73 64 70 03 02 00 3c"), 1<<10); !errors.Is(err, mqtt.ErrSkipped) {
		t.Errorf("got %v, want %v", err, mqtt.ErrSkipped)
	}
}
