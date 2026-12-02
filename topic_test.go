package mqtt_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/elojah/mqtt"
)

func TestCheckTopic(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		topic string
		valid bool
	}{
		{"a", true},
		{"a/b/c", true},
		{"/a", true},
		{"a//b", true},
		{"$SYS/uptime", true},
		{"a b", true},
		{"", false},
		{"a/+", false},
		{"a/#", false},
		{"a+b", false},
		{"a\x00b", false},
		{"\xff", false},
		{strings.Repeat("a", 65535), true},
		{strings.Repeat("a", 65536), false},
	} {
		err := mqtt.CheckTopic(tc.topic)
		if (err == nil) != tc.valid || (err != nil && !errors.Is(err, mqtt.ErrInvalidRequest)) {
			t.Errorf("%.20q: got %v, want valid %t", tc.topic, err, tc.valid)
		}
	}
}

func TestCheckFilter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		filter string
		valid  bool
	}{
		{"a", true},
		{"#", true},
		{"+", true},
		{"a/#", true},
		{"+/+", true},
		{"/+", true},
		{"a/+/c/#", true},
		{"$SYS/#", true},
		{"", false},
		{"a/#/c", false},
		{"a#", false},
		{"a/b#", false},
		{"a+/b", false},
		{"++", false},
		{"a\x00", false},
	} {
		err := mqtt.CheckFilter(tc.filter)
		if (err == nil) != tc.valid || (err != nil && !errors.Is(err, mqtt.ErrInvalidRequest)) {
			t.Errorf("%q: got %v, want valid %t", tc.filter, err, tc.valid)
		}
	}
}

// TestMatch checks the examples of MQTT 3.1.1, section 4.7.
func TestMatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		filter, topic string
		match         bool
	}{
		{"sport/tennis/player1/#", "sport/tennis/player1", true},
		{"sport/tennis/player1/#", "sport/tennis/player1/ranking", true},
		{"sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon", true},
		{"sport/#", "sport", true},
		{"#", "sport/tennis", true},
		{"sport/tennis/+", "sport/tennis/player1", true},
		{"sport/tennis/+", "sport/tennis/player1/ranking", false},
		{"sport/+", "sport", false},
		{"sport/+", "sport/", true},
		{"+/+", "/finance", true},
		{"/+", "/finance", true},
		{"+", "/finance", false},
		{"+/tennis/#", "sport/tennis", true},
		{"a/+/#", "a/b", true},
		{"a/b", "a/b", true},
		{"a/b", "a/c", false},
		{"a", "a/b", false},
		{"a/b", "a", false},
		{"#", "$SYS/uptime", false},
		{"+/monitor/Clients", "$SYS/monitor/Clients", false},
		{"$SYS/#", "$SYS/monitor/Clients", true},
		{"$SYS/monitor/+", "$SYS/monitor/Clients", true},
	} {
		if got := mqtt.Match(tc.filter, tc.topic); got != tc.match {
			t.Errorf("Match(%q, %q) = %t, want %t", tc.filter, tc.topic, got, tc.match)
		}
	}
}
