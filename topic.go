package mqtt

import (
	"strings"
	"unicode/utf8"
)

// CheckTopic returns a *RequestError for a topic no message can be published to: an empty one, one past 65535 bytes,
// one that is not UTF-8 or holds a NUL, or one with a wildcard, + or #.
func CheckTopic(topic string) error {
	if err := checkString("topic", topic); err != nil {
		return err
	}
	if strings.ContainsAny(topic, "+#") {
		return requestErrorf("topic %q has a wildcard", topic)
	}

	return nil
}

// CheckFilter returns a *RequestError for a topic filter no broker takes: an empty one, one past 65535 bytes, one that
// is not UTF-8 or holds a NUL, or one with a wildcard not alone in its level, or a # not last.
func CheckFilter(filter string) error {
	if err := checkString("filter", filter); err != nil {
		return err
	}
	for rest := filter; ; {
		level, after, more := strings.Cut(rest, "/")
		if strings.ContainsAny(level, "+#") && len(level) != 1 {
			return requestErrorf("filter %q has a wildcard sharing its level", filter)
		}
		if level == "#" && more {
			return requestErrorf("filter %q has a # before its last level", filter)
		}
		if !more {
			return nil
		}
		rest = after
	}
}

// Match reports whether filter matches topic, both valid. + matches one level, and # any number of levels, the parent
// included: a/# matches a. A wildcard as the first level never matches a topic starting with $, such as $SYS/uptime.
func Match(filter, topic string) bool {
	if topic != "" && topic[0] == '$' && filter != "" && (filter[0] == '+' || filter[0] == '#') {
		return false
	}
	for {
		f, filterRest, filterMore := strings.Cut(filter, "/")
		if f == "#" {
			return true
		}
		t, topicRest, topicMore := strings.Cut(topic, "/")
		if f != "+" && f != t {
			return false
		}
		switch {
		case filterMore && topicMore:
			filter, topic = filterRest, topicRest
		case filterMore:
			return filterRest == "#"
		default:
			return !topicMore
		}
	}
}

// checkString returns a *RequestError for s, which what is, unless it is a valid non-empty UTF-8 string of the
// protocol: at most 65535 bytes, without NUL.
func checkString(what, s string) error {
	switch {
	case s == "":
		return requestErrorf("empty %s", what)
	case len(s) > maxString:
		return requestErrorf("%s of %d bytes: want %d at most", what, len(s), maxString)
	case !utf8.ValidString(s):
		return requestErrorf("%s %q is not UTF-8", what, s)
	case strings.IndexByte(s, 0) >= 0:
		return requestErrorf("%s %q holds a NUL", what, s)
	default:
		return nil
	}
}
