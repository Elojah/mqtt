package mqtt

import (
	"errors"
	"fmt"
	"strings"
)

// Sentinels matched by *ConnectError with errors.Is, one per return code a broker refuses a connection with.
var (
	ErrUnacceptableProtocolVersion = errors.New("mqtt: unacceptable protocol version")
	ErrIdentifierRejected          = errors.New("mqtt: identifier rejected")
	ErrServerUnavailable           = errors.New("mqtt: server unavailable")
	ErrBadUsernameOrPassword       = errors.New("mqtt: bad user name or password")
	ErrNotAuthorized               = errors.New("mqtt: not authorized")
)

var (
	// ErrInvalidRequest is matched by *RequestError.
	ErrInvalidRequest = errors.New("mqtt: invalid request")

	// ErrSubscriptionRefused is matched by *SubscribeError.
	ErrSubscriptionRefused = errors.New("mqtt: subscription refused")

	// ErrProtocol is wrapped by the errors about a packet the protocol does not allow, such as a malformed one.
	ErrProtocol = errors.New("mqtt: protocol violation")

	// ErrConnectionLost is matched by the error of a connection that ended other than by Close, which wraps its
	// cause: io.EOF from a broker that closed it, ErrKeepAlive, ErrProtocol, or the network's error.
	ErrConnectionLost = errors.New("mqtt: connection lost")

	// ErrKeepAlive is the cause of a connection lost because the broker stopped answering.
	ErrKeepAlive = errors.New("mqtt: no answer within the keepalive")

	// ErrClosed is returned by a Conn's methods once Close was called.
	ErrClosed = errors.New("mqtt: connection closed")
)

// ConnectCode is a CONNACK's return code: whether the broker accepts the connection, and why not.
type ConnectCode uint8

// The return codes of MQTT 3.1.1, section 3.2.2.3.
const (
	Accepted                    ConnectCode = 0
	UnacceptableProtocolVersion ConnectCode = 1
	IdentifierRejected          ConnectCode = 2
	ServerUnavailable           ConnectCode = 3
	BadUsernameOrPassword       ConnectCode = 4
	NotAuthorized               ConnectCode = 5
)

// refusals maps each code refusing a connection to its sentinel.
var refusals = [...]struct {
	code ConnectCode
	err  error
}{
	{UnacceptableProtocolVersion, ErrUnacceptableProtocolVersion},
	{IdentifierRejected, ErrIdentifierRejected},
	{ServerUnavailable, ErrServerUnavailable},
	{BadUsernameOrPassword, ErrBadUsernameOrPassword},
	{NotAuthorized, ErrNotAuthorized},
}

// String returns the code's name in the specification.
func (c ConnectCode) String() string {
	if c == Accepted {
		return "accepted"
	}
	for _, r := range refusals {
		if r.code == c {
			return strings.TrimPrefix(r.err.Error(), "mqtt: ")
		}
	}

	return fmt.Sprintf("return code %d", uint8(c))
}

// ConnectError is a broker's refusal of a connection. It matches the sentinel of its code, such as
// ErrBadUsernameOrPassword for BadUsernameOrPassword.
type ConnectError struct {
	Code ConnectCode
}

func (e *ConnectError) Error() string {
	return "mqtt: connection refused, " + e.Code.String()
}

func (e *ConnectError) Is(target error) bool {
	for _, r := range refusals {
		if r.code == e.Code {
			return target == r.err
		}
	}

	return false
}

// SubscribeError is a broker's refusal of a subscription: the first one refused, when several were asked for. It
// matches ErrSubscriptionRefused.
type SubscribeError struct {
	Filter string
}

func (e *SubscribeError) Error() string {
	return fmt.Sprintf("mqtt: subscription refused, for %q", e.Filter)
}

func (e *SubscribeError) Is(target error) bool {
	return target == ErrSubscriptionRefused
}

// RequestError is returned for a request refused before it is sent, such as a topic with a wildcard. It matches
// ErrInvalidRequest.
type RequestError struct {
	Reason string
}

func (e *RequestError) Error() string {
	return "mqtt: invalid request: " + e.Reason
}

func (e *RequestError) Is(target error) bool {
	return target == ErrInvalidRequest
}

// lostError is the error of a connection lost to its cause.
type lostError struct {
	cause error
}

func (e *lostError) Error() string {
	return "mqtt: connection lost: " + strings.TrimPrefix(e.cause.Error(), "mqtt: ")
}

func (e *lostError) Is(target error) bool {
	return target == ErrConnectionLost
}

func (e *lostError) Unwrap() error {
	return e.cause
}

// requestErrorf returns a *RequestError.
func requestErrorf(format string, args ...any) error {
	return &RequestError{Reason: fmt.Sprintf(format, args...)}
}

// protocolErrorf returns an error wrapping ErrProtocol.
func protocolErrorf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}
