package mqtt

import (
	"context"
	"net"
	"time"
)

// expired is a deadline in the past, which fails I/O at once.
var expired = time.Unix(1, 0)

// bound is what ends a request: its ctx, or its deadline, the earlier of ctx's and WithTimeout's. The timeout stays a
// time rather than a ctx derived with context.WithTimeout: a timer starts only once a wait blocks.
type bound struct {
	ctx context.Context //nolint:containedctx // passed down one request's calls, by value, never kept
	// deadline is zero for none.
	deadline time.Time
}

// newBound returns the bound of a request on ctx, ending timeout from now at the latest, or with ctx alone for a
// timeout of 0 or less.
func newBound(ctx context.Context, timeout time.Duration) bound {
	deadline, _ := ctx.Deadline() // zero, so no deadline, if ctx has none
	if timeout > 0 {
		if d := time.Now().Add(timeout); deadline.IsZero() || d.Before(deadline) {
			deadline = d
		}
	}

	return bound{ctx: ctx, deadline: deadline}
}

// err returns ctx's error, or context.DeadlineExceeded once the deadline has passed, or nil.
func (b bound) err() error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if !b.deadline.IsZero() && !time.Now().Before(b.deadline) {
		return context.DeadlineExceeded
	}

	return nil
}

// timer returns a channel receiving once b's deadline passes, or nil, which never receives, without one, and the stop
// to defer.
func (b bound) timer() (<-chan time.Time, func() bool) {
	if b.deadline.IsZero() {
		return nil, func() bool { return false }
	}
	t := time.NewTimer(time.Until(b.deadline))

	return t.C, t.Stop
}

// watch makes conn's I/O fail once b ends: it sets b's deadline, and an expired one once ctx is canceled, which unblocks
// a Read already waiting. Once the returned stop returns, the cancel's deadline is either set or never will be.
func watch(b bound, conn net.Conn) func() {
	_ = conn.SetDeadline(b.deadline)
	if b.ctx.Done() == nil {
		return func() {}
	}

	fired := make(chan struct{})
	stop := context.AfterFunc(b.ctx, func() {
		_ = conn.SetDeadline(expired)
		close(fired)
	})

	return func() {
		if !stop() {
			<-fired
		}
	}
}
