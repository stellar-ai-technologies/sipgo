package sip

import (
	"context"
	"errors"
	"sync"
	"time"
)

// A write deadline applies to every writer on a socket. Serialize writers
// (including keepalives) so cancellation can interrupt one BYE without
// timing out another dialog's write. A queued BYE may leave independently.
type writeGate struct {
	once    sync.Once
	writing chan struct{}
}

func (g *writeGate) write(ctx context.Context, conn interface{ SetWriteDeadline(time.Time) error }, timeout time.Duration, send func() (int, error)) (n int, err error) {
	g.once.Do(func() { g.writing = make(chan struct{}, 1) })
	select {
	case g.writing <- struct{}{}:
		defer func() { <-g.writing }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if timeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			return 0, err
		}
	}
	if ctx.Done() == nil {
		return send()
	}
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetWriteDeadline(time.Now())
		close(interrupted)
	})
	n, err = send()
	if !stop() {
		// Join cancellation before the next writer can use this socket.
		<-interrupted
		_ = conn.SetWriteDeadline(time.Time{})
		if err != nil {
			err = errors.Join(ctx.Err(), err)
		}
	}
	return n, err
}
