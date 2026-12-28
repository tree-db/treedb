package collections

import "context"

type beforeLockWaitKey struct{}

// WithBeforeLockWait attaches a connection-scoped callback invoked immediately
// before blocking on a lock wait (row locks, advisory locks, or SQL DDL
// barriers) with no lock mutexes held. Callers such as pgwire use this to flush
// any completed pipelined replies before sleeping so the client cannot deadlock
// waiting for an earlier reply needed to release the lock. Returning a non-nil
// error aborts the wait and unwinds waiter registration immediately.
func WithBeforeLockWait(ctx context.Context, fn func() error) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, beforeLockWaitKey{}, fn)
}

// NotifyBeforeLockWait invokes the callback installed by WithBeforeLockWait, if
// any. Callers must invoke this only when no lock mutexes are held and strictly
// on the slow path immediately prior to blocking.
func NotifyBeforeLockWait(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	if fn, ok := ctx.Value(beforeLockWaitKey{}).(func() error); ok && fn != nil {
		return fn()
	}
	return nil
}
