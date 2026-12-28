package collections

import "context"

type beforeLockWaitKey struct{}

// WithBeforeLockWait attaches a connection-scoped callback invoked immediately
// before blocking on a lock wait (row locks or advisory locks) with no lock
// mutexes held. Callers such as pgwire use this to flush any completed
// pipelined replies before sleeping so the client cannot deadlock waiting for
// an earlier reply needed to release the lock.
func WithBeforeLockWait(ctx context.Context, fn func()) context.Context {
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
func NotifyBeforeLockWait(ctx context.Context) {
	if ctx == nil {
		return
	}
	if fn, ok := ctx.Value(beforeLockWaitKey{}).(func()); ok && fn != nil {
		fn()
	}
}
