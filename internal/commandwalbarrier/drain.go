// Package commandwalbarrier contains the handoff between collection drains and
// the backend pre-append boundary. It is internal to TreeDB.
package commandwalbarrier

import "context"

// PendingDrain asks the owning pre-append boundary to release raw publication,
// prepared admission, and teardown before draining higher-level pending work.
// After Drain succeeds the owner must acquire its leases again and rerun every
// barrier. This is never authority to retry an append or root publication.
type PendingDrain struct {
	Drain        func() error
	DrainContext func(context.Context) error
}

// Run executes the drain callback, honoring ctx when DrainContext is provided.
func (p *PendingDrain) Run(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if p.DrainContext != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		return p.DrainContext(ctx)
	}
	if p.Drain != nil {
		return p.Drain()
	}
	return nil
}

func (*PendingDrain) Error() string {
	return "treedb: pending collection commands require a drain outside raw publication"
}
