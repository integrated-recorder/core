package lease

import (
	"context"
	"sync"
	"time"
)

// Expirer advances durable lease state whose retention deadline has passed.
// Implementations must not interpret expiry as permission to delete archive
// bytes; it ends only the provider's recorded retention responsibility.
type Expirer interface {
	Expire(context.Context, time.Time) ([]string, error)
}

// RunExpiryLoop reconciles lease deadlines once at startup and after every
// interval. Errors are reported without ending the loop so transient storage
// failures can recover on the next pass. The caller owns and joins the loop.
func RunExpiryLoop(ctx context.Context, store Expirer, interval time.Duration, onError func(error)) {
	RunMaintenanceLoop(ctx, store, interval, nil, onError)
}

// MaintenancePass runs after lease expiry in the same joined lifecycle loop.
// It may block on networking without delaying later expiry ticks; calls to the same stage never
// overlap, and the parent loop cancels and joins the active passes before return.
// This lets durable replica outboxes retry without leaving an unowned goroutine
// across Control generation handoff.
type MaintenancePass func(context.Context, time.Time) error

// RunMaintenanceLoop schedules each independent pass at most once per tick.
// Stages requiring serial ordering must be composed into a single pass.
// Each pass is single-flight, even when another pass spans multiple ticks.
func RunMaintenanceLoop(ctx context.Context, store Expirer, interval time.Duration, maintenance MaintenancePass, onError func(error), independent ...MaintenancePass) {
	if ctx == nil || store == nil || interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	runMaintenanceLoop(ctx, store, time.Now, ticker.C, maintenance, onError, independent...)
}

func runExpiryLoop(ctx context.Context, store Expirer, now func() time.Time, ticks <-chan time.Time, onError func(error)) {
	runMaintenanceLoop(ctx, store, now, ticks, nil, onError)
}

func runMaintenanceLoop(ctx context.Context, store Expirer, now func() time.Time, ticks <-chan time.Time, maintenance MaintenancePass, onError func(error), independent ...MaintenancePass) {
	if ctx == nil || store == nil || now == nil || ticks == nil {
		return
	}
	passes := append([]MaintenancePass{maintenance}, independent...)
	type result struct {
		index int
		err   error
	}
	// At most one unconsumed result per pass. Workers must be able to
	// finish even when the supervisor has stopped reading during handoff.
	results := make(chan result, len(passes))
	busy := make([]bool, len(passes))
	workCtx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	report := func(err error) {
		if err != nil && ctx.Err() == nil && onError != nil {
			onError(err)
		}
	}
	finish := func(r result) {
		busy[r.index] = false
		report(r.err)
	}
	tick := func() {
		if ctx.Err() != nil {
			return
		}
		at := now().UTC()
		_, err := store.Expire(ctx, at)
		report(err)
		// A completion and tick may both be ready. Drain only the previous
		// runs before starting any new work for this tick.
		for len(results) > 0 {
			finish(<-results)
		}
		for i, pass := range passes {
			if pass == nil || busy[i] || ctx.Err() != nil {
				continue
			}
			busy[i] = true
			workers.Go(func() {
				if workCtx.Err() != nil {
					return
				}
				passCtx, stop := context.WithCancel(workCtx)
				err := pass(passCtx, at)
				stop()
				results <- result{i, err}
			})
		}
	}
	tick()
	for {
		select {
		case <-ctx.Done():
			return
		case r := <-results:
			finish(r)
		case _, ok := <-ticks:
			if !ok {
				return
			}
			tick()
		}
	}
}
