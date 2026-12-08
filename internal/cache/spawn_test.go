package cache

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestSpawnBounded pins the worker contract of spawnBounded: the
// waitgroup and pool slot are released before onExit runs, timeout > 0
// bounds the work with WithTimeout, and the cancellable-only context is
// cancelled when shutdown races the fill.
func TestSpawnBounded(t *testing.T) {
	// slot simulates the caller's side of the contract: spawnBounded
	// requires a pool slot already acquired and wg.Add(1) already called.
	slot := func() chan struct{} {
		sem := make(chan struct{}, 1)
		sem <- struct{}{}
		return sem
	}

	t.Run("releases the wg and pool slot before onExit", func(t *testing.T) {
		h := &Handler{done: make(chan struct{})}
		sem := slot()
		var wg sync.WaitGroup
		wg.Add(1)
		outDone := make(chan struct{})
		h.spawnBounded(sem, &wg, 0,
			func() {
				select {
				case sem <- struct{}{}: // slot free: the release ran first
				default:
					t.Error("onExit ran before the pool slot was released")
				}
				close(outDone)
			},
			func(context.Context) {})
		<-outDone
		wg.Wait()
	})

	t.Run("bounds work with a timeout", func(t *testing.T) {
		h := &Handler{done: make(chan struct{})}
		sem := slot()
		var wg sync.WaitGroup
		wg.Add(1)
		outDone := make(chan struct{})
		var gotCtx context.Context
		h.spawnBounded(sem, &wg, time.Nanosecond,
			func() { close(outDone) },
			func(ctx context.Context) {
				gotCtx = ctx
				<-ctx.Done()
			})
		<-outDone
		require.ErrorIs(t, gotCtx.Err(), context.DeadlineExceeded)
		wg.Wait()
	})

	t.Run("cancels cancellable work when shutdown races the fill", func(t *testing.T) {
		h := &Handler{done: make(chan struct{})}
		sem := slot()
		var wg sync.WaitGroup
		wg.Add(1)
		ran := make(chan struct{})
		h.spawnBounded(sem, &wg, 0, nil, func(ctx context.Context) {
			<-ctx.Done()
			close(ran)
		})
		close(h.done)
		wg.Wait()
		select {
		case <-ran:
		default:
			t.Error("work was not cancelled on shutdown")
		}
	})

	t.Run("nil onExit is safe", func(t *testing.T) {
		h := &Handler{done: make(chan struct{})}
		sem := slot()
		var wg sync.WaitGroup
		wg.Add(1)
		h.spawnBounded(sem, &wg, 0, nil, func(context.Context) {})
		wg.Wait()
	})
}
