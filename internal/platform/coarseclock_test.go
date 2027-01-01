package platform

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeSource returns a strictly increasing clock the tests control: each call
// advances the reading by one step, so a refresh is observable in Now().
type fakeSource struct {
	mu    sync.Mutex
	base  time.Time
	step  time.Duration
	calls int
}

func newFakeSource(step time.Duration) *fakeSource {
	return &fakeSource{base: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC), step: step}
}

func (f *fakeSource) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	t := f.base.Add(time.Duration(f.calls) * f.step)
	return t
}

func (f *fakeSource) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestCoarseClock_NowValidBeforeRun(t *testing.T) {
	t.Parallel()
	src := newFakeSource(time.Second)
	c := newCoarseClock(time.Hour, src.now)

	// The constructor seeds the cache: Now() is immediately usable, before
	// Run starts. The seed consumes the first source reading.
	got := c.Now()
	require.Equal(t, src.base.Add(time.Second), got)
}

func TestCoarseClock_RunRefreshesCache(t *testing.T) {
	t.Parallel()
	src := newFakeSource(time.Second)
	c := newCoarseClock(50*time.Millisecond, src.now)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()

	// The refresher must publish newer readings within a few ticks.
	first := c.Now()
	require.Eventually(t, func() bool {
		return c.Now().After(first)
	}, 2*time.Second, 5*time.Millisecond, "cached time must advance while Run is active")

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}
}

func TestCoarseClock_RunStopsOnCancel(t *testing.T) {
	t.Parallel()
	src := newFakeSource(time.Second)
	c := newCoarseClock(time.Millisecond, src.now)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	cancel()
	<-done

	// No ticker can fire after Run returns; the call count is stable once
	// the goroutine has joined (the seed call plus any ticks that raced
	// the cancel).
	settled := src.callCount()
	time.Sleep(20 * time.Millisecond)
	require.Equal(t, settled, src.callCount(), "source must not be called after Run stops")

	// Now() keeps serving the last cached value.
	require.False(t, c.Now().IsZero())
}

func TestCoarseClock_NowMonotonicUnderConcurrentRefresh(t *testing.T) {
	t.Parallel()
	src := newFakeSource(time.Nanosecond)
	c := newCoarseClock(time.Nanosecond, src.now)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			prev := c.Now()
			for {
				select {
				case <-stop:
					return
				default:
				}
				got := c.Now()
				if got.Before(prev) {
					t.Errorf("Now went backwards: %v before %v", got, prev)
					return
				}
				prev = got
			}
		}()
	}

	deadline := time.Now().Add(50 * time.Millisecond)
	for time.Now().Before(deadline) {
		c.refresh()
	}
	close(stop)
	wg.Wait()
}

func TestCoarseClock_ClampsInvalidInterval(t *testing.T) {
	t.Parallel()
	src := newFakeSource(time.Second)
	c := newCoarseClock(0, src.now)
	require.Equal(t, DefaultCoarseClockInterval, c.interval)
}

// BenchmarkCoarseClock_Now vs BenchmarkCoarseClock_TimeNow quantifies the
// per-read saving the engine buys by injecting the cached clock into the
// hot paths (2-3 reads per fast-path hit). Regular benchmarks, not gate
// benchmarks: the hit-path gates run on the parser's injected nowFunc.
func BenchmarkCoarseClock_Now(b *testing.B) {
	c := NewCoarseClock(DefaultCoarseClockInterval)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = c.Run(ctx) }()
	defer cancel()
	for b.Loop() {
		_ = c.Now()
	}
}

func BenchmarkCoarseClock_TimeNow(b *testing.B) {
	for b.Loop() {
		_ = time.Now()
	}
}
