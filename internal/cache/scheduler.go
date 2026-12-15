package cache

import (
	"container/heap"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
)

// heapEntry records when a cache key should be background-refreshed.
type heapEntry struct {
	key       api.Key
	refreshAt int64 // unix nano
	index     int   // heap index (container/heap bookkeeping)
}

// refreshHeap implements heap.Interface; smallest refreshAt at the top.
type refreshHeap []*heapEntry

func (h refreshHeap) Len() int { return len(h) }

func (h refreshHeap) Less(i, j int) bool {
	return h[i].refreshAt < h[j].refreshAt
}

func (h refreshHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *refreshHeap) Push(x any) {
	entry := x.(*heapEntry)
	entry.index = len(*h)
	*h = append(*h, entry)
}

func (h *refreshHeap) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return entry
}

// compactionInterval is how often dead entries (evicted/banned/deleted) are compacted away.
const compactionInterval = 60 * time.Second

// compactionWindow: compaction pops entries with refreshAt <= now + window.
const compactionWindow = 5 * time.Second

// RefreshScheduler is a min-heap of keys by scheduled refresh time; one drainer goroutine pops
// the earliest entry and calls onPop. Per-Handler so hot reload stops and GCs it cleanly.
type RefreshScheduler struct {
	index map[api.Key]*heapEntry // O(1) lookup for updates
	done  chan struct{}
	ready chan struct{} // signals the drainer to wake early (new top)

	// onPop fires when an entry's refreshAt elapses; must not block — spawn a goroutine.
	onPop func(key api.Key)

	// alive returns the live, fresh object for key (nil = gone/stale); compaction's filter.
	alive func(key api.Key) *api.Object
	heap  refreshHeap
	wg    sync.WaitGroup
	mu    sync.Mutex

	// stopped is set on Stop; Schedule checks it to avoid leaking entries post-drain.
	stopped atomic.Bool
}

// NewRefreshScheduler creates a scheduler; onPop fires per elapsed entry, alive filters compaction.
func NewRefreshScheduler(onPop func(key api.Key), alive func(key api.Key) *api.Object) *RefreshScheduler {
	s := &RefreshScheduler{
		done:  make(chan struct{}),
		ready: make(chan struct{}, 1),
		index: make(map[api.Key]*heapEntry),
		onPop: onPop,
		alive: alive,
	}
	return s
}

// Start launches the drainer goroutine; call once, and Stop to join.
func (s *RefreshScheduler) Start() {
	s.wg.Add(1)
	go s.run()
}

// Schedule inserts or updates a key's absolute refresh time in the heap.
func (s *RefreshScheduler) Schedule(key api.Key, refreshAt time.Time) {
	if s.stopped.Load() {
		return
	}
	s.mu.Lock()
	// Re-check under lock: Stop may have run since the atomic check.
	if s.stopped.Load() {
		s.mu.Unlock()
		return
	}
	if e, ok := s.index[key]; ok {
		e.refreshAt = refreshAt.UnixNano()
		heap.Fix(&s.heap, e.index)
		s.mu.Unlock()
		s.wake()
		return
	}
	entry := &heapEntry{key: key, refreshAt: refreshAt.UnixNano()}
	heap.Push(&s.heap, entry)
	s.index[key] = entry
	s.mu.Unlock()
	s.wake()
}

// Stop closes done and joins the drainer; no onPop fires afterwards.
func (s *RefreshScheduler) Stop() {
	s.stopped.Store(true)
	close(s.done)
	s.wake()
	s.wg.Wait()
}

// Len returns the number of entries in the heap.
func (s *RefreshScheduler) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.heap.Len()
}

// wake signals the drainer to re-evaluate the heap top; drops extras (non-blocking).
func (s *RefreshScheduler) wake() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

// run is the drainer: sleep to the next refreshAt, pop, onPop, repeat; periodic compaction.
func (s *RefreshScheduler) run() {
	defer s.wg.Done()

	compactionTicker := time.NewTicker(compactionInterval)
	defer compactionTicker.Stop()

	for {
		s.mu.Lock()
		if s.heap.Len() == 0 {
			s.mu.Unlock()
			select {
			case <-s.done:
				return
			case <-s.ready:
				continue
			}
		}
		top := s.heap[0]
		delay := time.Until(time.Unix(0, top.refreshAt))
		s.mu.Unlock()

		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-s.done:
				timer.Stop()
				return
			case <-s.ready:
				timer.Stop()
				continue
			case <-timer.C:
			}
		}

		s.mu.Lock()
		if s.heap.Len() == 0 {
			s.mu.Unlock()
			continue
		}
		entry := heap.Pop(&s.heap).(*heapEntry)
		delete(s.index, entry.key)
		s.mu.Unlock()

		s.onPop(entry.key)

		// Cheap: compaction only touches the near-future window.
		select {
		case <-compactionTicker.C:
			s.compact()
		default:
		}
	}
}

// compact pops entries with refreshAt <= now + window and re-inserts only live, fresh ones,
// bounding dead entries to O(refreshRate × compactionInterval).
func (s *RefreshScheduler) compact() {
	now := time.Now().UnixNano()
	cutoff := now + compactionWindow.Nanoseconds()

	// Phase 1: collect entries to check under the lock.
	var toCheck []*heapEntry
	s.mu.Lock()
	for s.heap.Len() > 0 {
		top := s.heap[0]
		if top.refreshAt > cutoff {
			break
		}
		entry := heap.Pop(&s.heap).(*heapEntry)
		delete(s.index, entry.key)
		toCheck = append(toCheck, entry)
	}
	s.mu.Unlock()

	// Phase 2: alive() unlocked — Schedule proceeds during store.Get round-trips.
	var live []*heapEntry
	for _, entry := range toCheck {
		if s.alive(entry.key) != nil {
			live = append(live, entry)
		}
	}

	// Phase 3: skip re-insertion if a concurrent Schedule re-scheduled it (no duplicates).
	s.mu.Lock()
	for _, e := range live {
		if _, exists := s.index[e.key]; exists {
			continue
		}
		heap.Push(&s.heap, e)
		s.index[e.key] = e
	}
	s.mu.Unlock()
}
