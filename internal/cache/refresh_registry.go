package cache

import (
	"strings"
	"sync"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// refreshEntry stores the minimal request info needed to reconstruct a conditional revalidation
// request: Vary-relevant headers only (~200–450 B vs ~1.3 KB for all), plus the host/tls pair.
type refreshEntry struct {
	url    string // origin-form target "/path?query" (RequestURI, never absolute)
	method string // GET or HEAD
	// host/tls replay client identity — url is origin-form; preserve_host/x-forwarded need them.
	host          string
	header        header.Map // snapshot of Vary-relevant request headers only
	persistCycles int        // remaining grace refresh cycles when the popularity gate would block
	tls           bool       // triggering request arrived over TLS
}

// refreshRegistry maps cache keys to the request info needed for background refresh fetches;
// populated on storeObject, cleaned on Delete, invalidateAndProxy, and scheduler eviction.
type refreshRegistry struct {
	entries map[api.Key]*refreshEntry
	mu      sync.Mutex
}

func newRefreshRegistry() *refreshRegistry {
	return &refreshRegistry{
		entries: make(map[api.Key]*refreshEntry),
	}
}

// Register stores request info for key: Vary-relevant headers only, cloned (r.Header would race
// with pooling). Cookie-keyed routes save Cookie too (#768, #870): dropping it rehashes VaryKey.
//
// The entry outlives the triggering request, so every retained string is cloned here:
// RequestInfo fields may alias the h1parser read buffer (missRequestInfoFromRaw is zero-copy
// because the direct miss is synchronous on the parser goroutine) — the next keep-alive
// request on that connection overwrites the buffer while the background refresh still reads
// the entry (data race caught by TestEventual_PreserveHostBackgroundRefreshCarriesClientHost
// under -race). Cloning belongs at this retention boundary, not in the zero-alloc miss path.
func (r *refreshRegistry) Register(key api.Key, ri RequestInfo, varyHeader string, persistCycles int, policy *KeyPolicy) {
	saved := header.Map{}

	// Always store Accept-Encoding for content negotiation.
	if ae := ri.Header.Get(header.AcceptEncoding); ae != "" {
		saved.Set(header.AcceptEncoding, ae)
	}

	// CookieAll joins with the RFC 6265 §4.2 separator; GetAll's ", " would skew the reduction.
	if policy.hasCookieKeying() {
		if cv := ri.Header.CookieAll(); cv != "" {
			saved.Set(header.Cookie, cv)
		}
	}

	if varyHeader != "" {
		for _, h := range strings.Split(varyHeader, ",") {
			h = strings.TrimSpace(h)
			if h == "" || h == "*" {
				// Vary: * varies on the full request — store all headers (rare but correct).
				if h == "*" {
					saved = ri.Header.Clone()
				}
				continue
			}
			if v := ri.Header.Get(h); v != "" {
				saved.Set(h, v)
			}
		}
	}

	r.mu.Lock()
	r.entries[key] = &refreshEntry{
		url:           strings.Clone(ri.GetURI()),
		method:        strings.Clone(ri.GetMethod()),
		header:        saved,
		host:          strings.Clone(ri.GetHost()),
		tls:           ri.TLS,
		persistCycles: persistCycles,
	}
	r.mu.Unlock()
}

// Unregister removes a key from the registry.
func (r *refreshRegistry) Unregister(key api.Key) {
	r.mu.Lock()
	delete(r.entries, key)
	r.mu.Unlock()
}

// Lookup returns the request info for key, or nil if not found.
func (r *refreshRegistry) Lookup(key api.Key) *refreshEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.entries[key]
}

// Len returns the number of entries in the registry.
func (r *refreshRegistry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

// DecrementPersist consumes one persist cycle for key: true when the counter was positive (budget
// remained), false when unregistered or zero. The popularity gate uses it to outlive last access.
func (r *refreshRegistry) DecrementPersist(key api.Key) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[key]
	if !ok || entry.persistCycles <= 0 {
		return false
	}
	entry.persistCycles--
	return true
}
