package cdn

import (
	"context"

	"github.com/bouine-cache/bouine/pkg/api"
)

// Op is the bouine operation behind an invalidation. It labels metrics and logs.
//
// Unstable.
type Op uint8

const (
	// OpPurge is the purge of one URL.
	OpPurge Op = iota
	// OpBan is a ban by surrogate key, by path, by host or by several of them.
	OpBan
	// OpRefresh is the soft purge of one URL.
	OpRefresh
	// OpRefreshSurrogate is the soft purge of every object carrying a surrogate key.
	OpRefreshSurrogate
	// OpWrite is the invalidation that follows an unsafe-method request (RFC 9111 §4.4).
	OpWrite
)

// String returns the label of the operation.
func (op Op) String() string {
	switch op {
	case OpPurge:
		return "purge"
	case OpBan:
		return "ban"
	case OpRefresh:
		return "refresh"
	case OpRefreshSurrogate:
		return "refresh_surrogate"
	case OpWrite:
		return "write"
	default:
		return "unknown"
	}
}

// Event is one bouine invalidation to forward to a CDN. It travels by value through the
// Target interface on the path of every data-plane write, so the ban expression is a pointer:
// it is set for the rare ban and surrogate refresh events only.
//
// Unstable.
type Event struct {
	// Ban is set for OpBan, and for OpRefreshSurrogate with its SurrogateKey.
	Ban *api.BanExpr
	// URL is set for OpPurge, OpRefresh and OpWrite.
	URL string
	Op  Op
}

// Item is one value a provider purges through the batch class Kind.
//
// Unstable.
type Item struct {
	Value string
	Kind  Kind
}

// Plan is what a Target makes of an Event: Count requests, the first one by value and the
// others in More, and the Skip for what the event could not express. Plans are built with
// One, None and Many, which keep the numbers consistent. A plan travels by value through the
// Target interface on the path of every data-plane write, so it stays small: the skip is a
// pointer, set only when something was skipped.
//
// Unstable.
type Plan struct {
	Skip  *Skip
	More  []Item
	First Item
	Count int
}

// One is the plan of an event that becomes one request. It allocates nothing.
func One(item Item) Plan {
	return Plan{First: item, Count: 1}
}

// None is the plan of an event that becomes no request; skip says why, when there is a why.
func None(skip Skip) Plan {
	if skip.Reason == "" {
		return Plan{}
	}
	return Plan{Skip: &skip}
}

// Many is the plan of an event that becomes several requests, in the order they are listed.
func Many(items []Item, skip Skip) Plan {
	plan := Plan{Count: len(items)}
	if skip.Reason != "" {
		plan.Skip = &skip
	}
	if len(items) > 0 {
		plan.First = items[0]
		plan.More = items[1:]
	}
	return plan
}

// Skip explains the part of an Event a provider could not express.
//
// Unstable.
type Skip struct {
	// Reason is a bounded label that names the cause; it becomes a metric label value.
	Reason string
	// Detail says which input caused the skip. It may hold an operator-supplied pattern and
	// never becomes a label.
	Detail string
	// Recurring marks a skip repeated by every event of its kind, such as an operation the
	// provider's API cannot express: it is logged once and counted afterwards.
	Recurring bool
}

// KindSpec describes one batch class of a provider.
//
// Unstable.
type KindSpec struct {
	// Name labels the class in metrics and logs.
	Name string
	// ExternalName is the kind the external propagate API uses for this class, when it can
	// address it; empty otherwise.
	ExternalName string
	// MaxPerCall is the largest number of items the provider's API accepts in one call; 0 when
	// the provider splits the calls itself.
	MaxPerCall int
	// FlushOp labels the calls made for this class.
	FlushOp Op
}

// Target is a CDN provider: it maps bouine invalidations onto its purge API and sends them.
//
// Unstable.
type Target interface {
	// Name identifies the provider in the metrics, the logs and the status; it is the key of
	// its configuration block.
	Name() string
	// Scope is the identifier of what the provider purges, such as a zone or a service. It is
	// not a secret.
	Scope() string
	// TokenCount is the number of API tokens the provider holds.
	TokenCount() int
	// Kinds lists the batch classes. A Kind is the index of its entry in this table, which
	// stays the same for the life of the target.
	// Kinds names the purge classes of the provider. A pipeline forwards at most sixteen of
	// them; the rest is logged and ignored.
	Kinds() []KindSpec
	// Plan maps an event to the requests it becomes at the provider. It allocates nothing
	// when the event maps to at most one request, which is every purge, refresh and write.
	// Plans are built with One, None and Many.
	Plan(ev Event) Plan
	// Flush sends items of one kind and returns those it did not deliver, with the error
	// that explains why. An error returned without a failed value means no item was delivered.
	Flush(ctx context.Context, kind Kind, items []string) (failed []string, err error)
	// Classify names the kind of a delivery error, for metrics and logs.
	Classify(err error) string
}

// Sentinel errors of calls the pipeline refused before reaching the provider.
var errCircuitOpen = errorString("cdn: circuit breaker open")

type errorString string

func (e errorString) Error() string { return string(e) }

// Status labels of purge calls.
const (
	statusOK          = "ok"
	statusCircuitOpen = "circuit_open"
	statusShutDown    = "shut_down"
	// statusBatchFull counts an item a batch refused because it holds as many items as it may.
	statusBatchFull = "batch_full"
)

// Skip reason of an external request a provider cannot purge by.
const skipUnsupportedKind = "unsupported_kind"
