package cache

import (
	"context"
	"sort"
	"strings"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/api"
)

// varyDriftInc is incremented once per detected Vary drift; wired to bouine_vary_drift_total.
type varyDriftInc = interface{ Inc() }

// varyFieldsEqual compares Vary unions as FIELD SETS, not byte strings: reordered or re-cased
// fields are the same surface; only a field appearing or disappearing is a change.
func varyFieldsEqual(a, b string) bool {
	if a == b {
		return true
	}
	fa := varyFieldSet(a)
	fb := varyFieldSet(b)
	if len(fa) != len(fb) {
		return false
	}
	sort.Strings(fa)
	sort.Strings(fb)
	for i := range fa {
		if fa[i] != fb[i] {
			return false
		}
	}
	return true
}

// varyFieldSet splits a Vary union into trimmed, lowercased fields.
func varyFieldSet(v string) []string {
	fields := make([]string, 0, strings.Count(v, ",")+1)
	for f := range strings.SplitSeq(v, ",") {
		fields = append(fields, strings.ToLower(strings.TrimSpace(f)))
	}
	return fields
}

// isDriftDeclarationSource reports whether a fresh response's status may declare Vary: 304 or
// cacheable 2xx only (ADR-0058) — never duress (would purge live variants per revalidation).
func isDriftDeclarationSource(status int) bool {
	return status == fasthttp.StatusNotModified || (status >= 200 && status < 300)
}

// detectVaryDrift purges the primary key and tracked variants (RFC 9111 §4.4) when a fresh 304/2xx
// response's Vary changes the stored field set (ADR-0058); revalidate paths only, never empty Vary.
func (h *Handler) detectVaryDrift(ctx context.Context, stale *api.Object, ri RequestInfo, statusCode int, freshVary string) {
	if stale == nil || stale.VaryValue == "" || !isDriftDeclarationSource(statusCode) || varyFieldsEqual(stale.VaryValue, freshVary) {
		return
	}
	primaryKey := BuildKey(ri, h.policy)
	_, _ = h.Purge(ctx, primaryKey)
	if h.VaryDriftInc != nil {
		h.VaryDriftInc.Inc()
	}
	if h.logger != nil {
		h.logger.Warn("vary drift: origin declaration changed since store, purging resolver and variants",
			"upstream_pool", h.logUpstreamPool(), "route", h.routeName,
			"key", primaryKey.Hex(),
			"stored_vary", stale.VaryValue,
			"fresh_vary", freshVary)
	}
}
