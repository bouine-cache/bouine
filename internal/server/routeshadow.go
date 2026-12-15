package server

import (
	"fmt"
	"strings"
)

// ShadowedRoutes returns the current table's shadow-detection findings: one
// message per route fully shadowed by an earlier one, so it can never be
// selected (first-match precedence; the ADR-0047 traffic-class pattern
// applied to routes by issue #772). Findings live in the immutable snapshot
// and are recomputed on every reload swap (issue #951); the slice is nil or
// non-empty. Boot proceeds regardless — the caller surfaces, not fails.
func (rt *Router) ShadowedRoutes() []string {
	if t := rt.table.Load(); t != nil {
		return t.shadows
	}
	return nil
}

// shadowedByEarlier reports the first earlier route fully covering e's match
// predicate on every dimension (host, path, methods) — e is dead config
// under first-match precedence.
func shadowedByEarlier(table *routeTable, e *routeEntry) (string, bool) {
	for i := range table.routes {
		earlier := &table.routes[i]
		if routeShadowsRoute(earlier, e) {
			return fmt.Sprintf(
				"route %q can never match: fully shadowed by earlier route %q (declaration order is precedence)",
				e.label, earlier.label), true
		}
	}
	return "", false
}

// routeShadowsRoute reports whether every request matching later also matches
// earlier, making later unreachable. Conservative by design: undecidable
// pairs (a regex against a different predicate) report false — silence is
// safe, a false finding sends operators chasing a ghost.
func routeShadowsRoute(earlier, later *routeEntry) bool {
	return hostCovers(earlier.hostPat, later.hostPat) &&
		pathCovers(earlier, later) &&
		methodsCovers(earlier.methods, later.methods)
}

// hostCovers reports whether every host matching b also matches a; an
// absent host constraint matches every host, and a constrained a can never
// cover an unconstrained b.
func hostCovers(a, b trafficPattern) bool {
	if a.match == "" && a.kind == patternExact {
		return true
	}
	if b.match == "" && b.kind == patternExact {
		return false
	}
	// Route hosts only ever compile to exact or suffix kinds, so this reuses
	// patternShadows verbatim: exact covers the identical exact; a suffix
	// covers an exact host extending it and a narrower suffix extending it.
	return patternShadows(a, b)
}

// pathCovers reports whether every path matching later also matches earlier.
// Decidable pairs only: absent covers anything; prefix-extends-prefix is
// HasPrefix; byte-identical regexes match identical sets. Any other regex
// pair is undecidable and reports false.
func pathCovers(earlier, later *routeEntry) bool {
	if earlier.pathPrefix == "" && earlier.pathRe == nil {
		return true
	}
	if later.pathPrefix == "" && later.pathRe == nil {
		return false
	}
	if earlier.pathRe == nil && later.pathRe == nil {
		return strings.HasPrefix(later.pathPrefix, earlier.pathPrefix)
	}
	return earlier.pathRe != nil && later.pathRe != nil && earlier.pathRaw == later.pathRaw
}

// methodsCovers reports whether every method matching b also matches a; nil
// matches all methods, so nil a covers anything and a restricted a cannot
// cover an unrestricted b.
func methodsCovers(a, b map[string]bool) bool {
	if a == nil {
		return true
	}
	if b == nil {
		return false
	}
	for m := range b {
		if !a[m] {
			return false
		}
	}
	return true
}
