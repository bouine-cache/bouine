package cache

import "strings"

// uaBypass holds a route's compiled cache.bypass_on_user_agent patterns (issue #771, ADR-0055);
// nil means no patterns — both request-path gates are then a single nil check.
type uaBypass struct {
	globs []uaGlob
}

// uaGlob is one compiled pattern: literal runs between `*` wildcards, ASCII-lowercased at compile.
// `*` matches any byte run including `/` (path.Match's `*` would break `Bot/1.0` patterns).
type uaGlob struct {
	segs [][]byte
}

// compileUABypass compiles the validated pattern list; defensively skips empty and all-wildcard
// patterns (lone `*`, `**`) so a hand-built HandlerConfig can never become "bypass everything".
func compileUABypass(patterns []string) *uaBypass {
	if len(patterns) == 0 {
		return nil
	}
	globs := make([]uaGlob, 0, len(patterns))
	for _, p := range patterns {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		rawSegs := strings.Split(p, "*")
		onlyWildcards := true
		for _, seg := range rawSegs {
			if seg != "" {
				onlyWildcards = false
				break
			}
		}
		if onlyWildcards {
			continue
		}
		segs := make([][]byte, len(rawSegs))
		for i, seg := range rawSegs {
			// ASCII-fold, not ToLower: the subject folds likewise; non-ASCII stays byte-exact.
			b := []byte(seg)
			for j := range b {
				b[j] = foldASCII(b[j])
			}
			segs[i] = b
		}
		globs = append(globs, uaGlob{segs: segs})
	}
	if len(globs) == 0 {
		return nil
	}
	return &uaBypass{globs: globs}
}

// matchBytes reports whether the User-Agent (slow path: fasthttp Peek bytes) matches; zero allocs.
func (b *uaBypass) matchBytes(ua []byte) bool {
	for i := range b.globs {
		if uaGlobMatch(b.globs[i], ua) {
			return true
		}
	}
	return false
}

// matchString is matchBytes over the fast path's RawRequest.Header string; zero allocs.
func (b *uaBypass) matchString(ua string) bool {
	for i := range b.globs {
		if uaGlobMatch(b.globs[i], ua) {
			return true
		}
	}
	return false
}

// uaGlobMatch reports whether ua matches g — generic over []byte and string (no boxing, no alloc).
// An exact pattern (no `*`) must match the whole string; substring semantics need `*Pattern*`.
func uaGlobMatch[S []byte | ~string](g uaGlob, ua S) bool {
	n := len(g.segs)
	if n == 1 {
		return asciiEqualFold(ua, g.segs[0])
	}
	first, last := g.segs[0], g.segs[n-1]
	if len(ua) < len(first)+len(last) {
		return false
	}
	if !asciiEqualFold(ua[:len(first)], first) {
		return false
	}
	if !asciiEqualFold(ua[len(ua)-len(last):], last) {
		return false
	}
	rest := ua[len(first) : len(ua)-len(last)]
	for _, seg := range g.segs[1 : n-1] {
		idx := asciiIndex(rest, seg)
		if idx < 0 {
			return false
		}
		rest = rest[idx+len(seg):]
	}
	return true
}

// asciiEqualFold compares a with the compiled lowercased b ignoring ASCII case; bytes ≥ 0x80 exact.
func asciiEqualFold[S []byte | ~string](a S, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range b {
		if foldASCII(a[i]) != b[i] {
			return false
		}
	}
	return true
}

// asciiIndex finds sub in s ASCII-case-insensitively, or -1; naive scan, bounded (T37).
func asciiIndex[S []byte | ~string](s S, sub []byte) int {
outer:
	for i := 0; i+len(sub) <= len(s); i++ {
		for j := 0; j < len(sub); j++ {
			if foldASCII(s[i+j]) != sub[j] {
				continue outer
			}
		}
		return i
	}
	return -1
}
