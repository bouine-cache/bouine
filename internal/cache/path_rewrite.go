package cache

import (
	"bytes"
	"regexp"

	"github.com/valyala/fasthttp"
)

// maxRewriteOutputBytes caps the rewritten URI: a $1$1$1 template against a long path is quadratic,
// and past the bound the rewrite is skipped. Guard, not a normal cost.
const maxRewriteOutputBytes = 16 * 1024

// PathRewrite rewrites the origin-bound request path with a pre-compiled RE2 pattern and template —
// the regex sibling of StripRequestURI: keys, bans, purges, and client surfaces keep the original.
type PathRewrite struct {
	pattern string // raw pattern, for String()
	re      *regexp.Regexp
	replace []byte // replacement template ([]byte for Expand)
}

// NewPathRewrite compiles the pattern; config already validated it, so a compile error panics.
func NewPathRewrite(pattern, replace string) *PathRewrite {
	return &PathRewrite{
		re:      regexp.MustCompile(pattern),
		replace: []byte(replace),
		pattern: pattern,
	}
}

// RewriteURI rewrites the path of uri (path[?query]); no match, a relative result, or oversized
// output returns uri unchanged. The result may alias uri — callers must not mutate it in place.
func (p *PathRewrite) RewriteURI(uri []byte) []byte {
	q := bytes.IndexByte(uri, '?')
	var path, query []byte
	if q >= 0 {
		path, query = uri[:q], uri[q:]
	} else {
		path = uri
	}
	loc := p.re.FindSubmatchIndex(path)
	if loc == nil {
		return uri
	}
	// Expand substitutes only the matched span; rebuild prefix+expansion+suffix (nginx break).
	dst := make([]byte, 0, len(path)+len(p.replace))
	dst = append(dst, path[:loc[0]]...)
	dst = p.re.Expand(dst, p.replace, path, loc)
	dst = append(dst, path[loc[1]:]...)
	if len(dst) == 0 || dst[0] != '/' {
		return uri
	}
	if len(dst)+len(query) > maxRewriteOutputBytes {
		return uri
	}
	if len(query) > 0 {
		dst = append(dst, query...)
	}
	return dst
}

// Apply rewrites the origin-bound request URI in place; no-op when nothing applies.
func (p *PathRewrite) Apply(req *fasthttp.Request) {
	rewritten := p.RewriteURI(req.RequestURI())
	if !bytes.Equal(rewritten, req.RequestURI()) {
		req.SetRequestURIBytes(rewritten)
	}
}

// String renders the rewrite for logs and the dashboard ("pattern -> template").
func (p *PathRewrite) String() string {
	return p.pattern + " -> " + string(p.replace)
}
