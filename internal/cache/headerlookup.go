package cache

import (
	"strings"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/header"
)

// headerLookup is a uniform read interface over a header.Map or a *fasthttp.ResponseHeader.
type headerLookup struct {
	fastHdr *fasthttp.ResponseHeader
	hdr     header.Map
}

func fromHeaderMap(h header.Map) headerLookup {
	return headerLookup{hdr: h}
}

// fromFastHTTPHeader backs the lookup with a live *fasthttp.ResponseHeader for bulk CopyToFastHTTP;
// ToMap() defers the FromFastHTTP conversion. The header is LIVE — never mutate it here.
func fromFastHTTPHeader(h *fasthttp.ResponseHeader) headerLookup {
	return headerLookup{fastHdr: h}
}

func (h headerLookup) Get(key string) string {
	if h.fastHdr != nil {
		v := h.fastHdr.Peek(key)
		if len(v) == 0 {
			return ""
		}
		return string(v)
	}
	return h.hdr.Get(key)
}

func (h headerLookup) GetAll(key string) string {
	if h.fastHdr != nil {
		values := h.fastHdr.PeekAll(key)
		if len(values) == 0 {
			return ""
		}
		if len(values) == 1 {
			return string(values[0])
		}
		total := 2 * (len(values) - 1)
		for _, v := range values {
			total += len(v)
		}
		var sb strings.Builder
		sb.Grow(total)
		for i, v := range values {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.Write(v)
		}
		return sb.String()
	}
	return h.hdr.GetAll(key)
}

func (h headerLookup) Has(key string) bool {
	if h.fastHdr != nil {
		return h.fastHdr.Peek(key) != nil
	}
	return h.hdr.Has(key)
}

func (h headerLookup) VisitAll(fn func(key, value string)) {
	if h.fastHdr != nil {
		for k, v := range h.fastHdr.All() {
			fn(string(k), string(v))
		}
		return
	}
	h.hdr.Range(func(key, value string) bool {
		fn(key, value)
		return true
	})
}

func (h headerLookup) ToMap() header.Map {
	if h.fastHdr != nil {
		return header.FromFastHTTP(h.fastHdr)
	}
	return h.hdr
}

// ownedClone returns a lookup over a private copy of the header.Map: singleflight callers share one
// fetchResult and mutate the Map (buildObject adds attribution), so each must own a detached copy.
func (h headerLookup) ownedClone() headerLookup {
	if h.fastHdr != nil {
		return headerLookup{hdr: header.FromFastHTTP(h.fastHdr)}
	}
	return headerLookup{hdr: h.hdr.Clone()}
}

// CopyToFastHTTP copies all headers to dst: bulk CopyTo from fasthttp, else WriteToFastHTTP.
func (h headerLookup) CopyToFastHTTP(dst *fasthttp.ResponseHeader) {
	if h.fastHdr != nil {
		h.fastHdr.CopyTo(dst)
		return
	}
	h.hdr.WriteToFastHTTP(dst)
}
