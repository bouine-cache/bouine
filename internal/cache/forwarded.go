// forwarded.go: client-identity injection (request.forwarded, #769) on origin-bound requests only —
// never the hit path or key (T06); XFF appends the peer, Proto/Host SET (T04), Via (§7.6.3).

package cache

import (
	"net"
	"strings"

	"github.com/bouine-cache/bouine/pkg/header"

	"github.com/valyala/fasthttp"
)

// forwardedMaxHeaderBytes is the per-header budget for injected XFF/Via chains (T37, ≤ 8 KiB); a
// backstop against a single ~8 KiB "entry" riding through at cap × 8 KiB.
const forwardedMaxHeaderBytes = 8 << 10

// defaultForwardedMaxAppend mirrors config.DefaultForwardedMaxAppend — change both.
const defaultForwardedMaxAppend = 5

// viaEntry: bouine's Via append (RFC 9110 §7.6.3); loop detection uses Bouine-Hop, not Via.
const viaEntry = "1.1 bouine"

// ForwardedPolicy is the compiled request.forwarded directive; zero value disables. Unstable.
type ForwardedPolicy struct {
	// ClientIP appends the immediate peer address to X-Forwarded-For.
	ClientIP bool
	// Proto sets X-Forwarded-Proto from the receiving listener.
	Proto bool
	// Host sets X-Forwarded-Host to the received Host header.
	Host bool
	// Via appends "1.1 bouine" to Via (RFC 9110 §7.6.3).
	Via bool
	// MaxAppend caps the XFF/Via chain; never 0 when any flag is set (caller applies the default).
	MaxAppend int
}

// Enabled reports whether any forwarded header is configured; a method so the check cannot drift.
func (p ForwardedPolicy) Enabled() bool {
	return p.ClientIP || p.Proto || p.Host || p.Via
}

// Pre-materialized X-Forwarded-Proto values; []byte avoids string→[]byte per hot call.
var (
	protoHTTP  = []byte("http")
	protoHTTPS = []byte("https")
)

// applyForwardedCtx injects client-identity headers onto an origin-bound request from a live ctx;
// miss/bypass/revalidate/stream paths only, never the hit path. No-op without request.forwarded.
func (h *Handler) applyForwardedCtx(dst *fasthttp.RequestHeader, ctx *fasthttp.RequestCtx) {
	if !h.forwarded.Enabled() {
		return
	}
	if h.forwarded.ClientIP {
		appendForwardedValue(dst, header.XForwardedFor, peerIP(ctx.RemoteAddr()), h.forwarded.MaxAppend)
	}
	if h.forwarded.Proto {
		v := protoHTTP
		if ctx.IsTLS() {
			v = protoHTTPS
		}
		dst.SetCanonical(header.S2b(header.XForwardedProto), v)
	}
	if h.forwarded.Host {
		dst.SetCanonical(header.S2b(header.XForwardedHost), ctx.Host())
	}
	if h.forwarded.Via {
		appendForwardedValue(dst, header.Via, viaEntry, h.forwarded.MaxAppend)
	}
}

// applyForwardedInfo injects identity headers onto a request rebuilt from stored RequestInfo
// fetches). XFF never appended — no live peer, replay would misattribute; Via still appended.
func (h *Handler) applyForwardedInfo(dst *fasthttp.RequestHeader, ri RequestInfo) {
	if !h.forwarded.Enabled() {
		return
	}
	if h.forwarded.Proto {
		v := "http"
		if ri.TLS {
			v = "https"
		}
		dst.Set(header.XForwardedProto, v)
	}
	if h.forwarded.Host {
		dst.Set(header.XForwardedHost, ri.GetHost())
	}
	if h.forwarded.Via {
		appendForwardedValue(dst, header.Via, viaEntry, h.forwarded.MaxAppend)
	}
}

// appendForwardedValue appends addend to the chain: ≤ maxAppend entries (rightmost kept — XFF trust
// direction), ≤ forwardedMaxHeaderBytes (oldest dropped; ours kept). Verbatim, never parsed (T04).
func appendForwardedValue(dst *fasthttp.RequestHeader, name, addend string, maxAppend int) {
	entries := make([]string, 0, maxAppend)
	for _, line := range dst.PeekAll(name) {
		for _, entry := range strings.Split(string(line), ",") {
			if entry = strings.TrimSpace(entry); entry != "" {
				entries = append(entries, entry)
			}
		}
	}
	keep := maxAppend - 1
	if keep < 0 {
		keep = 0
	}
	if len(entries) > keep {
		entries = entries[len(entries)-keep:]
	}
	entries = append(entries, addend)

	total := len(addend)
	for _, entry := range entries {
		total += len(entry) + 2
	}
	for total > forwardedMaxHeaderBytes && len(entries) > 1 {
		total -= len(entries[0]) + 2
		entries = entries[1:]
	}
	dst.Set(name, strings.Join(entries, ", "))
}

// peerIP extracts the peer's address, dropping the port: XFF carries addresses, not ports.
func peerIP(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	if tcp, ok := addr.(*net.TCPAddr); ok && tcp.IP != nil {
		return tcp.IP.String()
	}
	if host, _, err := net.SplitHostPort(addr.String()); err == nil {
		return host
	}
	return addr.String()
}
