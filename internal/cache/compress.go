package cache

import (
	"bytes"
	"io"
	"strings"
	"sync"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	brotli "github.com/molecule-man/go-brrr"
	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/pkg/header"
)

// Fill-path edge compression (docs/plans/edge-compression.md); the hit path never calls here.

// Compress flush interval: sync-flush every 128 KiB of input so the client still sees
// progressive delivery; ratio loss under ~5%, client-side batching bounded.
const compressFlushEvery = 128 * 1024

// Compression levels tuned for latency on ≤1 MiB bodies, not ratio — the fill already pays RTT.
const (
	// gzipLevel 5 balances speed (~15-20 ms/MiB) and ratio; BestSpeed is the fallback.
	gzipLevel = 5
	// brLevel 4: q11 is an order of magnitude slower — never acceptable on the fill path.
	brLevel = 4
)

// streamCompressor is a pooled streaming compressor for one coding; out (scratch) and buf
// (store) MUST be distinct buffers — buf==out would Reset the store copy to zero. Not concurrent.
type streamCompressor struct {
	// gz, zs, br hold the active encoder; exactly one is non-nil.
	gz *gzip.Writer
	zs *zstd.Encoder
	br *brotli.Writer
	// out is the encoder's output scratch buffer; drained into buf.
	out *bytes.Buffer
	// buf receives the drained bytes; never aliased with out.
	buf    *bytes.Buffer
	coding string
}

var (
	gzipCompressorPool = sync.Pool{New: func() any { return &streamCompressor{coding: "gzip"} }}
	zstdCompressorPool = sync.Pool{New: func() any { return &streamCompressor{coding: "zstd"} }}
	brCompressorPool   = sync.Pool{New: func() any { return &streamCompressor{coding: "br"} }}
)

// acquireCompressor returns a reset compressor for the coding, writing into out (scratch);
// storeBuf receives the drained bytes and must NOT equal out. nil for unknown codings.
func acquireCompressor(coding string, out, storeBuf *bytes.Buffer) *streamCompressor {
	var pool *sync.Pool
	switch coding {
	case "gzip":
		pool = &gzipCompressorPool
	case "zstd":
		pool = &zstdCompressorPool
	case "br":
		pool = &brCompressorPool
	default:
		return nil
	}
	sc := pool.Get().(*streamCompressor)
	sc.out = out
	sc.buf = storeBuf
	out.Reset()
	storeBuf.Reset()
	switch coding {
	case "gzip":
		if sc.gz == nil {
			w, err := gzip.NewWriterLevel(out, gzipLevel)
			if err != nil {
				pool.Put(sc)
				return nil
			}
			sc.gz = w
		} else {
			sc.gz.Reset(out)
		}
	case "zstd":
		if sc.zs == nil {
			// Concurrency 1: single-goroutine fill avoids the per-stream job-queue goroutines.
			e, err := zstd.NewWriter(out, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
			if err != nil {
				pool.Put(sc)
				return nil
			}
			sc.zs = e
		} else {
			sc.zs.Reset(out)
		}
	case "br":
		if sc.br == nil {
			w, err := brotli.NewWriter(out, brLevel)
			if err != nil {
				pool.Put(sc)
				return nil
			}
			sc.br = w
		} else {
			sc.br.Reset(out)
		}
	}
	return sc
}

// releaseCompressor returns sc to its pool; encoders close only via finish — no flush here.
func releaseCompressor(sc *streamCompressor) {
	sc.out = nil
	sc.buf = nil
	switch sc.coding {
	case "gzip":
		gzipCompressorPool.Put(sc)
	case "zstd":
		zstdCompressorPool.Put(sc)
	case "br":
		brCompressorPool.Put(sc)
	}
}

// write feeds p to the encoder.
func (sc *streamCompressor) write(p []byte) error {
	var err error
	switch sc.coding {
	case "gzip":
		_, err = sc.gz.Write(p)
	case "zstd":
		_, err = sc.zs.Write(p)
	case "br":
		_, err = sc.br.Write(p)
	}
	return err
}

// flush sync-flushes the encoder so buffered output reaches out now.
func (sc *streamCompressor) flush() error {
	switch sc.coding {
	case "gzip":
		return sc.gz.Flush()
	case "zstd":
		return sc.zs.Flush()
	case "br":
		return sc.br.Flush()
	}
	return nil
}

// close finalizes the stream (writes the trailer/checksum).
func (sc *streamCompressor) close() error {
	switch sc.coding {
	case "gzip":
		return sc.gz.Close()
	case "zstd":
		return sc.zs.Close()
	case "br":
		return sc.br.Close()
	}
	return nil
}

// compressBytes one-shot compresses src; ok=false when it expands (incompressible — the
// caller keeps identity). Buffered fill path and tests.
func compressBytes(coding string, src []byte) (dst []byte, ok bool) {
	var out, store bytes.Buffer
	sc := acquireCompressor(coding, &out, &store)
	if sc == nil {
		return nil, false
	}
	if err := sc.write(src); err != nil {
		releaseCompressor(sc)
		return nil, false
	}
	if err := sc.close(); err != nil {
		releaseCompressor(sc)
		return nil, false
	}
	// One-shot path writes straight into out; store stays unused (the pooled pair always exists).
	res := out.Bytes()
	releaseCompressor(sc)
	if len(res) >= len(src) {
		return nil, false
	}
	cp := make([]byte, len(res))
	copy(cp, res)
	return cp, true
}

// CompressionSpec is the wire shape of routes.*.cache.compression from the builder (mirrored
// so internal/cache stays free of config imports). Zero value = disabled.
//
//nolint:govet // fieldalignment: fields mirror the config-file order
type CompressionSpec struct {
	Enabled      bool
	Encodings    []string
	ContentTypes []string
	MinSize      int64
	MaxSize      int64
}

// compressionPolicy is the boot-compiled per-route compression config; nil when disabled (the
// common case — one nil check per fill). Matching is precompiled — no fill-path string parsing.
//
//nolint:govet // fieldalignment: pointer-heavy fields first
type compressionPolicy struct {
	// encodings: producible codings; empty = all supported (canonical bucket tokens).
	encodings map[string]bool
	// contentTypes: lowercased essences; "type/*" entries become ctWildcardPre prefixes.
	contentTypes  map[string]bool
	ctWildcardPre []string
	minSize       int64
	maxSize       int64
}

// newCompressionPolicy compiles cfg; returns nil when disabled.
func newCompressionPolicy(spec CompressionSpec) *compressionPolicy {
	if !spec.Enabled {
		return nil
	}
	encodings, minSize, maxSize, contentTypes := spec.Encodings, spec.MinSize, spec.MaxSize, spec.ContentTypes
	p := &compressionPolicy{
		encodings:    make(map[string]bool, len(encodings)),
		minSize:      minSize,
		maxSize:      maxSize,
		contentTypes: make(map[string]bool, len(contentTypes)),
	}
	if p.minSize <= 0 {
		p.minSize = 1024
	}
	if p.maxSize <= 0 {
		p.maxSize = 1 << 20
	}
	for _, e := range encodings {
		p.encodings[strings.ToLower(strings.TrimSpace(e))] = true
	}
	for _, ct := range contentTypes {
		essence := strings.ToLower(strings.TrimSpace(ct))
		if strings.HasSuffix(essence, "/*") {
			p.ctWildcardPre = append(p.ctWildcardPre, strings.TrimSuffix(essence, "*"))
			continue
		}
		p.contentTypes[essence] = true
	}
	return p
}

// allowsCoding reports whether the route may produce the canonical bucket token coding.
func (p *compressionPolicy) allowsCoding(coding string) bool {
	if len(p.encodings) == 0 {
		return coding == "br" || coding == "zstd" || coding == "gzip"
	}
	return p.encodings[coding]
}

// allowsContentType reports a compressible Content-Type essence (parameters cut at ';').
func (p *compressionPolicy) allowsContentType(contentType string) bool {
	essence, _, _ := strings.Cut(contentType, ";")
	essence = strings.ToLower(strings.TrimSpace(essence))
	if p.contentTypes[essence] {
		return true
	}
	for _, pre := range p.ctWildcardPre {
		if strings.HasPrefix(essence, pre) {
			return true
		}
	}
	return false
}

// fillCompressor is the fill-path tee: origin chunks pass through the encoder to the client
// and the store buffer, sync-flushed per compressFlushEvery. skipStore: the client already got
// valid compressed bytes; only the cache write is skipped (expansion / minSize / incomplete).
type fillCompressor struct {
	sc *streamCompressor
	// buf is the store buffer receiving the drained compressed bytes.
	buf *bytes.Buffer
	// out is the encoder's scratch buffer (sc.out == out, kept here so
	// the tee can return it to the pool without reaching through sc
	// after releaseCompressor nils sc.out).
	out        *bytes.Buffer
	sinceFlush int
	rawSeen    int64
	skipStore  bool
}

// writeChunk feeds one origin chunk to the encoder, draining to client (w) and store (buf).
func (fc *fillCompressor) writeChunk(w io.Writer, p []byte) error {
	fc.rawSeen += int64(len(p))
	if err := fc.sc.write(p); err != nil {
		return err
	}
	fc.sinceFlush += len(p)
	if fc.sinceFlush >= compressFlushEvery {
		if err := fc.drain(w); err != nil {
			return err
		}
		if err := fc.sc.flush(); err != nil {
			return err
		}
		fc.sinceFlush = 0
		return fc.drain(w)
	}
	return fc.drain(w)
}

// drain copies emitted bytes to w and buf, then resets sc.out; w may be unflushed bufio.Writer.
func (fc *fillCompressor) drain(w io.Writer) error {
	out := fc.sc.out
	if out.Len() == 0 {
		return nil
	}
	chunk := out.Bytes()
	if _, err := w.Write(chunk); err != nil {
		return err
	}
	if _, err := fc.buf.Write(chunk); err != nil {
		return err
	}
	out.Reset()
	return nil
}

// finish closes the encoder, drains, and returns the compressed length.
func (fc *fillCompressor) finish(w io.Writer) (int, error) {
	if err := fc.sc.close(); err != nil {
		return 0, err
	}
	if err := fc.drain(w); err != nil {
		return 0, err
	}
	return fc.buf.Len(), nil
}

// finalizeTeeFill closes the compressor and decides storage: stamps Content-Encoding (drops
// stale Content-Length) only when the body completed, met minSize, shrank, and stayed under caps;
// else skipStore — the client already received valid compressed bytes. Pool released either way.
func (fc *fillCompressor) finalizeTeeFill(
	w io.Writer,
	resMap *header.Map,
	bodyComplete, cacheExceeded bool,
	totalBytes int64,
	minSize, maxSize int64,
) {
	compressed, cerr := fc.finish(w)
	switch {
	case cerr != nil:
		fc.skipStore = true
	case !bodyComplete:
		fc.skipStore = true
	case totalBytes < minSize:
		fc.skipStore = true
	case maxSize > 0 && totalBytes > maxSize:
		fc.skipStore = true
	case compressed >= int(totalBytes):
		fc.skipStore = true
	case cacheExceeded:
		fc.skipStore = true
	default:
		resMap.Set(header.ContentEncoding, fc.sc.coding)
		resMap.Del(header.ContentLength)
	}
	releaseCompressor(fc.sc)
	fc.sc = nil
}

// stampAEDependentVary adds Accept-Encoding to Vary on both the stored map (variant key) and
// the client-facing header (downstream); idempotent, called pre-variant-key (ADR-0075; RFC 9111
// §4.1, RFC 9110 §12.5.5).
func stampAEDependentVary(resMap *header.Map, dst *fasthttp.ResponseHeader) {
	const field = "accept-encoding"
	joined := resMap.GetAll(header.Vary)
	if joined != "" {
		for f := range strings.SplitSeq(joined, ",") {
			if strings.EqualFold(strings.TrimSpace(f), field) {
				// Already varies; CopyToFastHTTP copied any origin-sent field to dst.
				return
			}
		}
		resMap.Set(header.Vary, joined+", Accept-Encoding")
	} else {
		resMap.Set(header.Vary, "Accept-Encoding")
	}
	if dst != nil {
		dst.SetCanonical(header.S2b(header.Vary), header.S2b("Accept-Encoding"))
	}
}
