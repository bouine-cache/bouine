package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/bouine-cache/bouine/pkg/api"
	"github.com/bouine-cache/bouine/pkg/header"
)

// objCodecVersion is the warm-tier object encoding version, the first byte of every blob (legacy
// JSON blobs start with '{' and never collide). v7: PairedKey (ADR-0068); v6: transient (ADR-0053).
const objCodecVersion byte = 7

// objCodecVersionV6: still accepted (rolling deploys); v5 layout plus the transient block.
const objCodecVersionV6 byte = 6

// objCodecVersionV5: still accepted (rolling deploys); v4 layout plus KeepGrace/Pool stamps.
const objCodecVersionV5 byte = 5

// objCodecVersionV4: still accepted so pre-grace-stamp warm blobs survive an upgrade.
const objCodecVersionV4 byte = 4

// objCodecVersionV3: still accepted; blobs decode with an empty VaryValue (re-derived on load).
const objCodecVersionV3 byte = 3

// objFlagsV6 packs the transient boolean flags into one wire byte (ADR-0053); bits 7-5 reserved 0.
const (
	objFlagHasDate           byte = 1 << 0
	objFlagRespNoCache       byte = 1 << 1
	objFlagRespMustRevalid   byte = 1 << 2
	objFlagHasConnectionList byte = 1 << 3
	objFlagHasNoCacheFields  byte = 1 << 4
)

// errCorrupt marks a malformed blob: TieredStore.Get durably evicts it (tombstone + WAL delete)
// and returns a clean miss; warm-tier CRC/segment errors still propagate as hard errors.
var errCorrupt = errors.New("storage: corrupt object blob")

// EncodeObject serialises an Object into the compact binary form shared by the warm tier and the
// peer-fetch wire (issue #187); body last, length-prefixed, so the decoder aliases it. Stable.
func EncodeObject(obj *api.Object) []byte {
	return encodeObject(obj)
}

// EncodeObjectInto appends the encoding to buf for caller-side buffer reuse. Stable.
func EncodeObjectInto(obj *api.Object, buf []byte) []byte {
	return encodeObjectInto(obj, buf)
}

// DecodeObject decodes a blob; the returned Body aliases blob (no copy) so it must stay immutable.
// Transient CacheControl/OriginAge are left zero for the caller to re-derive. Stable.
func DecodeObject(blob []byte) (*api.Object, error) {
	return decodeObject(blob)
}

// encodeObject serialises an Object for the warm tier (replaces json.Marshal's base64 body and
// reflection cost). Body last and length-prefixed so decodeObject aliases it without a copy.
func encodeObject(obj *api.Object) []byte {
	return encodeObjectInto(obj, make([]byte, 0, len(obj.Body)+256))
}

func encodeObjectInto(obj *api.Object, buf []byte) []byte {
	buf = append(buf, objCodecVersion)
	buf = append(buf, obj.Key[:]...)
	buf = appendString(buf, obj.VaryKey)
	buf = appendString(buf, obj.VaryValue)
	buf = binary.AppendUvarint(buf, uint64(obj.StatusCode)) //nolint:gosec // HTTP status is small and non-negative
	buf = binary.AppendVarint(buf, int64(obj.TTL))
	buf = binary.AppendVarint(buf, int64(obj.StaleWhileRevalidate))
	buf = binary.AppendVarint(buf, int64(obj.StaleIfError))
	buf = appendTime(buf, obj.StoredAt)
	buf = appendTime(buf, obj.LastModified)
	// Atomic load pairs with hot.Get's locked increment — this encoder runs outside the lock (#218).
	buf = binary.AppendUvarint(buf, atomic.LoadUint64(&obj.Hits))
	buf = appendString(buf, obj.ETag)
	// Grace stamps (ADR-0051, v5): KeepGrace flag then Pool name; always written for stable position.
	if obj.KeepGrace {
		buf = append(buf, 1)
	} else {
		buf = append(buf, 0)
	}
	buf = appendString(buf, obj.Pool)

	// Transient block (ADR-0053, v6): the header map cannot re-derive these (fill-time merge and
	// CDN-Cache-Control precedence, RFC 9213); carrying them also keeps decode O(1) per blob.
	buf = appendString(buf, obj.CacheControl)
	buf = binary.AppendVarint(buf, int64(obj.OriginAge))
	var flags byte
	if obj.HasDate {
		flags |= objFlagHasDate
	}
	if obj.RespNoCache {
		flags |= objFlagRespNoCache
	}
	if obj.RespMustRevalidate {
		flags |= objFlagRespMustRevalid
	}
	if obj.HasConnectionList {
		flags |= objFlagHasConnectionList
	}
	if obj.HasNoCacheFields {
		flags |= objFlagHasNoCacheFields
	}
	buf = append(buf, flags)

	// PairedKey (v7, ADR-0068): fixed 16 bytes, zero when absent; always written for stable position.
	buf = append(buf, obj.PairedKey[:]...)

	// Header map: count, then (key, value) per entry.
	buf = binary.AppendUvarint(buf, uint64(obj.Header.Len())) //nolint:gosec // Len() returns int len of a slice, always non-negative and bounded by memory
	obj.Header.Range(func(k, v string) bool {
		buf = appendString(buf, k)
		buf = appendString(buf, v)
		return true
	})

	// Surrogate keys.
	buf = binary.AppendUvarint(buf, uint64(len(obj.SurrogateKeys)))
	for _, sk := range obj.SurrogateKeys {
		buf = appendString(buf, sk)
	}

	// Body last: length-prefixed raw bytes.
	buf = binary.AppendUvarint(buf, uint64(len(obj.Body)))
	buf = append(buf, obj.Body...)
	return buf
}

// decodeObject is the inverse of encodeObject; the returned Body aliases blob (no copy, treat as
// immutable). Transient CacheControl/OriginAge stay zero for the caller to re-derive.
func decodeObject(blob []byte) (*api.Object, error) {
	r := objReader{b: blob}

	ver := r.byte()
	if r.err != nil {
		return nil, r.err
	}
	// Version compat: v4 added VaryValue (v3 decodes empty, re-derived on load); v5 the grace
	// stamps — older blobs get KeepGrace=false, Pool="" (ADR-0051); v6 the transient block,
	// backfilled below for older blobs (ADR-0053); v7 PairedKey — older blobs get zero, a legacy
	// resolver that may still carry its own body (ADR-0068).
	if ver != objCodecVersion && ver != objCodecVersionV6 && ver != objCodecVersionV5 && ver != objCodecVersionV4 && ver != objCodecVersionV3 {
		return nil, fmt.Errorf("storage: unknown object codec version %d", ver)
	}

	obj := &api.Object{}
	copy(obj.Key[:], r.bytes(16))
	obj.VaryKey = r.str()
	if ver >= objCodecVersionV4 {
		obj.VaryValue = r.str()
	}
	obj.StatusCode = int(r.uvarint()) //nolint:gosec // bounded by encoder
	obj.TTL = time.Duration(r.varint())
	obj.StaleWhileRevalidate = time.Duration(r.varint())
	obj.StaleIfError = time.Duration(r.varint())
	obj.StoredAt = r.time()
	obj.LastModified = r.time()
	obj.Hits = r.uvarint()
	obj.ETag = r.str()
	if ver >= objCodecVersionV5 {
		obj.KeepGrace = r.byte() == 1
		obj.Pool = r.str()
	}
	if ver >= objCodecVersionV6 {
		obj.CacheControl = r.str()
		obj.OriginAge = time.Duration(r.varint())
		flags := r.byte()
		obj.HasDate = flags&objFlagHasDate != 0
		obj.RespNoCache = flags&objFlagRespNoCache != 0
		obj.RespMustRevalidate = flags&objFlagRespMustRevalid != 0
		obj.HasConnectionList = flags&objFlagHasConnectionList != 0
		obj.HasNoCacheFields = flags&objFlagHasNoCacheFields != 0
	}
	if ver >= objCodecVersion {
		copy(obj.PairedKey[:], r.bytes(16))
	}

	obj.Header = decodeHeaderMap(&r, r.count())

	// Pre-v6 blobs carry no flags byte: backfill via the header map so the fast path does not
	// synthesize a duplicate Date and the RFC 9111 §5.2.2 gate is restored.
	if ver < objCodecVersionV6 {
		backfillPreV6Flags(obj)
	}

	if nsk := r.count(); nsk > 0 {
		sks := make([]string, 0, min(nsk, 16))
		for range nsk {
			sks = append(sks, r.str())
		}
		obj.SurrogateKeys = sks
	}

	blen := r.uvarint()
	body := r.bytes(int(blen)) //nolint:gosec // bounds-checked in bytes()
	if r.err != nil {
		return nil, r.err
	}
	obj.Body = body
	obj.BodySize = int64(len(body))

	return obj, nil
}

// appendString writes a uvarint length prefix followed by the raw bytes.
func appendString(buf []byte, s string) []byte {
	buf = binary.AppendUvarint(buf, uint64(len(s)))
	return append(buf, s...)
}

// decodeHeaderMap reads nh (key, value) pairs into a sorted header.Map; zero count yields empty.
func decodeHeaderMap(r *objReader, nh int) header.Map {
	if nh <= 0 {
		return header.Map{}
	}
	hm := header.NewMap(min(nh, 32))
	for range nh {
		k := r.str()
		v := r.str()
		hm.AppendEntry(k, v)
	}
	hm.SortEntries()
	return hm
}

// backfillPreV6Flags re-derives the v6 transient flags (ADR-0053) for older-build blobs: HasDate
// from the header map, gate flags from Cache-Control (RFC 9111 §5.2.2) — field-list no-cache sets neither flag.
func backfillPreV6Flags(obj *api.Object) {
	obj.HasDate = obj.Header.Has(header.Date)
	cc := obj.Header.GetAll(header.CacheControl)
	if cc == "" {
		return
	}
	parsed := header.ParseCacheControl(cc)
	obj.RespNoCache = parsed.NoCache
	obj.RespMustRevalidate = parsed.MustRevalidate || parsed.ProxyRevalidate
	obj.HasNoCacheFields = parsed.NoCacheFields != ""
}

// appendTime writes a presence flag then varint UnixNano; the flag preserves IsZero() across
// the round trip (zero time has no meaningful nanos).
func appendTime(buf []byte, t time.Time) []byte {
	if t.IsZero() {
		return append(buf, 0)
	}
	buf = append(buf, 1)
	return binary.AppendVarint(buf, t.UnixNano())
}

// objReader is a cursor over an encoded blob; once err is set every read is a no-op, so callers
// decode optimistically and check err once at the end.
type objReader struct {
	err error
	b   []byte
	pos int
}

func (r *objReader) byte() byte {
	b := r.bytes(1)
	if r.err != nil {
		return 0
	}
	return b[0]
}

func (r *objReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b[r.pos:])
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.pos += n
	return v
}

func (r *objReader) varint() int64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Varint(r.b[r.pos:])
	if n <= 0 {
		r.err = errCorrupt
		return 0
	}
	r.pos += n
	return v
}

// bytes returns the next n bytes as a sub-slice of the blob (no copy).
func (r *objReader) bytes(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || n > len(r.b)-r.pos {
		r.err = errCorrupt
		return nil
	}
	out := r.b[r.pos : r.pos+n]
	r.pos += n
	return out
}

func (r *objReader) str() string {
	n := r.uvarint()
	if r.err != nil {
		return ""
	}
	return string(r.bytes(int(n))) //nolint:gosec // bounds-checked in bytes()
}

func (r *objReader) time() time.Time {
	present := r.byte()
	if r.err != nil || present == 0 {
		return time.Time{}
	}
	// Reconstruct in UTC: only the instant matters for freshness math.
	return time.Unix(0, r.varint()).UTC()
}

// count reads a uvarint element count and rejects values larger than the bytes remaining — every
// element consumes at least one byte, bounding allocations against corrupt blobs.
func (r *objReader) count() int {
	v := r.uvarint()
	if r.err != nil {
		return 0
	}
	if v > uint64(len(r.b)-r.pos) { //nolint:gosec // pos <= len(b) invariant: difference is non-negative
		r.err = errCorrupt
		return 0
	}
	return int(v) //nolint:gosec // bounded above by remaining length
}
