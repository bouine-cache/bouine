package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestRawRequest_CookieValue pins the RFC 6265 §4.2 join: every Cookie
// line's value joined with "; ", skipping empty values.
func TestRawRequest_CookieValue(t *testing.T) {
	t.Parallel()
	req := &RawRequest{
		Headers: [MaxRawHeaders]RawHeader{
			{Key: "Cookie", Value: "a=1"},
			{Key: "Cookie", Value: "b=2; c=3"},
			{Key: "cookie", Value: "d=4"},
			{Key: "Cookie", Value: ""},
			{Key: "Host", Value: "example.com"},
		},
		NHeaders: 5,
	}
	assert.Equal(t, "a=1; b=2; c=3; d=4", req.CookieValue())

	empty := &RawRequest{}
	assert.Equal(t, "", empty.CookieValue())
}

// TestRawRequest_RecomputeScanFlags pins the hand-built-RawRequest path:
// the fused scan's rules (Host seen, duplicate CL saturates, last
// Cache-Control wins, disqualify composite) must be reproduced exactly.
func TestRawRequest_RecomputeScanFlags(t *testing.T) {
	t.Parallel()
	req := &RawRequest{
		Headers: [MaxRawHeaders]RawHeader{
			{Key: "Host", Value: "example.com"},
			{Key: "host", Value: "evil.example.com"}, // FlagHostSeen saturates, first wins upstream
			{Key: "Content-Length", Value: "5"},
			{Key: "content-length", Value: "6"}, // duplicate CL
			{Key: "Cache-Control", Value: "no-cache"},
			{Key: "cache-control", Value: "max-age=60"}, // last wins
			{Key: "Pragma", Value: "no-cache"},
			{Key: "Connection", Value: "keep-alive"},
			{Key: "X-Other", Value: "x"},
		},
		NHeaders: 9,
	}
	req.RecomputeScanFlags()

	assert.True(t, req.ScanFlags&FlagHostSeen != 0)
	assert.True(t, req.ScanFlags&FlagHasCL != 0)
	assert.True(t, req.ScanFlags&FlagDuplicateCL != 0)
	assert.True(t, req.ScanFlags&FlagPragmaNoCache != 0)
	assert.True(t, req.ScanFlags&FlagHasConnection != 0)
	assert.True(t, req.ScanFlags&DisqualifyFastPath != 0, "CL and Pragma:no-cache both disqualify")
	assert.Equal(t, "max-age=60", req.CacheControlRaw, "last Cache-Control wins")

	clean := &RawRequest{
		Headers:  [MaxRawHeaders]RawHeader{{Key: "Accept", Value: "*/*"}},
		NHeaders: 1,
	}
	clean.RecomputeScanFlags()
	assert.Equal(t, RequestScanFlags(0), clean.ScanFlags)
	assert.Equal(t, "", clean.CacheControlRaw)
}

// TestScanFlagForHeader pins the single-header mapping both the parser's
// fused scan and RecomputeScanFlags rely on.
func TestScanFlagForHeader(t *testing.T) {
	t.Parallel()
	cases := []struct {
		key, value string
		want       RequestScanFlags
	}{
		{"Host", "x", FlagHostSeen},
		{"If-None-Match", "\"a\"", DisqualifyFastPath},
		{"If-Modified-Since", "date", DisqualifyFastPath},
		{"If-Range", "bytes=0-1", DisqualifyFastPath},
		{"If-Unmodified-Since", "date", DisqualifyFastPath},
		{"If-Match", "\"a\"", DisqualifyFastPath},
		{"Range", "bytes=0-1", DisqualifyFastPath},
		{"Transfer-Encoding", "chunked", FlagHasTE | DisqualifyFastPath},
		{"Content-Length", "3", FlagHasCL | DisqualifyFastPath},
		{"Pragma", "no-cache", FlagPragmaNoCache | DisqualifyFastPath},
		{"Pragma", "other", 0},
		{"Connection", "close", FlagHasConnection},
		{"Accept", "*/*", 0},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, ScanFlagForHeader(c.key, c.value), "%s: %s", c.key, c.value)
	}
}
