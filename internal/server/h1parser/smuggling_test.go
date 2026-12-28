package h1parser

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/api"
)

func TestSmugglingDetected_CLPlusTE(t *testing.T) {
	req := &api.RawRequest{
		Headers: [api.MaxRawHeaders]api.RawHeader{
			{Key: "Host", Value: "example.com"},
			{Key: "Content-Length", Value: "5"},
			{Key: "Transfer-Encoding", Value: "chunked"},
		},
		NHeaders: 3,
	}
	req.RecomputeScanFlags()
	assert.True(t, smugglingDetected(req))
}

func TestSmugglingDetected_DuplicateCL(t *testing.T) {
	req := &api.RawRequest{
		Headers: [api.MaxRawHeaders]api.RawHeader{
			{Key: "Host", Value: "example.com"},
			{Key: "Content-Length", Value: "5"},
			{Key: "Content-Length", Value: "10"},
		},
		NHeaders: 3,
	}
	req.RecomputeScanFlags()
	assert.True(t, smugglingDetected(req))
}

func TestSmugglingDetected_NoSmuggling(t *testing.T) {
	req := &api.RawRequest{
		Headers: [api.MaxRawHeaders]api.RawHeader{
			{Key: "Host", Value: "example.com"},
			{Key: "Accept", Value: "text/html"},
		},
		NHeaders: 2,
	}
	req.RecomputeScanFlags()
	assert.False(t, smugglingDetected(req))
}

func TestSmugglingDetected_OnlyTE(t *testing.T) {
	req := &api.RawRequest{
		Headers: [api.MaxRawHeaders]api.RawHeader{
			{Key: "Host", Value: "example.com"},
			{Key: "Transfer-Encoding", Value: "chunked"},
		},
		NHeaders: 2,
	}
	req.RecomputeScanFlags()
	assert.False(t, smugglingDetected(req))
}

func TestSmugglingDetected_OnlyCL(t *testing.T) {
	req := &api.RawRequest{
		Headers: [api.MaxRawHeaders]api.RawHeader{
			{Key: "Host", Value: "example.com"},
			{Key: "Content-Length", Value: "5"},
		},
		NHeaders: 2,
	}
	req.RecomputeScanFlags()
	assert.False(t, smugglingDetected(req))
}

func TestParseHeaders_ObsFold(t *testing.T) {
	// obs-fold: a continuation line starting with SP (RFC 9110 §5.5).
	// The parser must return an error.
	raw := []byte("GET / HTTP/1.1\r\nX-Custom: value\r\n continuation\r\n\r\n")
	req := &api.RawRequest{}
	err := parseHeaders(raw, req)
	if err == nil {
		t.Errorf("parseHeaders with obs-fold should return an error")
	}
}

func TestParseHeaders_TooManyHeaders(t *testing.T) {
	// Build a request with more than MaxRawHeaders headers.
	raw := []byte("GET / HTTP/1.1\r\n")
	for i := 0; i < api.MaxRawHeaders+5; i++ {
		raw = append(raw, []byte("X-Header: value\r\n")...)
	}
	raw = append(raw, []byte("\r\n")...)
	req := &api.RawRequest{}
	err := parseHeaders(raw, req)
	if err == nil {
		t.Errorf("parseHeaders with too many headers should return an error")
	}
}

func TestSmugglingHookCalled(t *testing.T) {
	called := false
	parser := New(nil, nil,
		WithSmugglingHook(func() { called = true }),
	)

	// Simulate a CL+TE smuggling request.
	raw := []byte("GET /cached HTTP/1.1\r\nHost: example.com\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n")
	conn := &mockConn{r: bytes.NewReader(raw)}

	var readBuf [readBufferSize]byte
	var scratch api.RawRequest

	// parseRequest should detect smuggling, call the hook, and fall
	// through with the parsed request so net/http can return 400.
	req, fallThrough, _, err := parser.parseRequest(conn, &readBuf, &scratch, nil)
	require.NoError(t, err, "parseRequest returned error")
	assert.True(t, fallThrough)
	assert.NotNil(t, req)
	assert.True(t, called)
}

// TestParseBuffer_BareLineBreaksDisqualify pins the request-smuggling gate:
// a bare LF or stray CR inside a header value (or the request line) stays in
// the parsed bytes, and every direct-path re-serializer emits those bytes
// verbatim to the origin — a hidden line an LF-tolerant origin parses as its
// own. Such lines must disqualify the fast path; the fallback's parser
// rejects the request instead.
func TestParseBuffer_BareLineBreaksDisqualify(t *testing.T) {
	t.Parallel()
	p := New(nil, noopHandler, WithScheme("http"))
	var scratch api.RawRequest

	cases := []struct {
		name string
		raw  string
	}{
		{
			"bare LF in header value",
			"GET /legit HTTP/1.1\r\nHost: a.example\r\nX-Smuggled: innocent\nGET /poison HTTP/1.1\r\n\r\n",
		},
		{
			"stray CR in header value",
			"GET /legit HTTP/1.1\r\nHost: a.example\r\nX-Smuggled: innocent\rX-Evil: 1\r\n\r\n",
		},
		{
			"bare LF in request line",
			"GET /legit\nGET /poison HTTP/1.1 HTTP/1.1\r\nHost: a.example\r\n\r\n",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			buf := []byte(c.raw)
			req, _, _, err := p.parseBuffer(buf, len(buf), &scratch)
			require.NoError(t, err)
			assert.NotZero(t, req.ScanFlags&api.DisqualifyFastPath,
				"a bare line break must disqualify the fast path (the direct paths re-serialize values verbatim)")
		})
	}

	// A clean request on the same scratch must not inherit the flag.
	clean := []byte("GET /clean HTTP/1.1\r\nHost: b.example\r\n\r\n")
	req, _, _, err := p.parseBuffer(clean, len(clean), &scratch)
	require.NoError(t, err)
	assert.Zero(t, req.ScanFlags&api.DisqualifyFastPath, "clean request re-qualifies")
}
