package fastly

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

// recordedRequest is one request the fake Fastly received.
type recordedRequest struct {
	method      string
	target      string // the request target as sent on the request line
	host        string // the Host header
	tls         bool   // whether the request arrived over TLS
	token       string // the Fastly-Key header
	soft        string // the Fastly-Soft-Purge header
	contentType string
	body        string
}

// fakeAPI answers purge requests from a table: the nth request gets response n, after delay.
type fakeAPI struct {
	mu        sync.Mutex
	requests  []recordedRequest
	responses []response
	delay     time.Duration
}

type response struct {
	status  int
	headers map[string]string
}

func (f *fakeAPI) handle(ctx *fasthttp.RequestCtx) {
	f.mu.Lock()
	f.requests = append(f.requests, recordedRequest{
		method:      string(ctx.Request.Header.Method()),
		target:      string(ctx.Request.Header.RequestURI()),
		host:        string(ctx.Request.Header.Host()),
		tls:         ctx.IsTLS(),
		token:       string(ctx.Request.Header.Peek(headerFastlyKey)),
		soft:        string(ctx.Request.Header.Peek(headerSoftPurge)),
		contentType: string(ctx.Request.Header.ContentType()),
		body:        string(ctx.Request.Body()),
	})
	index := len(f.requests) - 1
	delay := f.delay
	f.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	f.mu.Lock()
	var resp response
	if index < len(f.responses) {
		resp = f.responses[index]
	}
	f.mu.Unlock()
	for name, value := range resp.headers {
		ctx.Response.Header.Set(name, value)
	}
	if resp.status != 0 {
		ctx.SetStatusCode(resp.status)
		return
	}
	ctx.SetStatusCode(fasthttp.StatusOK)
	ctx.SetContentType("application/json")
	_, _ = ctx.WriteString(`{"status":"ok"}`)
}

func (f *fakeAPI) recorded() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedRequest(nil), f.requests...)
}

// fakeFastly serves the fake in process and returns it with the listener the client dials.
func fakeFastly(t *testing.T, api *fakeAPI) *fasthttputil.InmemoryListener {
	t.Helper()
	listener := fasthttputil.NewInmemoryListener()
	server := &fasthttp.Server{Handler: api.handle}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		require.NoError(t, server.Shutdown())
		// A shutdown finds nothing to close if Serve has not taken the listener yet, which
		// is all there is to a test that sends no request: closing it makes Serve return.
		_ = listener.Close()
		<-served
	})
	return listener
}

// fakeClient builds a Client that reaches the fake over plain HTTP, without a network.
func fakeClient(t *testing.T, api *fakeAPI, cfg Config) *Client {
	t.Helper()
	listener := fakeFastly(t, api)
	client, err := newClient(cfg, func(string) (net.Conn, error) { return listener.Dial() })
	require.NoError(t, err)
	client.retryDelay = time.Millisecond
	return client
}

// fakeTLSClient builds a Client that reaches the fake over TLS, through a certificate issued
// for the test.
func fakeTLSClient(t *testing.T, api *fakeAPI, cfg Config, host string) *Client {
	t.Helper()
	listener := fasthttputil.NewInmemoryListener()
	cert, certFile, keyFile := writeCertificate(t, host)
	server := &fasthttp.Server{Handler: api.handle}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.ServeTLS(listener, certFile, keyFile)
	}()
	t.Cleanup(func() {
		require.NoError(t, server.Shutdown())
		// A shutdown finds nothing to close if Serve has not taken the listener yet, which
		// is all there is to a test that sends no request: closing it makes Serve return.
		_ = listener.Close()
		<-served
	})
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	cfg.tlsRoots = pool
	client, err := newClient(cfg, func(string) (net.Conn, error) { return listener.Dial() })
	require.NoError(t, err)
	client.retryDelay = time.Millisecond
	return client
}

// testCertificate issues a self-signed certificate for host, valid for an hour around now,
// and returns it with its PEM forms.
func testCertificate(t *testing.T, host string) (cert *x509.Certificate, certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: host},
		DNSNames:     []string{host},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	cert, err = x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert,
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// writeCertificate writes the certificate of host and its key for a test TLS server, and
// returns the certificate and the two file names.
func writeCertificate(t *testing.T, host string) (*x509.Certificate, string, string) {
	t.Helper()
	cert, certPEM, keyPEM := testCertificate(t, host)
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, certPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, keyPEM, 0o600))
	return cert, certFile, keyFile
}

func okConfig() Config {
	return Config{ServiceID: "service-1", APIToken: "secret-token"}
}

// testAPIConfig points the purge API at the host a test TLS certificate is issued for.
func testAPIConfig() Config {
	cfg := okConfig()
	cfg.APIHost = "fastly.test"
	return cfg
}

func TestNew_RequiresTheServiceAndTheToken(t *testing.T) {
	t.Parallel()
	var configErr *ConfigError
	_, err := New(Config{})
	require.ErrorAs(t, err, &configErr)
	_, err = New(Config{ServiceID: "service-1"})
	require.ErrorAs(t, err, &configErr)
	_, err = New(Config{APIToken: "token"})
	require.ErrorAs(t, err, &configErr)

	client, err := New(okConfig())
	require.NoError(t, err)
	assert.Equal(t, "service-1", client.ServiceID())
	assert.Equal(t, "https://"+defaultAPIHost, client.apiBase)
	assert.Equal(t, defaultTimeout, client.timeout)
}

// TestClient_PurgeURLSendsTheURLAsTheClientRequestedIt pins the request of a URL purge: path
// and query travel on the request line and the host in the Host header, byte for byte, because
// Fastly keys its cache on the URL it served. fasthttp would otherwise fold "//" and re-encode
// characters of the path. A purge is always a PURGE request to the URL itself at Fastly.
func TestClient_PurgeURLSendsTheURLAsTheClientRequestedIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		url    string
		target string
	}{
		{"path and query", "https://example.com/a?x=1&y=2", "/a?x=1&y=2"},
		{"encoded space", "https://example.com/a%20b/c?x=1", "/a%20b/c?x=1"},
		{"double slash", "http://example.com//double/slash", "//double/slash"},
		{"encoded slash", "https://example.com/a%2Fb", "/a%2Fb"},
		{"encoded bytes and query", "https://example.com/%C3%A9?tag=a%2Bb", "/%C3%A9?tag=a%2Bb"},
		{"encoded question mark", "https://example.com/pa%3Fth?not=a+query", "/pa%3Fth?not=a+query"},
		{"root", "https://example.com", "/"},
		{"path only", "https://example.com/a", "/a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &fakeAPI{}
			host := hostOf(tc.url)
			var client *Client
			wantToken, wantTLS := "secret-token", true
			if strings.HasPrefix(tc.url, "https://") {
				client = fakeTLSClient(t, api, okConfig(), host)
			} else {
				wantTLS = false
				client = fakeClient(t, api, okConfig())
				wantToken = ""
			}

			require.NoError(t, client.PurgeURL(context.Background(), tc.url, false))

			require.Len(t, api.recorded(), 1)
			assert.Equal(t, recordedRequest{
				method: purgeMethod,
				target: tc.target,
				host:   host,
				tls:    wantTLS,
				token:  wantToken,
			}, api.recorded()[0])
		})
	}
}

// hostOf is the host of an absolute URL, without a path.
func hostOf(url string) string {
	rest := strings.TrimPrefix(strings.TrimPrefix(url, "https://"), "http://")
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		return rest[:end]
	}
	return rest
}

func TestClient_PurgeURLDoesNotSendTheTokenOverPlainHTTP(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeClient(t, api, okConfig())

	require.NoError(t, client.PurgeURL(context.Background(), "http://example.com/a", false))

	require.Len(t, api.recorded(), 1)
	assert.Empty(t, api.recorded()[0].token)
}

func TestClient_PurgeURLWithoutASchemeIsRefused(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeClient(t, api, okConfig())

	err := client.PurgeURL(context.Background(), "example.com/a", false)

	require.ErrorIs(t, err, errNoScheme)
	assert.Equal(t, ErrTypeClientError, ErrorType(err))
	assert.Empty(t, api.recorded())
}

// TestClient_PurgeURLTravelsOverTLS pins the transport of a real purge: Fastly shows a
// certificate that the system pool trusts, and the request must arrive over TLS with its
// token. The fake shows a certificate issued for the test.
func TestClient_PurgeURLTravelsOverTLS(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeTLSClient(t, api, okConfig(), "fastly.test")

	require.NoError(t, client.PurgeURL(context.Background(), "https://fastly.test/a?x=1", false))

	require.Len(t, api.recorded(), 1)
	assert.Equal(t, recordedRequest{
		method: purgeMethod,
		target: "/a?x=1",
		host:   "fastly.test",
		tls:    true,
		token:  "secret-token",
	}, api.recorded()[0])
}

func TestClient_SoftPurgeSetsTheHeader(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeTLSClient(t, api, testAPIConfig(), "fastly.test")

	require.NoError(t, client.PurgeURL(context.Background(), "https://fastly.test/a", true))
	require.NoError(t, client.PurgeKeys(context.Background(), []string{"k"}, true))

	requests := api.recorded()
	require.Len(t, requests, 2)
	assert.Equal(t, "1", requests[0].soft)
	assert.Equal(t, "1", requests[1].soft)
}

func TestClient_PurgeKeysSendsAJSONBody(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeTLSClient(t, api, testAPIConfig(), "fastly.test")

	require.NoError(t, client.PurgeKeys(context.Background(), []string{"a b", `"quoted"`, "c"}, false))

	require.Len(t, api.recorded(), 1)
	assert.Equal(t, recordedRequest{
		method:      fasthttp.MethodPost,
		target:      "/service/service-1/purge",
		host:        "fastly.test",
		tls:         true,
		token:       "secret-token",
		contentType: "application/json",
		body:        `{"surrogate_keys":["a b","\"quoted\"","c"]}`,
	}, api.recorded()[0])
}

func TestClient_PurgeKeysRejectsMoreThanOneCallCanCarry(t *testing.T) {
	t.Parallel()
	client, err := New(okConfig())
	require.NoError(t, err)

	keys := make([]string, maxKeysPerCall+1)

	var configErr *ConfigError
	require.ErrorAs(t, client.PurgeKeys(context.Background(), keys, false), &configErr)
	assert.NoError(t, client.PurgeKeys(context.Background(), nil, false))
}

func TestClient_RetriesAServerErrorThenSucceeds(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{{status: 503}, {status: 502}}}
	client := fakeClient(t, api, okConfig())

	require.NoError(t, client.PurgeURL(context.Background(), "http://example.com/a", false))

	assert.Len(t, api.recorded(), 3)
}

// TestClient_RateLimitWaitsForTheResetAndThenGivesUp pins the handling of a 429: the call is
// retried after waiting for the reset the API names, and the final error carries that wait.
func TestClient_RateLimitWaitsForTheResetAndThenGivesUp(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{
		{status: 429, headers: map[string]string{headerRateLimitReset: "not-a-number"}},
		{status: 429, headers: map[string]string{headerRateLimitReset: strconv.FormatInt(time.Now().Unix()+1, 10)}},
		{status: 429, headers: map[string]string{headerRateLimitReset: strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)}},
	}}
	client := fakeTLSClient(t, api, testAPIConfig(), "fastly.test")

	err := client.PurgeKeys(context.Background(), []string{"k"}, false)

	var rateLimit *RateLimitError
	require.ErrorAs(t, err, &rateLimit)
	assert.Equal(t, 60*time.Second, rateLimit.RetryAfter, "the wait is read from Fastly-RateLimit-Reset and capped")
	assert.Equal(t, ErrTypeRateLimit, ErrorType(err))
	assert.Len(t, api.recorded(), 3, "the first call and two retries")
}

func TestClient_AuthErrorIsNotRetried(t *testing.T) {
	t.Parallel()
	for _, status := range []int{401, 403, 404, 400} {
		api := &fakeAPI{responses: []response{{status: status}}}
		client := fakeClient(t, api, okConfig())

		err := client.PurgeURL(context.Background(), "http://example.com/a", false)

		assert.Len(t, api.recorded(), 1, "status %d", status)
		var apiErr *APIError
		require.ErrorAs(t, err, &apiErr, "status %d", status)
		want := ErrTypeClientError
		if status == 401 || status == 403 {
			want = ErrTypeAuth
		}
		assert.Equal(t, want, ErrorType(err), "status %d", status)
	}
}

func TestClient_NetworkErrorIsRetried(t *testing.T) {
	t.Parallel()
	dials := 0
	client, err := newClient(okConfig(), func(string) (net.Conn, error) {
		dials++
		return nil, errors.New("connection refused")
	})
	require.NoError(t, err)
	client.retryDelay = time.Millisecond

	err = client.PurgeURL(context.Background(), "http://example.com/a", false)

	assert.Equal(t, 3, dials)
	assert.Equal(t, ErrTypeNetwork, ErrorType(err))
}

// TestClient_CallIsCutAtItsTimeout pins the per-call timeout: a Fastly that does not answer in
// time is a failed call, not a call that hangs.
func TestClient_CallIsCutAtItsTimeout(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{delay: 100 * time.Millisecond}
	client := fakeClient(t, api, Config{ServiceID: "s", APIToken: "t", Timeout: 20 * time.Millisecond})

	start := time.Now()
	err := client.PurgeURL(context.Background(), "http://example.com/a", false)

	assert.Error(t, err)
	assert.Equal(t, ErrTypeNetwork, ErrorType(err))
	assert.Less(t, time.Since(start), 90*time.Millisecond, "three attempts of 20 ms each")
	assert.Len(t, api.recorded(), 3)
}

func TestClient_CallStopsWhenTheCallerGivesUp(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{{status: 500}}}
	client := fakeClient(t, api, okConfig())

	err := client.PurgeURL(context.Background(), "http://example.com/a", false)

	require.NotErrorIs(t, err, context.Canceled)
}

func TestErrorType(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		err  error
		want string
	}{
		"rate limit":         {&RateLimitError{}, ErrTypeRateLimit},
		"configuration":      {&ConfigError{}, ErrTypeService},
		"network":            {errNetwork, ErrTypeNetwork},
		"url without scheme": {errNoScheme, ErrTypeClientError},
		"unauthorized":       {&APIError{StatusCode: 401}, ErrTypeAuth},
		"forbidden":          {&APIError{StatusCode: 403}, ErrTypeAuth},
		"bad request":        {&APIError{StatusCode: 400}, ErrTypeClientError},
		"server error":       {&APIError{StatusCode: 503}, ErrTypeServerError},
		"wrapped network":    {errors.Join(errNetwork, errors.New("boom")), ErrTypeNetwork},
		"other":              {errors.New("boom"), ErrTypeNetwork},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, ErrorType(tc.err))
		})
	}
}
