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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"

	"github.com/bouine-cache/bouine/internal/cdn"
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

// fakeAPI answers purge requests from a table: the nth request gets response n, after delay. A
// target present in byTarget gets its own answer, whatever its rank: URL purges arrive in no
// set order once several are in flight.
type fakeAPI struct {
	mu        sync.Mutex
	requests  []recordedRequest
	responses []response
	byTarget  map[string]response
	delay     time.Duration
	// peak is the largest number of requests the fake answered at the same time.
	inFlight atomic.Int64
	peak     atomic.Int64
}

type response struct {
	status  int
	headers map[string]string
}

func (f *fakeAPI) handle(ctx *fasthttp.RequestCtx) {
	defer f.inFlight.Add(-1)
	for inFlight := f.inFlight.Add(1); ; {
		peak := f.peak.Load()
		if inFlight <= peak || f.peak.CompareAndSwap(peak, inFlight) {
			break
		}
	}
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
	if keyed, ok := f.byTarget[string(ctx.Request.Header.RequestURI())]; ok {
		resp = keyed
	} else if index < len(f.responses) {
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
		{"double slash", "https://example.com//double/slash", "//double/slash"},
		{"encoded slash", "https://example.com/a%2Fb", "/a%2Fb"},
		{"encoded bytes and query", "https://example.com/%C3%A9?tag=a%2Bb", "/%C3%A9?tag=a%2Bb"},
		{"encoded question mark", "https://example.com/pa%3Fth?not=a+query", "/pa%3Fth?not=a+query"},
		{"root", "https://example.com", "/"},
		{"path only", "https://example.com/a", "/a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := &fakeAPI{}
			client := fakeTLSClient(t, api, okConfig(), hostOf(tc.url))

			require.NoError(t, client.PurgeURL(context.Background(), tc.url, false))

			require.Len(t, api.recorded(), 1)
			assert.Equal(t, recordedRequest{
				method: purgeMethod,
				target: tc.target,
				host:   hostOf(tc.url),
				tls:    true,
			}, api.recorded()[0], "a URL purge carries no token")
		})
	}
}

// hostOf is the host of an absolute URL, without a path.
func hostOf(url string) string {
	rest := strings.TrimPrefix(url, "https://")
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		return rest[:end]
	}
	return rest
}

// TestClient_PurgeURLOverPlainHTTPIsRefused pins why a URL purge never goes over plain HTTP:
// Fastly purges nothing there on a service that forces HTTPS and can answer with the object
// itself, which a caller could not tell from a purge.
func TestClient_PurgeURLOverPlainHTTPIsRefused(t *testing.T) {
	t.Parallel()
	for _, url := range []string{"http://example.com/a", "example.com/a", "ftp://example.com/a", "https://"} {
		api := &fakeAPI{}
		client := fakeTLSClient(t, api, okConfig(), "example.com")

		err := client.PurgeURL(context.Background(), url, false)

		require.ErrorIs(t, err, errNotHTTPS, "%s", url)
		assert.Equal(t, ErrTypeClientError, ErrorType(err), "%s", url)
		assert.Empty(t, api.recorded(), "%s", url)
	}
}

// TestClient_TheTokenReachesThePurgeAPIAlone pins where the API token travels: the host of a
// URL purge is whatever its URL names, so such a request must carry nothing that opens the
// account. The spelling table above sends URL purges to other hosts the same way.
func TestClient_TheTokenReachesThePurgeAPIAlone(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeTLSClient(t, api, testAPIConfig(), "fastly.test")

	require.NoError(t, client.PurgeURL(context.Background(), "https://fastly.test/a-page", false))
	require.NoError(t, client.PurgeKeys(context.Background(), []string{"k"}, false))

	requests := api.recorded()
	require.Len(t, requests, 2)
	assert.Equal(t, "/a-page", requests[0].target)
	assert.Empty(t, requests[0].token, "a URL purge names its own host")
	assert.Equal(t, "/service/service-1/purge", requests[1].target)
	assert.Equal(t, "secret-token", requests[1].token, "the purge API is the one place the token goes")
}

// TestClient_PurgeURLTravelsOverTLS pins the transport of a real purge: Fastly shows a
// certificate that the system pool trusts, and the request must arrive over TLS. The fake
// shows a certificate issued for the test.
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
	client := fakeTLSClient(t, api, okConfig(), "example.com")

	require.NoError(t, client.PurgeURL(context.Background(), "https://example.com/a", false))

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
	client.sleep = func(context.Context, time.Duration) error { return nil }

	err := client.PurgeKeys(context.Background(), []string{"k"}, false)

	var rateLimit *RateLimitError
	require.ErrorAs(t, err, &rateLimit)
	assert.Equal(t, 60*time.Second, rateLimit.RetryAfter, "the wait is read from Fastly-RateLimit-Reset and capped")
	assert.Equal(t, ErrTypeRateLimit, ErrorType(err))
	assert.Len(t, api.recorded(), 3, "the first call and two retries")
}

// TestClient_TheWaitTheAPIAskedForAppliesToOneAttempt pins the wait between two attempts of a
// call: the wait a 429 named before the attempt that follows it, and the default delay before
// every other one, so a server error later in the same call is not delayed by that wait again.
func TestClient_TheWaitTheAPIAskedForAppliesToOneAttempt(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{
		{status: 429, headers: map[string]string{headerRateLimitReset: "4102444800"}},
		{status: 503},
		{status: 503},
	}}
	client := fakeTLSClient(t, api, testAPIConfig(), "fastly.test")
	var waits []time.Duration
	client.sleep = func(_ context.Context, d time.Duration) error {
		waits = append(waits, d)
		return nil
	}

	assert.Error(t, client.PurgeKeys(context.Background(), []string{"k"}, false))

	require.Len(t, api.recorded(), 3)
	require.Len(t, waits, 2)
	assert.InDelta(t, cdn.MaxRetryAfter, waits[0], float64(cdn.MaxRetryAfter/4), "the wait the API named")
	assert.InDelta(t, client.retryDelay, waits[1], float64(client.retryDelay/4), "the default delay afterwards")
}

func TestClient_AuthErrorIsNotRetried(t *testing.T) {
	t.Parallel()
	for _, status := range []int{401, 403, 404, 400} {
		api := &fakeAPI{responses: []response{{status: status}}}
		client := fakeTLSClient(t, api, okConfig(), "example.com")

		err := client.PurgeURL(context.Background(), "https://example.com/a", false)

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

	err = client.PurgeURL(context.Background(), "https://example.com/a", false)

	assert.Equal(t, 3, dials)
	assert.Equal(t, ErrTypeNetwork, ErrorType(err))
}

// TestClient_CallIsCutAtItsTimeout pins the per-call timeout: a Fastly that does not answer in
// time is a failed call, not a call that hangs.
func TestClient_CallIsCutAtItsTimeout(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{delay: 100 * time.Millisecond}
	client := fakeTLSClient(t, api, Config{ServiceID: "s", APIToken: "t", Timeout: 20 * time.Millisecond}, "example.com")

	start := time.Now()
	err := client.PurgeURL(context.Background(), "https://example.com/a", false)

	assert.Error(t, err)
	assert.Equal(t, ErrTypeNetwork, ErrorType(err))
	assert.Less(t, time.Since(start), 250*time.Millisecond, "three attempts cut at 20 ms each")
	assert.NotEmpty(t, api.recorded())
}

// TestClient_CallStopsWhenTheCallerGivesUp pins what a caller that gives up gets: the call
// ends when the attempt in flight reaches its timeout (the transport honours a deadline, not
// a cancellation), it reports the cancellation, and it is not retried. The client timeout is
// ten times the wait before the cancel, so the attempt cannot end on its own first.
func TestClient_CallStopsWhenTheCallerGivesUp(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{delay: 2 * time.Second}
	config := Config{ServiceID: "service-1", APIToken: "secret-token", Timeout: 500 * time.Millisecond}
	client := fakeTLSClient(t, api, config, "example.com")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errs := make(chan error, 1)
	go func() { errs <- client.PurgeURL(ctx, "https://example.com/a", false) }()
	require.Eventually(t, func() bool { return len(api.recorded()) == 1 },
		5*time.Second, time.Millisecond, "the request reached the fake")
	cancel()

	select {
	case err := <-errs:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not end after its caller gave up")
	}
	assert.Len(t, api.recorded(), 1, "a call the caller stopped is not sent again")
}

func TestErrorType(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		err  error
		want string
	}{
		"rate limit":          {&RateLimitError{}, ErrTypeRateLimit},
		"configuration":       {&ConfigError{}, ErrTypeService},
		"network":             {errNetwork, ErrTypeNetwork},
		"url over plain http": {errNotHTTPS, ErrTypeClientError},
		"unauthorized":        {&APIError{StatusCode: 401}, ErrTypeAuth},
		"forbidden":           {&APIError{StatusCode: 403}, ErrTypeAuth},
		"bad request":         {&APIError{StatusCode: 400}, ErrTypeClientError},
		"server error":        {&APIError{StatusCode: 503}, ErrTypeServerError},
		"wrapped network":     {errors.Join(errNetwork, errors.New("boom")), ErrTypeNetwork},
		"other":               {errors.New("boom"), ErrTypeNetwork},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, ErrorType(tc.err))
		})
	}
}
