package fastly

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

// recordedRequest is one request the fake API received.
type recordedRequest struct {
	method      string
	target      string // the request target as sent on the request line
	token       string
	soft        string
	contentType string
	body        string
}

// fakeAPI answers purge requests from a table: the nth request gets response n, after
// delay.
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
	req := recordedRequest{
		method:      string(ctx.Request.Header.Method()),
		target:      string(ctx.Request.Header.RequestURI()),
		token:       string(ctx.Request.Header.Peek(headerFastlyKey)),
		soft:        string(ctx.Request.Header.Peek(headerSoftPurge)),
		contentType: string(ctx.Request.Header.ContentType()),
		body:        string(ctx.Request.Body()),
	}
	f.mu.Lock()
	f.requests = append(f.requests, req)
	index := len(f.requests) - 1
	f.mu.Unlock()
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	if index < len(f.responses) {
		resp := f.responses[index]
		for name, value := range resp.headers {
			ctx.Response.Header.Set(name, value)
		}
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

// fakeClient builds a Client that talks to the fake API in process, without a network.
func fakeClient(t *testing.T, api *fakeAPI, cfg Config) *Client {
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
		<-served
	})
	client, err := newClient(cfg, func(string) (net.Conn, error) { return listener.Dial() })
	require.NoError(t, err)
	client.retryDelay = time.Millisecond
	return client
}

func okConfig() Config {
	return Config{ServiceID: "service-1", APIToken: "secret-token"}
}

func TestNew_RequiresTheServiceAndTheToken(t *testing.T) {
	t.Parallel()
	_, err := New(Config{})
	var configErr *ConfigError
	require.ErrorAs(t, err, &configErr)
	_, err = New(Config{ServiceID: "service-1"})
	require.ErrorAs(t, err, &configErr)
	_, err = New(Config{APIToken: "token"})
	require.ErrorAs(t, err, &configErr)

	client, err := New(okConfig())
	require.NoError(t, err)
	assert.Equal(t, "service-1", client.ServiceID())
	assert.Equal(t, defaultAPIHost, client.host)
	assert.Equal(t, defaultTimeout, client.timeout)
}

// TestClient_PurgeURLSendsTheURLAsTheClientRequestedIt pins the request line: the URL
// travels inside the request target and must reach Fastly byte for byte, since that is what
// its cache key is built from. fasthttp would otherwise fold "//" and re-encode characters.
func TestClient_PurgeURLSendsTheURLAsTheClientRequestedIt(t *testing.T) {
	t.Parallel()
	for _, url := range []string{
		"https://example.com/a?x=1&y=2",
		"https://example.com/a%20b/c?x=1",
		"http://example.com//double/slash",
		"https://example.com/a%2Fb",
		"https://example.com/%C3%A9?tag=a%2Bb",
		"https://example.com/pa%3Fth?not=a+query",
	} {
		api := &fakeAPI{}
		client := fakeClient(t, api, okConfig())

		require.NoError(t, client.PurgeURL(context.Background(), url, false), url)

		require.Len(t, api.recorded(), 1, url)
		assert.Equal(t, recordedRequest{
			method: "POST",
			target: "/purge/" + url,
			token:  "secret-token",
		}, api.recorded()[0], url)
	}
}

func TestClient_SoftPurgeSetsTheHeader(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeClient(t, api, okConfig())

	require.NoError(t, client.PurgeURL(context.Background(), "https://example.com/a", true))
	require.NoError(t, client.PurgeKeys(context.Background(), []string{"k"}, true))

	requests := api.recorded()
	require.Len(t, requests, 2)
	assert.Equal(t, "1", requests[0].soft)
	assert.Equal(t, "1", requests[1].soft)
}

func TestClient_PurgeKeysSendsAJSONBody(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{}
	client := fakeClient(t, api, okConfig())

	require.NoError(t, client.PurgeKeys(context.Background(), []string{"a b", `"quoted"`, "c"}, false))

	require.Len(t, api.recorded(), 1)
	assert.Equal(t, recordedRequest{
		method:      "POST",
		target:      "/service/service-1/purge",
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

	require.NoError(t, client.PurgeURL(context.Background(), "https://example.com/a", false))

	assert.Len(t, api.recorded(), 3)
}

func TestClient_RateLimitWaitsForTheResetAndThenGivesUp(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{
		{status: 429, headers: map[string]string{headerRateLimitReset: "not-a-number"}},
		{status: 429, headers: map[string]string{headerRateLimitReset: strconv.FormatInt(time.Now().Unix()+1, 10)}},
		{status: 429, headers: map[string]string{headerRateLimitReset: strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)}},
	}}
	client := fakeClient(t, api, okConfig())

	err := client.PurgeURL(context.Background(), "https://example.com/a", false)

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

// TestClient_CallIsCutAtItsTimeout pins the per-call timeout: an API that does not answer in
// time is a failed call, not a call that hangs.
func TestClient_CallIsCutAtItsTimeout(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{delay: 200 * time.Millisecond}
	client := fakeClient(t, api, Config{ServiceID: "s", APIToken: "t", Timeout: 20 * time.Millisecond})

	start := time.Now()
	err := client.PurgeURL(context.Background(), "https://example.com/a", false)

	assert.Error(t, err)
	assert.Equal(t, ErrTypeNetwork, ErrorType(err))
	assert.Less(t, time.Since(start), 150*time.Millisecond, "three attempts of 20 ms each")
	assert.Len(t, api.recorded(), 3)
}

func TestClient_CallStopsWhenTheCallerGivesUp(t *testing.T) {
	t.Parallel()
	api := &fakeAPI{responses: []response{{status: 500}}}
	client := fakeClient(t, api, okConfig())
	ctx, cancel := context.WithCancel(context.Background())

	err := client.PurgeURL(ctx, "https://example.com/a", false)

	require.NotErrorIs(t, err, context.Canceled)
	cancel()
}

func TestErrorType(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		err  error
		want string
	}{
		"rate limit":      {&RateLimitError{}, ErrTypeRateLimit},
		"configuration":   {&ConfigError{}, ErrTypeService},
		"network":         {errNetwork, ErrTypeNetwork},
		"unauthorized":    {&APIError{StatusCode: 401}, ErrTypeAuth},
		"forbidden":       {&APIError{StatusCode: 403}, ErrTypeAuth},
		"bad request":     {&APIError{StatusCode: 400}, ErrTypeClientError},
		"server error":    {&APIError{StatusCode: 503}, ErrTypeServerError},
		"wrapped network": {errors.Join(errNetwork, errors.New("boom")), ErrTypeNetwork},
		"other":           {errors.New("boom"), ErrTypeNetwork},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, ErrorType(tc.err))
		})
	}
}
