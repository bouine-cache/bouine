package fastly

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/internal/transport"
)

// ProviderName is the key of the configuration block and the prefix of the metric family.
const ProviderName = "fastly"

// defaultAPIHost is where the purge API lives.
const defaultAPIHost = "api.fastly.com"

// maxKeysPerCall is the largest number of surrogate keys the batch purge endpoint takes.
const maxKeysPerCall = 256

const (
	defaultTimeout    = 10 * time.Second
	defaultRetryDelay = 250 * time.Millisecond
	maxConnsPerHost   = 8
)

// Header names of the purge API and of a purge sent to a URL.
const (
	headerFastlyKey      = "Fastly-Key"
	headerSoftPurge      = "Fastly-Soft-Purge"
	headerRateLimitReset = "Fastly-RateLimit-Reset"
	// purgeMethod is the HTTP method of a purge sent to a URL at Fastly.
	purgeMethod = "PURGE"
)

// Config carries the credentials and the timeout of a Client.
//
// Unstable.
type Config struct {
	// tlsRoots is the pool the certificate shown by Fastly is checked against. nil selects
	// the system pool; a test that speaks TLS in process sets its own certificate here.
	tlsRoots *x509.CertPool
	// ServiceID is the Fastly service the purges address. Not a secret.
	ServiceID string
	// APIToken is sent in the Fastly-Key header.
	APIToken string
	// APIHost overrides the host that takes the surrogate key purges; empty selects the
	// public purge API.
	APIHost string
	// Timeout bounds one call. Default 10s.
	Timeout time.Duration
}

// ConfigError reports a client that cannot be built from its configuration.
//
// Unstable.
type ConfigError struct {
	Msg string
}

func (e *ConfigError) Error() string { return e.Msg }

// RateLimitError reports a purge the API refused for rate limiting after every retry.
//
// Unstable.
type RateLimitError struct {
	// RetryAfter is how long the API asked to wait, when it said.
	RetryAfter time.Duration
}

func (e *RateLimitError) Error() string {
	if e.RetryAfter > 0 {
		return "fastly: rate limit exceeded, retry after " + e.RetryAfter.String()
	}
	return "fastly: rate limit exceeded"
}

// APIError reports a purge Fastly refused with an HTTP status.
//
// Unstable.
type APIError struct {
	StatusCode int
}

func (e *APIError) Error() string {
	return "fastly: purge refused with status " + strconv.Itoa(e.StatusCode)
}

// errNetwork is the class of a request that never got an answer.
var errNetwork = errors.New("fastly: network error")

// errNotHTTPS is the error of a URL purge that is not an https URL. Fastly purges nothing over
// plain HTTP on a service that forces HTTPS, and can answer such a request with the object
// itself, which a caller could not tell from a purge.
var errNotHTTPS = errors.New("fastly: a URL to purge must start with https://")

// Client sends purges to Fastly: a surrogate key purge goes to the purge API, and a URL purge
// is a PURGE request sent to that URL at Fastly. It retries a request on the spot
// cdn.MaxInCallRetries times when the transport fails, Fastly answers 429 or it answers 5xx.
//
// Unstable.
type Client struct {
	// sleep waits between two attempts of a call; a test replaces it to observe the waits.
	sleep      func(ctx context.Context, d time.Duration) error
	client     *transport.Client
	serviceID  string
	token      string
	apiBase    string
	timeout    time.Duration
	retryDelay time.Duration
}

// New creates a Client. It fails when the service or the token is missing.
func New(cfg Config) (*Client, error) {
	return newClient(cfg, nil)
}

// newClient creates a Client that connects through dial; nil selects the default dialer.
func newClient(cfg Config, dial fasthttp.DialFunc) (*Client, error) {
	if cfg.ServiceID == "" {
		return nil, &ConfigError{Msg: "fastly: service_id must not be empty"}
	}
	if cfg.APIToken == "" {
		return nil, &ConfigError{Msg: "fastly: api_token must not be empty"}
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	apiHost := cfg.APIHost
	if apiHost == "" {
		apiHost = defaultAPIHost
	}
	return &Client{
		serviceID:  cfg.ServiceID,
		token:      cfg.APIToken,
		apiBase:    "https://" + apiHost,
		timeout:    timeout,
		retryDelay: defaultRetryDelay,
		sleep:      wait,
		// DisablePathNormalizing keeps the path of a URL purge as given: Fastly
		// keys its cache on the URL it served, and fasthttp would otherwise fold
		// "//" into "/" and re-encode characters.
		client: transport.NewClient(&fasthttp.Client{
			DisablePathNormalizing: true,
			MaxConnsPerHost:        maxConnsPerHost,
			// A request past the connection limit waits for one, within its own timeout,
			// instead of failing at once.
			MaxConnWaitTimeout:  timeout,
			MaxIdleConnDuration: 60 * time.Second,
			Dial:                dial,
			TLSConfig:           &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: cfg.tlsRoots},
		}),
	}, nil
}

// ServiceID returns the service the client purges, which is not a secret.
func (c *Client) ServiceID() string { return c.serviceID }

// PurgeURL purges one URL. With soft, the cached copy is marked stale instead of removed.
//
// The purge is a PURGE request sent to the URL itself at Fastly, the second of the two ways
// Fastly documents for a URL purge. The first, a request to the purge API, answers "Cannot
// find service" on a service whose hostnames are managed outside its versions, which was
// observed on a live service. The request carries no token: its host is whatever the URL
// names, and the purge was verified to work without one.
func (c *Client) PurgeURL(ctx context.Context, url string, soft bool) error {
	if !strings.HasPrefix(url, "https://") {
		return errNotHTTPS
	}
	if authority := url[len("https://"):]; authority == "" || authority[0] == '/' || authority[0] == '?' || authority[0] == '#' {
		return errNotHTTPS
	}
	return c.call(ctx, purgeMethod, url, nil, soft, false)
}

// PurgeKeys purges surrogate keys in one request, at most maxKeysPerCall of them. With soft,
// the cached copies are marked stale instead of removed.
func (c *Client) PurgeKeys(ctx context.Context, keys []string, soft bool) error {
	if len(keys) == 0 {
		return nil
	}
	if len(keys) > maxKeysPerCall {
		return &ConfigError{Msg: fmt.Sprintf("fastly: at most %d surrogate keys fit in one request, got %d", maxKeysPerCall, len(keys))}
	}
	body, err := json.Marshal(surrogateKeysRequest{SurrogateKeys: keys})
	if err != nil {
		return err
	}
	return c.call(ctx, fasthttp.MethodPost, c.apiBase+"/service/"+c.serviceID+"/purge", body, soft, true)
}

type surrogateKeysRequest struct {
	SurrogateKeys []string `json:"surrogate_keys"`
}

// call sends one request and repeats it while the failure is worth another attempt. A wait
// the API asked for applies to the attempt that follows it alone.
func (c *Client) call(ctx context.Context, method, target string, body []byte, soft, key bool) error {
	delay := c.retryDelay
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := c.sleep(ctx, cdn.Jitter(delay)); err != nil {
				return err
			}
			delay = c.retryDelay
		}
		callCtx, cancel := context.WithTimeout(ctx, c.timeout)
		status, retryAfter, err := c.send(callCtx, method, target, body, soft, key)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= cdn.MaxInCallRetries || !retryable(err) {
			return finalError(status, err, retryAfter)
		}
		if retryAfter > 0 {
			delay = retryAfter
		}
	}
}

// send performs one request to the absolute URL target. The API token is set only on a request
// to the purge API: a URL purge goes to the host its URL names, which is not Fastly's to see.
// It returns the status and the wait the API asked for when it answered, and errNetwork when
// the transport failed or the status is not 2xx.
func (c *Client) send(ctx context.Context, method, target string, body []byte, soft, key bool) (int, time.Duration, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod(method)
	req.SetRequestURI(target)
	if key {
		req.Header.Set(headerFastlyKey, c.token)
	}
	if soft {
		req.Header.Set(headerSoftPurge, "1")
	}
	if body != nil {
		req.Header.SetContentType("application/json")
		req.SetBodyRaw(body)
	}
	if err := c.client.Do(ctx, req, resp); err != nil {
		return 0, 0, fmt.Errorf("%w: %w", errNetwork, err)
	}
	status := resp.StatusCode()
	if status >= 200 && status < 300 {
		return status, 0, nil
	}
	var retryAfter time.Duration
	if status == fasthttp.StatusTooManyRequests {
		retryAfter = cdn.RetryAfterSeconds(resp.Header.Peek(headerRateLimitReset), time.Now())
	}
	return status, retryAfter, &APIError{StatusCode: status}
}

// retryable says whether a failed request is worth sending again at once.
func retryable(err error) bool {
	if errors.Is(err, errNetwork) {
		return true
	}
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.StatusCode == fasthttp.StatusTooManyRequests || apiErr.StatusCode >= 500)
}

// finalError turns the last failure of a call into the error the caller sees.
func finalError(status int, err error, retryAfter time.Duration) error {
	if status == fasthttp.StatusTooManyRequests {
		return &RateLimitError{RetryAfter: retryAfter}
	}
	return err
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Error classes, for metric labels and logs.
const (
	ErrTypeRateLimit   = "rate_limit"
	ErrTypeService     = "service_config"
	ErrTypeAuth        = "auth_error"
	ErrTypeServerError = "server_error"
	ErrTypeClientError = "client_error"
	ErrTypeNetwork     = "network_error"
)

// ErrorType classifies a delivery error.
func ErrorType(err error) string {
	var rateLimit *RateLimitError
	if errors.As(err, &rateLimit) {
		return ErrTypeRateLimit
	}
	var config *ConfigError
	if errors.As(err, &config) {
		return ErrTypeService
	}
	if errors.Is(err, errNotHTTPS) {
		return ErrTypeClientError
	}
	if errors.Is(err, errNetwork) {
		return ErrTypeNetwork
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		switch {
		case apiErr.StatusCode == fasthttp.StatusUnauthorized || apiErr.StatusCode == fasthttp.StatusForbidden:
			return ErrTypeAuth
		case apiErr.StatusCode >= 500:
			return ErrTypeServerError
		default:
			return ErrTypeClientError
		}
	}
	return ErrTypeNetwork
}
