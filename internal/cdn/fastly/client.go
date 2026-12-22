package fastly

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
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

// Header names of the purge API.
const (
	headerFastlyKey      = "Fastly-Key"
	headerSoftPurge      = "Fastly-Soft-Purge"
	headerRateLimitReset = "Fastly-RateLimit-Reset"
)

// Config carries the credentials and the timeout of a Client.
type Config struct {
	// ServiceID is the Fastly service the purges address. Not a secret.
	ServiceID string
	// APIToken is sent in the Fastly-Key header.
	APIToken string
	// APIHost overrides the host the requests are sent to; empty selects the public API.
	APIHost string
	// Timeout bounds one API call. Default 10s.
	Timeout time.Duration
}

// ConfigError reports a client that cannot be built from its configuration.
type ConfigError struct {
	Msg string
}

func (e *ConfigError) Error() string { return e.Msg }

// RateLimitError reports a purge the API refused for rate limiting after every retry.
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

// APIError reports a purge the API refused with an HTTP status.
type APIError struct {
	StatusCode int
}

func (e *APIError) Error() string {
	return "fastly: API error " + strconv.Itoa(e.StatusCode)
}

// errNetwork is the class of a request that never got an answer.
var errNetwork = errors.New("fastly: network error")

// Client sends purge requests to the Fastly Purge API. It retries a request on the spot
// cdn.MaxInCallRetries times when the transport fails, the API answers 429 or it answers 5xx.
type Client struct {
	client     *transport.Client
	serviceID  string
	token      string
	host       string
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
	host := cfg.APIHost
	if host == "" {
		host = defaultAPIHost
	}
	return &Client{
		serviceID:  cfg.ServiceID,
		token:      cfg.APIToken,
		host:       host,
		timeout:    timeout,
		retryDelay: defaultRetryDelay,
		// DisablePathNormalizing keeps the purge URL as given: it travels inside
		// the request target, where fasthttp would otherwise fold "//" into "/" and
		// turn "https://host/path" into "https:/host/path".
		client: transport.NewClient(&fasthttp.Client{
			DisablePathNormalizing: true,
			MaxConnsPerHost:        maxConnsPerHost,
			MaxIdleConnDuration:    60 * time.Second,
			Dial:                   dial,
			TLSConfig:              &tls.Config{MinVersion: tls.VersionTLS12},
		}),
	}, nil
}

// ServiceID returns the service the client purges, which is not a secret.
func (c *Client) ServiceID() string { return c.serviceID }

// PurgeURL purges one URL. With soft, the cached copy is marked stale instead of removed.
func (c *Client) PurgeURL(ctx context.Context, url string, soft bool) error {
	target := "/purge/" + url
	return c.call(ctx, target, nil, soft)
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
	return c.call(ctx, "/service/"+c.serviceID+"/purge", body, soft)
}

type surrogateKeysRequest struct {
	SurrogateKeys []string `json:"surrogate_keys"`
}

// call sends one request and repeats it while the failure is worth another attempt.
func (c *Client) call(ctx context.Context, target string, body []byte, soft bool) error {
	delay := c.retryDelay
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if err := wait(ctx, cdn.Jitter(delay)); err != nil {
				return err
			}
		}
		callCtx, cancel := context.WithTimeout(ctx, c.timeout)
		status, retryAfter, err := c.send(callCtx, target, body, soft)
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

// send performs one request. It returns the status and the wait the API asked for when it
// answered, and errNetwork when the transport failed or the status is not 2xx.
func (c *Client) send(ctx context.Context, target string, body []byte, soft bool) (int, time.Duration, error) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)

	req.Header.SetMethod(fasthttp.MethodPost)
	req.Header.SetHost(c.host)
	req.Header.Set(headerFastlyKey, c.token)
	req.SetRequestURI(target)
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
