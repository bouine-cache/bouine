package cache

import (
	"net/url"
	"strings"

	"github.com/bouine-cache/bouine/pkg/header"
)

// RequestInfo is a lightweight request snapshot for cache functions, free of HTTP-server deps.
// Fields hold string or zero-copy []byte forms; Get* convert lazily to avoid miss-path allocs.
type RequestInfo struct {
	Method     string
	URI        string
	Host       string
	Path       string
	RemoteAddr string
	Header     header.Map

	// Zero-copy []byte forms from RequestCtx; string fields materialize on demand via Get*.
	methodBytes []byte
	uriBytes    []byte
	hostBytes   []byte
	pathBytes   []byte
	TLS         bool
}

// GetMethod returns the request method, converting from the []byte form if necessary.
func (ri RequestInfo) GetMethod() string {
	if ri.Method != "" {
		return ri.Method
	}
	return string(ri.methodBytes)
}

// GetURI returns the request URI, converting from the []byte form if necessary.
func (ri RequestInfo) GetURI() string {
	if ri.URI != "" {
		return ri.URI
	}
	return string(ri.uriBytes)
}

// GetHost returns the request host, converting from the []byte form if necessary.
func (ri RequestInfo) GetHost() string {
	if ri.Host != "" {
		return ri.Host
	}
	return string(ri.hostBytes)
}

// GetPath returns the request path, converting from the []byte form if necessary.
func (ri RequestInfo) GetPath() string {
	if ri.Path != "" {
		return ri.Path
	}
	return string(ri.pathBytes)
}

// requestInfoFromHTTP builds a RequestInfo from request fields (GET, example.com, plain HTTP);
// for test helpers working with net/http request fixtures.
func requestInfoFromHTTP(uri, path string, hdr header.Map) RequestInfo {
	return RequestInfo{
		Method: "GET",
		URI:    uri,
		Host:   "example.com",
		Path:   path,
		Header: hdr,
	}
}

// extractRawQuery extracts the raw query string from a URI; "" when there is none.
func extractRawQuery(uri string) string {
	if i := strings.IndexByte(uri, '?'); i >= 0 {
		return uri[i+1:]
	}
	return ""
}

// requestInfoFromURL builds a RequestInfo by parsing an absolute URL; tests use it to build keys
// from URL strings (production constructs RequestInfo from the resolved route URL).
func requestInfoFromURL(method, rawURL string) RequestInfo {
	u, err := url.Parse(rawURL)
	if err != nil {
		return RequestInfo{Method: method, URI: rawURL}
	}
	scheme := u.Scheme == "https"
	return RequestInfo{
		Method: method,
		URI:    rawURL,
		Host:   u.Host,
		Path:   u.Path,
		TLS:    scheme,
		Header: header.Map{},
	}
}
