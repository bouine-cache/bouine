package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/testfile"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

func writeNamedKubeconfig(t *testing.T, dir, ctxName string) string {
	t.Helper()
	kc := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
    insecure-skip-tls-verify: true
  name: %s
contexts:
- context:
    cluster: %s
    user: %s
  name: %s
current-context: %s
users:
- name: %s
  user:
    token: abc
`, ctxName, ctxName, ctxName, ctxName, ctxName, ctxName)
	path := filepath.Join(dir, "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(kc), 0o600))
	return path
}

func writeTestKubeconfig(t *testing.T, dir string) string {
	t.Helper()
	return writeNamedKubeconfig(t, dir, "test")
}

func TestNewKubeTransport_BuildsRESTClient(t *testing.T) {
	dir := t.TempDir()
	kc := writeTestKubeconfig(t, dir)
	t.Setenv("KUBECONFIG", kc)

	tr, err := newKubeTransport("kube://thylong-innerspace/bouine-admin:9000", "", "")
	require.NoError(t, err)
	require.NotNil(t, tr.client)
	assert.Equal(t, "/api/v1/namespaces/thylong-innerspace/services/bouine-admin:9000/proxy", tr.basePath)
}

func TestNewKubeTransport_InvalidServer(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t, dir))

	_, err := newKubeTransport("http://127.0.0.1:9000", "", "")
	require.Error(t, err)
}

func TestNewKubeTransportUnknownContext(t *testing.T) {
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t, t.TempDir()))
	_, err := newKubeTransport("kube://cache/bouine-admin:9000", "no-such-ctx", "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `context "no-such-ctx" not found`)
}

func TestNewKubeTransportKnownContext(t *testing.T) {
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t, t.TempDir()))
	tr, err := newKubeTransport("kube://cache/bouine-admin:9000", "test", "")
	require.NoError(t, err)
	assert.Contains(t, tr.basePath, "/namespaces/cache/services/bouine-admin:9000/proxy")
}

func TestNewKubeTransport_ExplicitKubeconfigResolvesContext(t *testing.T) {
	// The remote was discovered from a custom kubeconfig whose context
	// does not exist in $KUBECONFIG: the pin must win over the default
	// loading rules (issue #967).
	custom := writeNamedKubeconfig(t, t.TempDir(), "innerspace")
	other := writeNamedKubeconfig(t, t.TempDir(), "docker-desktop")
	t.Setenv("KUBECONFIG", other)

	tr, err := newKubeTransport("kube://ns/bouine-admin:9000", "innerspace", custom)
	require.NoError(t, err)
	require.NotNil(t, tr.client)

	_, err = newKubeTransport("kube://ns/bouine-admin:9000", "innerspace", "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `context "innerspace" not found in $KUBECONFIG (`+other+`)`)
}

func TestNewKubeTransport_UnknownContextNamesSearchedKubeconfig(t *testing.T) {
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t, t.TempDir()))
	other := writeNamedKubeconfig(t, t.TempDir(), "elsewhere")
	_, err := newKubeTransport("kube://ns/bouine-admin:9000", "no-such-ctx", other)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `context "no-such-ctx" not found in `+other)
}

// writeKubeconfigForServer writes a minimal kubeconfig pointing at
// serverURL and returns its path.
func writeKubeconfigForServer(t *testing.T, serverURL string) string {
	t.Helper()
	kc := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- cluster:
    server: %s
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user:
    token: abc
`, serverURL)
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(kc), 0o600))
	return path
}

func TestKubeTransport_DecodesAPIServerStatusBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"services \"bouine-admin:9000\" is forbidden: User \"ops\" cannot get path \"services/proxy\"","reason":"Forbidden","code":403}`))
	}))
	t.Cleanup(srv.Close)

	tr, err := newKubeTransport("kube://prod/bouine-admin:9000", "", writeKubeconfigForServer(t, srv.URL))
	require.NoError(t, err)

	_, _, err = tr.Do(context.Background(), "GET", "/version", nil, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is forbidden", "the API server's message must surface")
	assert.NotContains(t, err.Error(), "unknown", "undecodable bodies collapse to the useless \"unknown\"")
	assert.Contains(t, err.Error(), "kube proxy GET /version:")
}

func TestKubeTransport_ErrorStripsQueryString(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"services \"bouine:9000\" not found","reason":"NotFound","code":404}`))
	}))
	t.Cleanup(srv.Close)

	tr, err := newKubeTransport("kube://prod/bouine:9000", "", writeKubeconfigForServer(t, srv.URL))
	require.NoError(t, err)

	_, _, err = tr.Do(context.Background(), "GET", "/v1/status?node=1", nil, "")
	require.Error(t, err)
	assert.Contains(t, err.Error(), `services "bouine:9000" not found`)
	assert.NotContains(t, err.Error(), "node=1", "?node=1 is SDK plumbing and must not leak into errors")
}

func TestClientForRemoteVersionGate(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    string
	}{
		{"0.6.9", "predates the services/proxy support"},
		{"pre-bouine-2025", "not recognized"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"version":%q,"commit":"abc","date":"today"}`, tc.version)
		}))
		kc := writeKubeconfigForServer(t, srv.URL)
		t.Cleanup(srv.Close)

		_, err := ClientForRemote(context.Background(), bouineapi.Remote{Name: "prod", Server: "kube://prod/bouine-admin:9000", Kubeconfig: kc})
		require.Error(t, err)
		assert.Contains(t, err.Error(), tc.want)
	}
}

func TestParseKubeServerRejects(t *testing.T) {
	t.Parallel()
	const shape = "kube server must be kube://<namespace>/<service>:<port>, got %q"
	cases := []struct {
		name   string
		server string
		want   string
	}{
		{name: "not kube", server: "http://prod/bouine-admin:9000",
			want: `not a kube:// server "http://prod/bouine-admin:9000"`},
		{name: "no service", server: "kube://prod", want: fmt.Sprintf(shape, "kube://prod")},
		{name: "empty namespace", server: "kube:///bouine-admin:9000",
			want: fmt.Sprintf(shape, "kube:///bouine-admin:9000")},
		{name: "empty service", server: "kube://prod/", want: fmt.Sprintf(shape, "kube://prod/")},
		{name: "port missing", server: "kube://prod/bouine-admin",
			want: `kube service must include a port, got "bouine-admin"`},
		{name: "port empty", server: "kube://prod/bouine-admin:", want: `invalid port ""`},
		{name: "port not a number", server: "kube://prod/bouine-admin:abc", want: `invalid port "abc"`},
		{name: "port zero", server: "kube://prod/bouine-admin:0", want: `invalid port "0"`},
		{name: "port above the range", server: "kube://prod/bouine-admin:65536", want: `invalid port "65536"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, err := parseKubeServer(tc.server)
			assert.EqualError(t, err, tc.want)
		})
	}
}

func TestKubeconfigSearchPath(t *testing.T) {
	t.Setenv("KUBECONFIG", "")
	assert.Equal(t, "/pinned/kubeconfig", kubeconfigSearchPath("/pinned/kubeconfig"))
	assert.Equal(t, "~/.kube/config", kubeconfigSearchPath(""))

	t.Setenv("KUBECONFIG", "/a:/b")
	assert.Equal(t, "$KUBECONFIG (/a:/b)", kubeconfigSearchPath(""))
}

func TestNewKubeTransportRejectsUnparsableCertificateAuthority(t *testing.T) {
	kubeconfig := testfile.Write(t, "kubeconfig", `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
    certificate-authority-data: Tm90IHBlbQ==
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user:
    token: abc
`)

	_, err := newKubeTransport("kube://prod/bouine-admin:9000", "", kubeconfig)

	require.ErrorContains(t, err, "build API-server client: ")
	assert.Contains(t, err.Error(), "unable to load root certificates")
}

// seenRequest is one proxied request as the API-server stub received it.
type seenRequest struct {
	accept        string
	authorization string
	body          []byte
	contentType   string
	method        string
	path          string
	rawQuery      string
}

// kubeTransportFor builds a transport in front of an API-server stub that reports
// every request it receives on seen.
func kubeTransportFor(t *testing.T, seen chan<- seenRequest) *kubeTransport {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if len(body) == 0 {
			body = nil
		}
		select {
		case seen <- seenRequest{
			accept:        r.Header.Get("Accept"),
			authorization: r.Header.Get("X-Forwarded-Authorization"),
			body:          body,
			contentType:   r.Header.Get("Content-Type"),
			method:        r.Method,
			path:          r.URL.Path,
			rawQuery:      r.URL.RawQuery,
		}:
		default:
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)
	tr, err := newKubeTransport("kube://prod/bouine-admin:9000", "", writeKubeconfigForServer(t, srv.URL))
	require.NoError(t, err)
	return tr
}

func TestKubeTransportDo(t *testing.T) {
	const proxy = "/api/v1/namespaces/prod/services/bouine-admin:9000/proxy"
	t.Run("get", func(t *testing.T) {
		seen := make(chan seenRequest, 1)
		tr := kubeTransportFor(t, seen)

		status, raw, err := tr.Do(context.Background(), "GET", "/v1/status?node=1", nil, "")

		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.JSONEq(t, `{"ok":true}`, string(raw))
		assert.Equal(t, seenRequest{
			accept:   "application/json",
			method:   "GET",
			path:     proxy + "/v1/status",
			rawQuery: "node=1",
		}, <-seen)
	})
	t.Run("post", func(t *testing.T) {
		seen := make(chan seenRequest, 1)
		tr := kubeTransportFor(t, seen)
		body := []byte(`{"url":"http://example.com/a"}`)

		status, _, err := tr.Do(context.Background(), "POST", "/v1/purge", body, "admin-token")

		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, status)
		assert.Equal(t, seenRequest{
			accept:        "application/json",
			authorization: "Bearer admin-token",
			body:          body,
			contentType:   "application/json",
			method:        "POST",
			path:          proxy + "/v1/purge",
		}, <-seen)
	})
	t.Run("post without a body", func(t *testing.T) {
		seen := make(chan seenRequest, 1)
		tr := kubeTransportFor(t, seen)

		_, _, err := tr.Do(context.Background(), "POST", "/v1/purge", nil, "")

		require.NoError(t, err)
		assert.Equal(t, seenRequest{
			accept:      "application/json",
			contentType: "application/json",
			method:      "POST",
			path:        proxy + "/v1/purge",
		}, <-seen)
	})
	t.Run("unsupported method", func(t *testing.T) {
		seen := make(chan seenRequest, 1)
		tr := kubeTransportFor(t, seen)

		_, _, err := tr.Do(context.Background(), "DELETE", "/v1/purge", nil, "")

		assert.EqualError(t, err, `unsupported method "DELETE" over kube proxy`)
		assert.Empty(t, seen, "nothing is sent for an unsupported method")
	})
	t.Run("query values are encoded once", func(t *testing.T) {
		seen := make(chan seenRequest, 1)
		tr := kubeTransportFor(t, seen)

		_, _, err := tr.Do(context.Background(), "GET", "/v1/status?k=a%2Fb&bad=%zz&flag", nil, "")

		require.NoError(t, err)
		assert.Equal(t, seenRequest{
			accept:   "application/json",
			method:   "GET",
			path:     proxy + "/v1/status",
			rawQuery: "bad=%25zz&flag=&k=a%2Fb",
		}, <-seen)
	})
}
