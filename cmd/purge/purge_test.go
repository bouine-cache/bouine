package purge

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/valyala/fasthttp"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

func TestNewPurgeCmd(t *testing.T) {
	t.Parallel()
	c := New()
	require.NotNil(t, c)
	assert.Equal(t, "purge <url>", c.Use)
}

func TestNewBanCmd(t *testing.T) {
	t.Parallel()
	c := NewBan()
	require.NotNil(t, c)
	assert.Equal(t, "ban <predicate>", c.Use)
}

func TestNewRefreshCmd(t *testing.T) {
	t.Parallel()
	c := NewRefresh()
	require.NotNil(t, c)
	assert.Equal(t, "refresh <url>", c.Use)
}

func TestPurgeCmd_Exec(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		assert.Equal(t, "/v1/purge", string(ctx.Path()))
		ctx.Response.Header.Set("Content-Type", "application/json")
		_, _ = ctx.Write([]byte(`{"status":"ok"}`))
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	root.SetArgs([]string{"purge", "http://example.com/page", "--server", addr})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "ok")
}

func TestBanCmd_Exec(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		assert.Equal(t, "/v1/ban", string(ctx.Path()))
		ctx.Response.Header.Set("Content-Type", "application/json")
		_, _ = ctx.Write([]byte(`{"status":"ok","count":3}`))
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	root.SetArgs([]string{"ban", "host_regex=example.com", "--server", addr})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "ok")
	assert.Contains(t, stdout.String(), "count: 3")
}

func TestBanCmd_InvalidPredicate(t *testing.T) {
	t.Parallel()
	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	root.SetArgs([]string{"ban", "invalid_predicate", "--server", "127.0.0.1:9999"})
	err := root.Execute()
	require.Error(t, err)
}

func TestBanCmd_UnknownKey(t *testing.T) {
	t.Parallel()
	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	root.SetArgs([]string{"ban", "unknown_key=value", "--server", "127.0.0.1:9999"})
	err := root.Execute()
	require.Error(t, err)
}

func TestRefreshCmd_Exec(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		assert.Equal(t, "/v1/refresh", string(ctx.Path()))
		ctx.Response.Header.Set("Content-Type", "application/json")
		_, _ = ctx.Write([]byte(`{"status":"ok"}`))
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	root.SetArgs([]string{"refresh", "http://example.com/page", "--server", addr})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "ok")
}

func stubAdmin(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/purge", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"purged"}`))
	})
	mux.HandleFunc("POST /v1/ban", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"banned","count":3}`))
	})
	mux.HandleFunc("POST /v1/refresh", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"refreshed"}`))
	})
	mux.HandleFunc("GET /v1/cluster/peers", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"joined_at":"2026-10-23T09:00:00Z","name":"bouine-0",` +
			`"addr":"10.0.0.1:9010","admin_addr":"10.0.0.1:9000","data_addr":"10.0.0.1:8080",` +
			`"version":"0.5.30"}]`))
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://")
}

func TestTokenNeverPrinted(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "127.0.0.1:1")
	t.Setenv("BOUINE_TOKEN", "super-secret-token-value")
	stdout, stderr, err := run(t, "purge", "http://example.com/img.png")
	require.Error(t, err, "dead admin port must fail")
	combined := stdout + stderr + err.Error()
	assert.NotContains(t, combined, "super-secret-token-value",
		"the token must never leak into output or errors")
}

func TestPurgeTextOutput(t *testing.T) {
	server := stubAdmin(t)
	stdout, _, err := run(t, "purge", "http://example.com/img.png", "--server", server)
	require.NoError(t, err)
	assert.Equal(t, "purged\n", stdout)
}

func TestPurgeJSONOutput(t *testing.T) {
	server := stubAdmin(t)
	stdout, _, err := run(t, "purge", "http://example.com/img.png", "--server", server, "--format", "json")
	require.NoError(t, err)
	var res map[string]string
	require.NoError(t, json.Unmarshal([]byte(stdout), &res))
	assert.Equal(t, "purged", res["status"])
}

func TestPurgeServerFromEnv(t *testing.T) {
	server := stubAdmin(t)
	t.Setenv("BOUINE_SERVER", server)
	stdout, _, err := run(t, "purge", "http://example.com/img.png")
	require.NoError(t, err)
	assert.Equal(t, "purged\n", stdout)
}

func TestBanOutput(t *testing.T) {
	server := stubAdmin(t)
	stdout, _, err := run(t, "ban", "host_regex=example.com", "--server", server)
	require.NoError(t, err)
	assert.Equal(t, "banned (count: 3)\n", stdout)

	stdout, _, err = run(t, "ban", "host_regex=example.com", "--server", server, "--format", "json")
	require.NoError(t, err)
	var res struct {
		Status string `json:"status"`
		Count  int    `json:"count"`
	}
	require.NoError(t, json.Unmarshal([]byte(stdout), &res))
	assert.Equal(t, "banned", res.Status)
	assert.Equal(t, 3, res.Count)
}

func TestRefreshOutput(t *testing.T) {
	server := stubAdmin(t)
	stdout, _, err := run(t, "refresh", "http://example.com/img.png", "--server", server)
	require.NoError(t, err)
	assert.Equal(t, "refreshed\n", stdout)

	stdout, _, err = run(t, "refresh", "http://example.com/img.png", "--server", server, "--format", "json")
	require.NoError(t, err)
	var res map[string]string
	require.NoError(t, json.Unmarshal([]byte(stdout), &res))
	assert.Equal(t, "refreshed", res["status"])
}

func TestRefreshFailedRequest(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/refresh", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	server := strings.TrimPrefix(ts.URL, "http://")

	for _, args := range [][]string{
		{"refresh", "http://example.com/img.png"},
		{"refresh", "--surrogate-key", "img"},
	} {
		_, _, err := run(t, append(args, "--server", server)...)
		require.ErrorContains(t, err, "status 401")
	}
}

func TestRefreshRejectsURLTogetherWithSurrogateKey(t *testing.T) {
	_, stdout, err := run(t, "refresh", "http://example.com/img.png", "--surrogate-key", "img",
		"--server", stubAdmin(t))

	assert.EqualError(t, err, "url and --surrogate-key are mutually exclusive")
	assert.Empty(t, stdout, "nothing is refreshed")
}

func TestRefreshNeedsURLOrSurrogateKey(t *testing.T) {
	_, stdout, err := run(t, "refresh", "--server", stubAdmin(t))

	assert.EqualError(t, err, "provide a URL or --surrogate-key")
	assert.Empty(t, stdout)
}

func TestFanout_MiddleFailureExit1(t *testing.T) {
	good := stubAdmin(t)
	rf := testfile.Write(t, "remotes.yaml", "remotes:\n"+
		"  - {name: a, server: "+good+", labels: {g: one}}\n"+
		"  - {name: b, server: 127.0.0.1:1, labels: {g: one}}\n"+
		"  - {name: c, server: "+good+", labels: {g: one}}\n")
	t.Setenv("BOUINE_SERVER", "")
	t.Setenv("BOUINE_REMOTES_FILE", rf)

	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	var stdout, stderr strings.Builder
	root.SetOut(&stdout)
	root.SetErr(&stderr)
	root.SetArgs([]string{"purge", "http://x/", "-l", "g=one"})
	err := root.Execute()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "1 of 3")
	assert.Contains(t, stdout.String(), "a\tpurged")
	assert.Contains(t, stdout.String(), "b\tERROR")
	assert.Contains(t, stdout.String(), "c\tpurged")
	assert.Contains(t, stderr.String(), "b:")
}

func TestFanout_SingleRemoteOutputUnchanged(t *testing.T) {
	srv := stubAdmin(t)
	root := clitest.NewRoot(New(), NewBan(), NewRefresh())
	var stdout strings.Builder
	root.SetOut(&stdout)
	root.SetArgs([]string{"purge", "http://x/", "--server", srv})
	require.NoError(t, root.Execute())
	assert.Equal(t, "purged\n", stdout.String())

	root = clitest.NewRoot(New(), NewBan(), NewRefresh())
	stdout.Reset()
	root.SetOut(&stdout)
	root.SetArgs([]string{"purge", "http://x/", "--server", srv, "--format", "json"})
	require.NoError(t, root.Execute())
	assert.JSONEq(t, `{"status":"purged"}`, stdout.String())
}

// run executes args against a root carrying the command and the global flags.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, clitest.NewRoot(New(), NewBan(), NewRefresh()), args...)
}
