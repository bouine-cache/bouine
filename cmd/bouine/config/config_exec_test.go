package config

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/cli"
	"github.com/bouine-cache/bouine/internal/testutil/clitest"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
	"github.com/bouine-cache/bouine/pkg/client"
)

func TestNewConfigCmd(t *testing.T) {
	t.Parallel()
	c := New()
	require.NotNil(t, c)
	assert.Equal(t, "config", c.Use)
}

func TestConfigValidateCmd_Valid(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "bouine.yaml")
	err := os.WriteFile(cfgPath, []byte("listen:\n  http: \":0\"\n  admin: \":0\"\n"), 0o600)
	require.NoError(t, err)

	root := clitest.NewRoot(New())
	root.SetArgs([]string{"config", "validate", cfgPath})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err = root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "config is valid")
}

func TestConfigValidateCmd_Invalid(t *testing.T) {
	t.Parallel()
	root := clitest.NewRoot(New())
	root.SetArgs([]string{"config", "validate", "/nonexistent/config.yaml"})
	err := root.Execute()
	require.Error(t, err)
}

func TestConfigSchemaCmd(t *testing.T) {
	t.Parallel()
	root := clitest.NewRoot(New())
	root.SetArgs([]string{"config", "schema"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

// run executes args against a root carrying the command and the global flags.
func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	return clitest.Run(t, clitest.NewRoot(New()), args...)
}

// hotStub serves the hot-config surface: a mutable knob document and
// a POST endpoint that records requests and echoes a canned result.
// The returned probe reports what the CLI sent to POST.
func hotStub(t *testing.T, knobs *[]client.HotKnob) (string, func() []map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var posts []map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == "GET" && r.URL.Path == "/v1/config/hot":
			mu.Lock()
			defer mu.Unlock()
			_ = json.NewEncoder(w).Encode(*knobs)
		case r.Method == "POST" && r.URL.Path == "/v1/config/hot":
			var req map[string]any
			require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
			applied, _ := req["dry_run"].(bool)
			mu.Lock()
			posts = append(posts, req)
			mu.Unlock()
			res := client.HotSetResult{
				Key:      req["key"].(string),
				OldValue: "24h0m0s",
				NewValue: "1h30m0s",
				Applied:  !applied,
				Warning:  "not persisted; add to your YAML before the next deploy",
			}
			if res.Applied {
				res.Peers = 2
			}
			_ = json.NewEncoder(w).Encode(res)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://"), func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return append([]map[string]any(nil), posts...)
	}
}

func hotKnobDoc() []client.HotKnob {
	return []client.HotKnob{
		{Key: "cluster.ban_ttl", Value: "24h0m0s", Source: "default",
			FileValue: "24h0m0s", Default: "24h0m0s", Description: "ban lifetime"},
		{Key: "url_ring_sample_rate", Value: "100", Source: "runtime",
			FileValue: "0", Default: "0", Description: "URL ring sampling"},
	}
}

func TestConfigGetTable(t *testing.T) {
	knobs := hotKnobDoc()
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "get", "--server", server)
	require.NoError(t, err)
	for _, want := range []string{"KEY", "VALUE", "SOURCE",
		"cluster.ban_ttl", "24h0m0s", "default",
		"url_ring_sample_rate", "100", "runtime"} {
		assert.Contains(t, stdout, want)
	}
}

func TestConfigGetSingleKeyIsBareValue(t *testing.T) {
	knobs := hotKnobDoc()
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "get", "url_ring_sample_rate", "--server", server)
	require.NoError(t, err)
	assert.Equal(t, "100\n", stdout, "single-key get is script-friendly")
}

func TestConfigGetUnknownKey(t *testing.T) {
	knobs := hotKnobDoc()
	server, _ := hotStub(t, &knobs)
	_, _, err := run(t, "config", "get", "nope.key", "--server", server)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown hot config key")
}

func TestConfigGetJSON(t *testing.T) {
	knobs := hotKnobDoc()
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "get", "--server", server, "--format", "json")
	require.NoError(t, err)
	var got []client.HotKnob
	require.NoError(t, json.Unmarshal([]byte(stdout), &got))
	require.Len(t, got, 2)
	assert.Equal(t, "24h0m0s", got[0].FileValue)
}

func TestConfigSetPrintsWarning(t *testing.T) {
	knobs := hotKnobDoc()
	server, posts := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "set", "cluster.ban_ttl", "90m", "--server", server)
	require.NoError(t, err)
	assert.Contains(t, stdout, "cluster.ban_ttl: 24h0m0s -> 1h30m0s (broadcast to 2 peers)")
	assert.Contains(t, stdout, "warning: not persisted; add to your YAML before the next deploy")
	sent := posts()
	require.Len(t, sent, 1)
	assert.Equal(t, "cluster.ban_ttl", sent[0]["key"])
	assert.Equal(t, "90m", sent[0]["value"])
	assert.Equal(t, false, sent[0]["dry_run"], "plain set must not send dry_run")
}

func TestConfigSetDryRun(t *testing.T) {
	knobs := hotKnobDoc()
	server, posts := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "set", "cluster.ban_ttl", "90m", "--server", server, "--dry-run")
	require.NoError(t, err)
	assert.Contains(t, stdout, "dry-run: would set cluster.ban_ttl: 24h0m0s -> 1h30m0s (not applied)")
	assert.NotContains(t, stdout, "warning:", "dry-run output does not repeat the persist warning as if applied")
	sent := posts()
	require.Len(t, sent, 1)
	assert.Equal(t, true, sent[0]["dry_run"])
}

func TestConfigSetJSON(t *testing.T) {
	knobs := hotKnobDoc()
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "set", "cluster.ban_ttl", "90m", "--server", server, "--format", "json")
	require.NoError(t, err)
	var res client.HotSetResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &res))
	assert.True(t, res.Applied)
	assert.Equal(t, "not persisted; add to your YAML before the next deploy", res.Warning)
}

func TestConfigSetServerErrorFails(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"unknown hot config key \"nope\""}`))
	}))
	t.Cleanup(ts.Close)
	_, _, err := run(t, "config", "set", "nope", "1", "--server", strings.TrimPrefix(ts.URL, "http://"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown hot config key")
}

func TestConfigDiffNoDrift(t *testing.T) {
	knobs := []client.HotKnob{
		{Key: "cluster.ban_ttl", Value: "24h0m0s", Source: "default", FileValue: "24h0m0s"},
		{Key: "url_ring_sample_rate", Value: "0", Source: "file", FileValue: "0"},
	}
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "diff", "--server", server)
	require.NoError(t, err)
	assert.Equal(t, "no runtime drift\n", stdout)
}

func TestConfigDiffRuntimeDrift(t *testing.T) {
	knobs := hotKnobDoc() // url_ring_sample_rate is Source: runtime
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "diff", "--server", server)
	require.NoError(t, err)
	assert.Contains(t, stdout, "url_ring_sample_rate  file=0  runtime=100")
	assert.NotContains(t, stdout, "cluster.ban_ttl", "non-drifted knobs are not listed")
}

func TestConfigDiffJSON(t *testing.T) {
	knobs := hotKnobDoc()
	server, _ := hotStub(t, &knobs)
	stdout, _, err := run(t, "config", "diff", "--server", server, "--format", "json")
	require.NoError(t, err)
	var rows []HotDriftRow
	require.NoError(t, json.Unmarshal([]byte(stdout), &rows))
	require.Len(t, rows, 1)
	assert.Equal(t, "url_ring_sample_rate", rows[0].Key)
}

func writeConfigFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bouine.yaml")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

func TestConfigDiffFiles(t *testing.T) {
	a := writeConfigFile(t, "listen:\n  http: 127.0.0.1:18080\ncluster:\n  ban_ttl: 24h\nurl_ring_sample_rate: 0\n")
	b := writeConfigFile(t, "listen:\n  http: 127.0.0.1:18081\ncluster:\n  ban_ttl: 90m\nurl_ring_sample_rate: 100\n")
	stdout, _, err := run(t, "config", "diff", a, b)
	require.NoError(t, err)
	assert.Contains(t, stdout, "cluster.ban_ttl: 24h0m0s -> 1h30m0s")
	assert.Contains(t, stdout, "listen.http: 127.0.0.1:18080 -> 127.0.0.1:18081")
	assert.Contains(t, stdout, "url_ring_sample_rate: 0 -> 100")
}

func TestConfigDiffFilesIdentical(t *testing.T) {
	a := writeConfigFile(t, "listen:\n  http: 127.0.0.1:18080\n")
	b := writeConfigFile(t, "listen:\n  http: 127.0.0.1:18080\n")
	stdout, _, err := run(t, "config", "diff", a, b)
	require.NoError(t, err)
	assert.Equal(t, "no differences\n", stdout)
}

func TestConfigDiffFilesJSON(t *testing.T) {
	a := writeConfigFile(t, "url_ring_sample_rate: 0\n")
	b := writeConfigFile(t, "url_ring_sample_rate: 100\n")
	stdout, _, err := run(t, "config", "diff", a, b, "--format", "json")
	require.NoError(t, err)
	var rows []cli.Row
	require.NoError(t, json.Unmarshal([]byte(stdout), &rows))
	require.Len(t, rows, 1)
	assert.Equal(t, "url_ring_sample_rate", rows[0].Path)
	assert.Equal(t, "0", rows[0].A)
	assert.Equal(t, "100", rows[0].B)
}

func TestConfigDiffRejectsSingleFile(t *testing.T) {
	a := writeConfigFile(t, "listen:\n  http: 127.0.0.1:18080\n")
	_, _, err := run(t, "config", "diff", a)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "two config files")
}

func TestConfigDiffInvalidFileFails(t *testing.T) {
	a := writeConfigFile(t, "listen:\n  http: 127.0.0.1:18080\n")
	bad := writeConfigFile(t, "not_a_key: 1\n")
	_, _, err := run(t, "config", "diff", a, bad)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not_a_key", "both files must pass config validation")
}

// reloadStub serves POST /v1/config/reload with a canned report and
// records the request body.
func reloadStub(t *testing.T) (string, func() map[string]any) {
	t.Helper()
	var body map[string]any
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		require.Equal(t, "POST", r.Method)
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		_ = json.NewEncoder(w).Encode(client.ConfigReloadResult{
			Path:         "/etc/bouine/config.yaml",
			Applied:      []client.ConfigReloadChange{{Key: "cluster.ban_ttl", Old: "24h0m0s", New: "1h30m0s"}},
			Unchanged:    []string{"url_ring_sample_rate"},
			NeedsRestart: []string{"listen.http: 127.0.0.1:1 -> 127.0.0.1:2"},
		})
	}))
	t.Cleanup(ts.Close)
	return strings.TrimPrefix(ts.URL, "http://"), func() map[string]any {
		return body
	}
}

func TestConfigReloadTextOutput(t *testing.T) {
	server, body := reloadStub(t)
	stdout, _, err := run(t, "config", "reload", "--server", server)
	require.NoError(t, err)
	assert.Contains(t, stdout, "reloaded /etc/bouine/config.yaml")
	assert.Contains(t, stdout, "applied   cluster.ban_ttl: 24h0m0s -> 1h30m0s")
	assert.Contains(t, stdout, "unchanged url_ring_sample_rate")
	assert.Contains(t, stdout, "NEEDS RESTART (restart required to activate):")
	assert.Contains(t, stdout, "listen.http: 127.0.0.1:1 -> 127.0.0.1:2")
	assert.Empty(t, body()["path"], "no --file means an empty path (daemon default)")
}

func TestConfigReloadFileFlagDeprecated(t *testing.T) {
	server, _ := reloadStub(t)
	_, _, err := run(t, "config", "reload", "--server", server, "--file", "/tmp/new.yaml")
	require.Error(t, err, "--file is deprecated (issue #951 decision 5): only the boot file reloads")
	assert.Contains(t, err.Error(), "deprecated")
}

func TestConfigReloadJSONOutput(t *testing.T) {
	server, _ := reloadStub(t)
	stdout, _, err := run(t, "config", "reload", "--server", server, "--format", "json")
	require.NoError(t, err)
	var res client.ConfigReloadResult
	require.NoError(t, json.Unmarshal([]byte(stdout), &res))
	assert.Equal(t, "/etc/bouine/config.yaml", res.Path)
	require.Len(t, res.Applied, 1)
	require.Len(t, res.NeedsRestart, 1)
}

func TestConfigReloadDisabledSurfacesServerMessage(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"config reload is disabled: set experimental.config_reload to enable it"}`))
	}))
	t.Cleanup(ts.Close)
	_, _, err := run(t, "config", "reload", "--server", strings.TrimPrefix(ts.URL, "http://"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "experimental.config_reload")
}

// remoteFile returns a remotes file whose current-remote is a closed port and whose remote
// "demo" is server, so a command reaches server only if it honors --remote.
func remoteFile(t *testing.T, server string) string {
	t.Helper()
	return testfile.Write(t, "remotes.yaml", "current-remote: closed\nremotes:\n  - name: closed\n    server: 127.0.0.1:9\n  - name: demo\n    server: "+server+"\n")
}

// TestConfigRemoteFlagSelectsServer pins that --remote picks the server a config command reads
// or changes.
func TestConfigRemoteFlagSelectsServer(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "")
	knobs := hotKnobDoc()
	stub, _ := hotStub(t, &knobs)
	remotes := remoteFile(t, stub)

	stdout, _, err := run(t, "config", "get", "--remote", "demo", "--remotes-file", remotes)

	require.NoError(t, err)
	assert.Contains(t, stdout, "KEY")
	_, _, err = run(t, "config", "get", "--remotes-file", remotes)
	require.Error(t, err, "without --remote the command reaches the current remote, which is closed")
}

// TestConfigWritesRefusePlaintextRemote pins that config set and config reload refuse a remote
// outside the loopback interface over plain HTTP unless it sets allow-insecure, and refuse it
// before anything is sent. The stubs listen on 127.0.0.1 and are named localhost: the transport
// check knows literal loopback addresses only (ADR-0076).
func TestConfigWritesRefusePlaintextRemote(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "")
	hotStubAndProbe := func(t *testing.T) (string, func() bool) {
		knobs := hotKnobDoc()
		stub, posts := hotStub(t, &knobs)
		return stub, func() bool { return len(posts()) > 0 }
	}
	writes := []struct {
		name string
		args []string
		stub func(t *testing.T) (string, func() bool)
	}{
		{name: "set", args: []string{"config", "set", "cluster.ban_ttl", "90m"}, stub: hotStubAndProbe},
		{
			name: "set --dry-run",
			args: []string{"config", "set", "cluster.ban_ttl", "90m", "--dry-run"},
			stub: hotStubAndProbe,
		},
		{
			name: "reload",
			args: []string{"config", "reload"},
			stub: func(t *testing.T) (string, func() bool) {
				stub, reloads := reloadStub(t)
				return stub, func() bool { return reloads() != nil }
			},
		},
	}
	for _, write := range writes {
		t.Run(write.name, func(t *testing.T) {
			stub, sent := write.stub(t)
			server := strings.Replace(stub, "127.0.0.1", "localhost", 1)
			remote := func(extra string) string {
				return testfile.Write(t, "remotes.yaml",
					"remotes:\n  - name: demo\n    server: "+server+"\n"+extra)
			}
			refused := func(t *testing.T, args ...string) {
				t.Helper()
				_, _, err := run(t, args...)
				assert.ErrorContains(t, err, `refusing plaintext write to non-loopback remote "`+server)
				assert.False(t, sent(), "nothing reaches the remote")
			}

			refused(t, append(write.args, "--remote", "demo", "--remotes-file", remote(""))...)
			refused(t, append(write.args, "--server", server)...)

			_, _, err := run(t, append(write.args, "--remote", "demo",
				"--remotes-file", remote("    allow-insecure: true\n"))...)

			require.NoError(t, err, "allow-insecure lets the write through")
			assert.True(t, sent())
		})
	}
}
