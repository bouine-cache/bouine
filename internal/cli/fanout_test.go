package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// loopbackRemotes names two plaintext loopback remotes sharing a label.
const loopbackRemotes = `
remotes:
  - name: a
    server: 127.0.0.1:9000
    labels: {tier: edge}
  - name: b
    server: 127.0.0.1:9001
    labels: {tier: edge}
`

// doneFn is an invalidation closure that succeeds with a fixed line and payload.
func doneFn(*bouineapi.Client) (ClosureResult, error) {
	return ClosureResult{Text: "done", Payload: map[string]string{"status": "done"}}, nil
}

// kubeTestRemote returns a kube:// remote whose pinned kubeconfig points at an admin
// server answering with handler.
func kubeTestRemote(t *testing.T, name string, handler http.HandlerFunc) bouineapi.Remote {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return bouineapi.Remote{
		Name:       name,
		Server:     "kube://prod/" + name + ":9000",
		Token:      "remote-token",
		Kubeconfig: writeKubeconfigForServer(t, srv.URL),
	}
}

// serveVersion answers every request with a version payload carrying version.
func serveVersion(version string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"version":%q,"commit":"abc","date":"today"}`, version)
	}
}

func TestClientForRemote(t *testing.T) {
	t.Run("direct server", func(t *testing.T) {
		remote := bouineapi.Remote{Name: "edge", Server: "edge.example.net:9000", Token: "edge-token"}

		client, err := ClientForRemote(context.Background(), remote)

		require.NoError(t, err)
		assert.Equal(t, "http://edge.example.net:9000", client.BaseURL)
		assert.Equal(t, "edge-token", client.Token)
		assert.Nil(t, client.Transport)
	})
	t.Run("kube server", func(t *testing.T) {
		remote := kubeTestRemote(t, "bouine-admin", serveVersion("0.7.0"))

		client, err := ClientForRemote(context.Background(), remote)

		require.NoError(t, err)
		assert.Equal(t, remote.Server, client.BaseURL)
		assert.Equal(t, remote.Token, client.Token)
		assert.NotNil(t, client.Transport)
	})
	t.Run("malformed kube server", func(t *testing.T) {
		remote := bouineapi.Remote{Name: "prod", Server: "kube://prod/bouine-admin"}

		_, err := ClientForRemote(context.Background(), remote)

		require.ErrorContains(t, err, "kube service must include a port")
	})
	t.Run("missing kubeconfig", func(t *testing.T) {
		remote := bouineapi.Remote{
			Name:       "prod",
			Server:     "kube://prod/bouine-admin:9000",
			Kubeconfig: "/no/such/kubeconfig.yaml",
		}

		_, err := ClientForRemote(context.Background(), remote)

		require.ErrorContains(t, err, "/no/such/kubeconfig.yaml")
	})
	t.Run("version probe fails", func(t *testing.T) {
		remote := kubeTestRemote(t, "bouine-admin", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
		})

		_, err := ClientForRemote(context.Background(), remote)

		require.ErrorContains(t, err, "version probe: kube proxy GET /version:")
		assert.Contains(t, err.Error(), `has prevented the request from succeeding`, "the daemon's error text is kept")
	})
	t.Run("version probe cannot reach the daemon", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		srv.Close()
		remote := bouineapi.Remote{
			Name:       "prod",
			Server:     "kube://prod/bouine-admin:9000",
			Kubeconfig: writeKubeconfigForServer(t, srv.URL),
		}

		_, err := ClientForRemote(context.Background(), remote)

		require.ErrorContains(t, err, "version probe: kube proxy GET /version:")
	})
}

func TestRunInvalidationRejectsConflictingSelection(t *testing.T) {
	cmd, _, _ := newGlobalCmd(t, "--remote", "a", "--selector", "tier=edge")

	err := RunInvalidation(cmd, "purge /a", doneFn)

	require.EqualError(t, err, "--remote and --selector are mutually exclusive")
}

func TestRunInvalidationDryRun(t *testing.T) {
	isolateClientEnv(t)
	writeClientConfig(t, loopbackRemotes)
	cmd, stdout, _ := newGlobalCmd(t, "--selector", "tier=edge", "--dry-run")
	var calls atomic.Int32

	err := RunInvalidation(cmd, "purge /a", func(*bouineapi.Client) (ClosureResult, error) {
		calls.Add(1)
		return ClosureResult{}, nil
	})

	require.NoError(t, err)
	assert.Equal(t, "a\tpurge /a\nb\tpurge /a\n", stdout.String())
	assert.Zero(t, calls.Load(), "a dry run sends nothing")
}

func TestRunInvalidationSingleRemote(t *testing.T) {
	isolateClientEnv(t)
	t.Run("prints the legacy line", func(t *testing.T) {
		writeClientConfig(t, loopbackRemotes)
		cmd, stdout, _ := newGlobalCmd(t, "--remote", "a")
		var seen *bouineapi.Client

		err := RunInvalidation(cmd, "purge /a", func(client *bouineapi.Client) (ClosureResult, error) {
			seen = client
			return doneFn(client)
		})

		require.NoError(t, err)
		assert.Equal(t, "done\n", stdout.String())
		require.NotNil(t, seen)
		assert.Equal(t, "http://127.0.0.1:9000", seen.BaseURL)
	})
	t.Run("closure failure", func(t *testing.T) {
		writeClientConfig(t, loopbackRemotes)
		cmd, stdout, _ := newGlobalCmd(t, "--remote", "a")

		err := RunInvalidation(cmd, "purge /a", func(*bouineapi.Client) (ClosureResult, error) {
			return ClosureResult{}, errors.New("boom")
		})

		assert.EqualError(t, err, "boom")
		assert.Empty(t, stdout.String())
	})
	t.Run("client failure", func(t *testing.T) {
		writeClientConfig(t, `
remotes:
  - name: kube1
    server: kube://prod/bouine-admin:9000
    kubeconfig: /no/such/kubeconfig.yaml
`)
		cmd, stdout, _ := newGlobalCmd(t, "--remote", "kube1")

		err := RunInvalidation(cmd, "purge /a", doneFn)

		require.ErrorContains(t, err, "/no/such/kubeconfig.yaml")
		assert.Empty(t, stdout.String())
	})
}

func TestRunInvalidationRefusesPlaintextWrites(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_SHARED_TOKEN", "shared-token")
	writeClientConfig(t, `
remotes:
  - name: a
    server: 127.0.0.1:9000
    token-env: BOUINE_TEST_SHARED_TOKEN
    labels: {tier: edge}
  - name: edge
    server: edge.example.net:9000
    token-env: BOUINE_TEST_SHARED_TOKEN
    labels: {tier: edge}
`)
	cmd, stdout, stderr := newGlobalCmd(t, "--selector", "tier=edge")
	var calls atomic.Int32

	err := RunInvalidation(cmd, "purge /a", func(client *bouineapi.Client) (ClosureResult, error) {
		calls.Add(1)
		return doneFn(client)
	})

	require.ErrorContains(t, err, `refusing plaintext write to non-loopback remote "edge.example.net:9000"`)
	assert.Equal(t, "warning: remotes a, edge share the same credential value; a single leak fans out to all of them\n",
		stderr.String())
	assert.Empty(t, stdout.String())
	assert.Zero(t, calls.Load(), "no remote is touched before every remote passes the transport check")
}

// TestRunInvalidationHonorsAllowInsecureFromFile pins that the setting reaches the transport
// check once the entry is converted (ADR-0076): the remote that opted in is written to.
func TestRunInvalidationHonorsAllowInsecureFromFile(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_SHARED_TOKEN", "shared-token")
	writeClientConfig(t, `
remotes:
  - name: edge
    server: edge.example.net:9000
    token-env: BOUINE_TEST_SHARED_TOKEN
    allow-insecure: true
`)
	cmd, stdout, stderr := newGlobalCmd(t, "--remote", "edge")

	err := RunInvalidation(cmd, "purge /a", doneFn)

	require.NoError(t, err)
	assert.Equal(t, "done\n", stdout.String())
	assert.Empty(t, stderr.String())
}

// TestRunInvalidationReportsMissingCredential pins that a remote without its credential is
// reported before anything is sent, instead of being tried without a token.
func TestRunInvalidationReportsMissingCredential(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_SHARED_TOKEN", "")
	writeClientConfig(t, `
remotes:
  - name: edge
    server: 127.0.0.1:9000
    token-env: BOUINE_TEST_SHARED_TOKEN
`)
	cmd, stdout, _ := newGlobalCmd(t, "--remote", "edge")
	var calls atomic.Int32

	err := RunInvalidation(cmd, "purge /a", func(*bouineapi.Client) (ClosureResult, error) {
		calls.Add(1)
		return doneFn(nil)
	})

	assert.EqualError(t, err, `remote "edge": environment variable BOUINE_TEST_SHARED_TOKEN is not set`)
	assert.Zero(t, calls.Load())
	assert.Empty(t, stdout.String())
}

func TestRunInvalidationFanoutText(t *testing.T) {
	cases := []struct {
		name string
		fail bool
		err  string
	}{
		{name: "every remote succeeds"},
		{name: "one remote fails", fail: true, err: "fan-out: 1 of 2 remotes failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isolateClientEnv(t)
			writeClientConfig(t, loopbackRemotes)
			cmd, stdout, stderr := newGlobalCmd(t, "--selector", "tier=edge")

			err := RunInvalidation(cmd, "purge /a", func(client *bouineapi.Client) (ClosureResult, error) {
				if tc.fail && strings.HasSuffix(client.BaseURL, ":9001") {
					return ClosureResult{}, errors.New("boom")
				}
				return doneFn(client)
			})

			if tc.fail {
				assert.EqualError(t, err, tc.err)
				assert.Equal(t, "a\tdone\nb\tERROR: boom\n", stdout.String())
				assert.Equal(t, "b: boom\n", stderr.String())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "a\tdone\nb\tdone\n", stdout.String())
			assert.Empty(t, stderr.String())
		})
	}
}

func TestRunInvalidationFanoutJSON(t *testing.T) {
	t.Run("every remote succeeds", func(t *testing.T) {
		isolateClientEnv(t)
		writeClientConfig(t, loopbackRemotes)
		cmd, stdout, stderr := newGlobalCmd(t, "--selector", "tier=edge", "--format", FormatJSON)

		err := RunInvalidation(cmd, "purge /a", doneFn)

		require.NoError(t, err)
		assert.Equal(t, []outcomeJSON{
			{Remote: "a", OK: true, Result: map[string]any{"status": "done"}},
			{Remote: "b", OK: true, Result: map[string]any{"status": "done"}},
		}, decodeOutcomes(t, stdout.String()))
		assert.Empty(t, stderr.String())
	})
	t.Run("closure failure", func(t *testing.T) {
		isolateClientEnv(t)
		writeClientConfig(t, loopbackRemotes)
		cmd, stdout, stderr := newGlobalCmd(t, "--selector", "tier=edge", "--format", FormatJSON)

		err := RunInvalidation(cmd, "purge /a", func(client *bouineapi.Client) (ClosureResult, error) {
			if strings.HasSuffix(client.BaseURL, ":9001") {
				return ClosureResult{}, errors.New("boom")
			}
			return doneFn(client)
		})

		assert.EqualError(t, err, "fan-out: 1 of 2 remotes failed")
		assert.Equal(t, []outcomeJSON{
			{Remote: "a", OK: true, Result: map[string]any{"status": "done"}},
			{Remote: "b", OK: false, Error: "boom"},
		}, decodeOutcomes(t, stdout.String()))
		assert.Equal(t, "b: boom\n", stderr.String())
	})
	t.Run("client failure", func(t *testing.T) {
		isolateClientEnv(t)
		writeClientConfig(t, `
remotes:
  - name: a
    server: 127.0.0.1:9000
    labels: {tier: edge}
  - name: kube1
    server: kube://prod/bouine-admin:9000
    kubeconfig: /no/such/kubeconfig.yaml
    labels: {tier: edge}
`)
		cmd, stdout, stderr := newGlobalCmd(t, "--selector", "tier=edge", "--format", FormatJSON)

		err := RunInvalidation(cmd, "purge /a", doneFn)

		assert.EqualError(t, err, "fan-out: 1 of 2 remotes failed")
		outcomes := decodeOutcomes(t, stdout.String())
		require.Len(t, outcomes, 2)
		assert.Equal(t, outcomeJSON{Remote: "a", OK: true, Result: map[string]any{"status": "done"}}, outcomes[0])
		failed := outcomes[1]
		assert.Equal(t, "kube1", failed.Remote)
		assert.False(t, failed.OK)
		assert.Contains(t, failed.Error, "/no/such/kubeconfig.yaml")
		assert.Contains(t, stderr.String(), "kube1: load kubeconfig: ")
	})
	t.Run("unsupported format", func(t *testing.T) {
		isolateClientEnv(t)
		writeClientConfig(t, loopbackRemotes)
		cmd, stdout, _ := newGlobalCmd(t, "--selector", "tier=edge", "--format", "yaml")

		err := RunInvalidation(cmd, "purge /a", doneFn)

		require.ErrorContains(t, err, `invalid --format "yaml"`)
		assert.Empty(t, stdout.String())
	})
	t.Run("unmarshalable outcome", func(t *testing.T) {
		isolateClientEnv(t)
		writeClientConfig(t, loopbackRemotes)
		cmd, stdout, _ := newGlobalCmd(t, "--selector", "tier=edge", "--format", FormatJSON)

		err := RunInvalidation(cmd, "purge /a", func(*bouineapi.Client) (ClosureResult, error) {
			return ClosureResult{Payload: math.NaN()}, nil
		})

		require.ErrorContains(t, err, "marshal outcomes:")
		assert.Empty(t, stdout.String(), "a half-written array is never printed")
	})
}

// decodeOutcomes parses the multi-remote JSON array printed on stdout.
func decodeOutcomes(t *testing.T, out string) []outcomeJSON {
	t.Helper()
	var outcomes []outcomeJSON
	require.NoError(t, json.Unmarshal([]byte(out), &outcomes))
	return outcomes
}

func TestVersionAtLeastShortVersions(t *testing.T) {
	t.Parallel()
	assert.True(t, versionAtLeast("v1"))
	assert.False(t, versionAtLeast("0.7"), "two components against a three-component minimum")
	assert.False(t, versionAtLeast("0"))
}

func TestVersionAtLeastRejectsNonNumericPrefix(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		version string
	}{
		{name: "empty"},
		{name: "letter", version: "x.7.0"},
		{name: "sign", version: "-1.0.0"},
		{name: "dot", version: ".7.0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.False(t, versionAtLeast(tc.version))
		})
	}
}
