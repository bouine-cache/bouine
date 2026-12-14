package initcmd

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
)

func TestExitCode(t *testing.T) {
	assert.Equal(t, cli.ExitOK, cli.ExitCode(nil))
	assert.Equal(t, cli.ExitError, cli.ExitCode(errors.New("boom")))
	assert.Equal(t, cli.ExitPartial, cli.ExitCode(cli.ExitWith(cli.ExitPartial, errors.New("partial"))))
	assert.Equal(t, cli.ExitTransient, cli.ExitCode(cli.ExitWith(cli.ExitTransient, errors.New("down"))))
	assert.Equal(t, cli.ExitLocal, cli.ExitCode(cli.ExitWith(cli.ExitLocal, errors.New("fs"))))
	assert.Equal(t, cli.ExitUsage, cli.ExitCode(cli.ExitWith(cli.ExitUsage, errors.New("usage"))))
}

func TestInitEntryCarriesDiscoveredContext(t *testing.T) {
	cand := initCandidate{Name: "prod-eu", Server: "kube://cache/bouine-admin:9000", Context: "prod-eu", Labels: map[string]string{"context": "prod-eu"}}
	entry, err := buildEntryNonInteractive(cand, initOptions{})
	require.NoError(t, err)
	assert.Equal(t, "prod-eu", entry.Context)
}

func TestInitEntryCarriesDiscoveredKubeconfig(t *testing.T) {
	cand := initCandidate{
		Name:       "innerspace",
		Server:     "kube://thylong-innerspace/bouine-admin:9000",
		Context:    "default",
		Kubeconfig: "/Users/x/infra/kubeconfig-innerspace.yaml",
	}
	entry, err := buildEntryNonInteractive(cand, initOptions{})
	require.NoError(t, err)
	assert.Equal(t, "/Users/x/infra/kubeconfig-innerspace.yaml", entry.Kubeconfig)
}

func TestInitNonInteractiveForceWritesDespiteFailure(t *testing.T) {
	t.Setenv("BOUINE_TOKEN_DEAD", "x")
	remotes := filepath.Join(t.TempDir(), "remotes.yaml")
	_, err := runInitCmd(t, "init", "--non-interactive", "--name", "dead",
		"--server", "127.0.0.1:1", "--force", "--remotes-file", remotes)
	require.Error(t, err)
	assert.Equal(t, cli.ExitPartial, cli.ExitCode(err))
	rf, loadErr := cli.LoadRemotesFile(remotes)
	require.NoError(t, loadErr)
	require.Len(t, rf.Remotes, 1)
	assert.Equal(t, "dead", rf.CurrentRemote)
}

func TestInitNonInteractiveIdempotentUpsert(t *testing.T) {
	srv := fakeAdmin(t)
	t.Setenv("BOUINE_TOKEN_A", "x")
	remotes := filepath.Join(t.TempDir(), "remotes.yaml")
	args := []string{"init", "--non-interactive", "--name", "a", "--server", hostPort(t, srv), "--remotes-file", remotes}
	_, err := runInitCmd(t, args...)
	require.NoError(t, err)
	_, err = runInitCmd(t, append(args, "--labels", "v=2")...)
	require.NoError(t, err)

	rf, err := cli.LoadRemotesFile(remotes)
	require.NoError(t, err)
	require.Len(t, rf.Remotes, 1, "re-run must upsert, not duplicate")
	assert.Equal(t, map[string]string{"v": "2"}, rf.Remotes[0].Labels)
}

func TestInitNonInteractiveJSONNoSecrets(t *testing.T) {
	srv := fakeAdmin(t)
	t.Setenv("BOUINE_TOKEN_JSON", "topsecret")
	remotes := filepath.Join(t.TempDir(), "remotes.yaml")

	out, err := runInitCmd(t, "init", "--non-interactive", "--name", "json",
		"--server", hostPort(t, srv), "--format", "json", "--remotes-file", remotes)
	require.NoError(t, err)
	assert.NotContains(t, out, "topsecret")

	var report initReport
	require.NoError(t, json.Unmarshal([]byte(out), &report))
	assert.Equal(t, remotes, report.File)
	assert.Equal(t, "json", report.CurrentRemote)
	require.Len(t, report.Remotes, 1)
	assert.Equal(t, "json", report.Remotes[0].Name)
	assert.True(t, report.Remotes[0].Verified)
	assert.Equal(t, 1, report.Remotes[0].Peers)
	assert.Equal(t, "env:BOUINE_TOKEN_JSON", report.Remotes[0].Cred)
}

func TestInitNonInteractiveManualRemote(t *testing.T) {
	srv := fakeAdmin(t)
	t.Setenv(envInitTokenEnv, "") // ensure clean env
	t.Setenv("BOUINE_TOKEN_TEST", "secret-value")
	remotes := filepath.Join(t.TempDir(), "bouine", "remotes.yaml")

	out, err := runInitCmd(t, "init", "--non-interactive",
		"--name", "test", "--server", hostPort(t, srv),
		"--labels", "tier=edge,region=eu",
		"--remotes-file", remotes)
	require.NoError(t, err)
	assert.Equal(t, cli.ExitOK, cli.ExitCode(err))
	assert.Contains(t, out, "test")
	assert.Contains(t, out, "1 peers")
	assert.NotContains(t, out, "secret-value", "token value must never appear in output")

	rf, err := cli.LoadRemotesFile(remotes)
	require.NoError(t, err)
	require.Len(t, rf.Remotes, 1)
	assert.Equal(t, "test", rf.Remotes[0].Name)
	assert.Equal(t, hostPort(t, srv), rf.Remotes[0].Server)
	assert.Equal(t, "BOUINE_TOKEN_TEST", rf.Remotes[0].TokenEnv, "default token-env derived from name")
	assert.Equal(t, map[string]string{"tier": "edge", "region": "eu"}, rf.Remotes[0].Labels)
	assert.Equal(t, "test", rf.CurrentRemote)

	fi, err := os.Stat(remotes)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

func TestInitNonInteractiveTokenFile(t *testing.T) {
	srv := fakeAdmin(t)
	t.Setenv(cli.EnvToken, "file-secret") // BOUINE_TOKEN
	dir := t.TempDir()
	remotes := filepath.Join(dir, "remotes.yaml")
	tokenFile := filepath.Join(dir, "prod.token")

	_, err := runInitCmd(t, "init", "--non-interactive", "--name", "prod",
		"--server", hostPort(t, srv), "--token-file", tokenFile, "--remotes-file", remotes)
	require.NoError(t, err)

	fi, err := os.Stat(tokenFile)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	data, err := os.ReadFile(tokenFile)
	require.NoError(t, err)
	assert.Equal(t, "file-secret\n", string(data))

	rf, err := cli.LoadRemotesFile(remotes)
	require.NoError(t, err)
	assert.Equal(t, tokenFile, rf.Remotes[0].TokenFile)
	assert.Empty(t, rf.Remotes[0].TokenEnv)
}

func TestInitNonInteractiveVerifyFailureWritesNothing(t *testing.T) {
	t.Setenv("BOUINE_TOKEN_DEAD", "x")
	remotes := filepath.Join(t.TempDir(), "remotes.yaml")
	// nothing listens on this port
	out, err := runInitCmd(t, "init", "--non-interactive", "--name", "dead",
		"--server", "127.0.0.1:1", "--remotes-file", remotes)
	require.Error(t, err)
	assert.Equal(t, cli.ExitTransient, cli.ExitCode(err))
	// the refusal must say why, not just count
	assert.Contains(t, out, "dead: verification failed:")
	assert.Contains(t, out, "connection refused")
	assert.Contains(t, out, "is it running?", "the cause/remedy hint must print with the raw error")
	assert.Contains(t, out, "remotes file:", "the per-remote report prints to stdout on the refusal too")
	_, statErr := os.Stat(remotes)
	assert.True(t, errors.Is(statErr, os.ErrNotExist), "nothing must be written without --force")
}

func TestInitUsageErrors(t *testing.T) {
	remotes := filepath.Join(t.TempDir(), "remotes.yaml")

	// no input at all in non-interactive mode
	_, err := runInitCmd(t, "init", "--non-interactive", "--remotes-file", remotes)
	require.Error(t, err)
	assert.Equal(t, cli.ExitUsage, cli.ExitCode(err))

	// --name without --server
	_, err = runInitCmd(t, "init", "--non-interactive", "--name", "x", "--remotes-file", remotes)
	require.Error(t, err)
	assert.Equal(t, cli.ExitUsage, cli.ExitCode(err))

	// --token-env and --token-file together
	srv := fakeAdmin(t)
	_, err = runInitCmd(t, "init", "--non-interactive", "--name", "x",
		"--server", hostPort(t, srv), "--token-env", "A", "--token-file", "/tmp/t",
		"--remotes-file", remotes)
	require.Error(t, err)
	assert.Equal(t, cli.ExitUsage, cli.ExitCode(err))

	// bad kubeconfig path
	_, err = runInitCmd(t, "init", "--non-interactive", "--scan-kubeconfig",
		"--kubeconfig", filepath.Join(t.TempDir(), "missing"), "--remotes-file", remotes)
	require.Error(t, err)
	assert.Equal(t, cli.ExitLocal, cli.ExitCode(err))
}

func TestInitUnknownFlagIsUsageExit(t *testing.T) {
	fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
	parseErr := fs.Parse([]string{"--bogus"})
	require.Error(t, parseErr)
	assert.Equal(t, cli.ExitUsage, cli.ExitCode(parseErr))
}

func fakeAdmin(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"version":"0.7.0","commit":"abc","date":"today"}`))
	})
	mux.HandleFunc("/v1/status", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"node":{"name":"n0"}}`))
	})
	mux.HandleFunc("/v1/cluster/peers", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[{"name":"n0","addr":"10.0.0.1:9001","version":"0.7.0","joined_at":"2026-01-01T00:00:00Z"}]`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func hostPort(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	return strings.TrimPrefix(srv.URL, "http://")
}

func runInitCmd(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := &cobra.Command{Use: "bouine", SilenceUsage: true, SilenceErrors: true}
	cli.AddGlobalFlags(root)
	root.AddCommand(New())
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs(args)
	err := root.Execute()
	return out.String(), err
}

func TestInitNonInteractiveJSONRefusalPrintsReport(t *testing.T) {
	t.Setenv("BOUINE_TOKEN_DEAD", "x")
	var out, errOut bytes.Buffer
	root := &cobra.Command{Use: "bouine", SilenceUsage: true, SilenceErrors: true}
	cli.AddGlobalFlags(root)
	root.AddCommand(New())
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs([]string{"init", "--non-interactive", "--name", "dead",
		"--server", "127.0.0.1:1", "--format", "json",
		"--remotes-file", filepath.Join(t.TempDir(), "remotes.yaml")})
	err := root.Execute()
	require.Error(t, err)
	assert.Equal(t, cli.ExitTransient, cli.ExitCode(err))

	// --format json is the agent-safe contract: the report must be
	// parseable on stdout even when nothing is written (exit 4).
	var report initReport
	require.NoError(t, json.Unmarshal(out.Bytes(), &report), "stdout:"+out.String())
	require.Len(t, report.Remotes, 1)
	assert.Equal(t, "dead", report.Remotes[0].Name)
	assert.False(t, report.Remotes[0].Verified)
	assert.NotEmpty(t, report.Remotes[0].Error)
	assert.NotEmpty(t, report.Remotes[0].Hint, "the cause/remedy hint is part of the payload")
}

func TestInitReportPeersFailureOnVerifiedRemote(t *testing.T) {
	var buf bytes.Buffer
	root := &cobra.Command{Use: "bouine", SilenceUsage: true, SilenceErrors: true}
	cli.AddGlobalFlags(root)
	root.AddCommand(New())
	root.SetOut(&buf)
	root.SetErr(&buf)
	r := &initRunner{cmd: root, out: &buf, errOut: &buf}
	results := []initRemoteResult{{Name: "a", Server: "kube://c/s:9000", Cred: "env:X", Verified: true, Error: "peers probe failed"}}
	require.NoError(t, r.report(root, "/tmp/remotes.yaml", "a", results, 0))
	assert.Contains(t, buf.String(), "OK (peers unreachable: peers probe failed)",
		"a failed smoke test on a verified remote must not print plain OK")
}
