package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

func writeRemotes(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "remotes.yaml")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func TestResolveRemotes_Conflicts(t *testing.T) {
	rf := testfile.Write(t, "remotes.yaml", `
current-remote: edge
remotes:
  - {name: edge, server: edge:9000, labels: {tier: edge}}
  - {name: shield, server: shield:9000, labels: {tier: shield}}
`)
	t.Setenv("BOUINE_SERVER", "")
	t.Setenv("BOUINE_REMOTES_FILE", rf)

	_, _, err := run(t, "purge", "http://x/", "--remote", "edge", "-l", "tier=edge")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mutually exclusive")

	_, _, err = run(t, "purge", "http://x/", "--remote", "nope")
	require.ErrorContains(t, err, "unknown remote")

	_, _, err = run(t, "purge", "http://x/", "-l", "tier=nope")
	require.ErrorContains(t, err, "matched no remotes")
}

func TestResolveRemotes_ServerPlusRemoteFansOut(t *testing.T) {
	rf := testfile.Write(t, "remotes.yaml", `
remotes:
  - {name: edge, server: edge:9000, labels: {tier: edge}}
`)
	t.Setenv("BOUINE_SERVER", "")
	t.Setenv("BOUINE_REMOTES_FILE", rf)
	out, _, err := run(t, "purge", "http://x/", "--dry-run", "--server", "a:1", "--remote", "edge")
	require.NoError(t, err)
	assert.Contains(t, out, "adhoc")
	assert.Contains(t, out, "edge")
}

func TestResolveRemotes_SelectorFanout(t *testing.T) {
	t.Setenv("BOUINE_SERVER", "")
	rf := testfile.Write(t, "remotes.yaml", `
remotes:
  - {name: edge-eu, server: e1:9000, labels: {tier: edge, region: eu}}
  - {name: edge-us, server: e2:9000, labels: {tier: edge, region: us}}
  - {name: shield, server: s:9000, labels: {tier: shield}}
`)
	t.Setenv("BOUINE_SERVER", "")
	t.Setenv("BOUINE_REMOTES_FILE", rf)

	srv := stubAdmin(t)
	_ = srv
	root := Root()
	root.SetArgs([]string{"purge", "http://x/", "-l", "tier=edge", "--dry-run"})
	var stdout strings.Builder
	root.SetOut(&stdout)
	require.NoError(t, root.Execute())
	got := stdout.String()
	assert.Contains(t, got, "edge-eu\tpurge http://x/")
	assert.Contains(t, got, "edge-us\tpurge http://x/")
	assert.NotContains(t, got, "shield")
}

func TestFanout_MiddleFailureExit1(t *testing.T) {
	good := stubAdmin(t)
	rf := testfile.Write(t, "remotes.yaml", "remotes:\n"+
		"  - {name: a, server: "+good+", labels: {g: one}}\n"+
		"  - {name: b, server: 127.0.0.1:1, labels: {g: one}}\n"+
		"  - {name: c, server: "+good+", labels: {g: one}}\n")
	t.Setenv("BOUINE_SERVER", "")
	t.Setenv("BOUINE_REMOTES_FILE", rf)

	root := Root()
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
	root := Root()
	var stdout strings.Builder
	root.SetOut(&stdout)
	root.SetArgs([]string{"purge", "http://x/", "--server", srv})
	require.NoError(t, root.Execute())
	assert.Equal(t, "purged\n", stdout.String())

	root = Root()
	stdout.Reset()
	root.SetOut(&stdout)
	root.SetArgs([]string{"purge", "http://x/", "--server", srv, "--format", "json"})
	require.NoError(t, root.Execute())
	assert.JSONEq(t, `{"status":"purged"}`, stdout.String())
}

func TestRemoteCmd_ListUseDelete(t *testing.T) {
	rf := testfile.Write(t, "remotes.yaml", `# my remotes
current-remote: ""
remotes:
  - {name: edge, server: edge:9000, labels: {tier: edge}}
  - {name: shield, server: shield:9000}
`)
	t.Setenv("BOUINE_REMOTES_FILE", rf)

	out, _, err := run(t, "remote")
	require.NoError(t, err)
	assert.Contains(t, out, "edge")
	assert.Contains(t, out, "shield")

	_, _, err = run(t, "remote", "use", "edge")
	require.NoError(t, err)
	data, _ := os.ReadFile(rf)
	assert.Contains(t, string(data), `current-remote: "edge"`)
	assert.Contains(t, string(data), "# my remotes", "comments must survive the rewrite")

	_, _, err = run(t, "remote", "delete", "edge")
	require.NoError(t, err)
	rf2, err := cli.LoadRemotesFile(rf)
	require.NoError(t, err)
	assert.Empty(t, rf2.CurrentRemote)
	require.Len(t, rf2.Remotes, 1)
	assert.Equal(t, "shield", rf2.Remotes[0].Name)
}

func TestToRemote_CarriesContext(t *testing.T) {
	e := cli.RemoteEntry{Name: "a", Server: "kube://cache/bouine-admin:9000", Context: "prod-eu", Kubeconfig: "/kc"}
	r, err := e.ToRemote()
	require.NoError(t, err)
	assert.Equal(t, "prod-eu", r.Context)
	assert.Equal(t, "/kc", r.Kubeconfig)
}
