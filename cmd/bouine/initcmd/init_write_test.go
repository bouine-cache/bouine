package initcmd

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
)

func TestUpsertRemoteEntryNewFile(t *testing.T) {
	out, err := upsertRemoteEntry(nil, cli.RemoteEntry{
		Name: "prod", Server: "kube://cache/bouine-admin:9000", TokenEnv: "BOUINE_TOKEN_PROD",
		Labels: map[string]string{"tier": "edge"},
	}, "prod")
	require.NoError(t, err)

	rf, err := cli.LoadRemotesFile(writeTemp(t, out))
	require.NoError(t, err)
	require.Equal(t, "prod", rf.CurrentRemote)
	require.Len(t, rf.Remotes, 1)
	assert.Equal(t, "kube://cache/bouine-admin:9000", rf.Remotes[0].Server)
	assert.Equal(t, "BOUINE_TOKEN_PROD", rf.Remotes[0].TokenEnv)
	assert.Equal(t, map[string]string{"tier": "edge"}, rf.Remotes[0].Labels)
}

func TestUpsertRemoteEntryReplacesAndPreservesComments(t *testing.T) {
	original := `# operator notes
current-remote: old
remotes:
  # keep me
  - name: old
    server: 127.0.0.1:9000
  - name: keep
    server: 10.0.0.1:9000
`
	data, err := upsertRemoteEntry([]byte(original), cli.RemoteEntry{
		Name: "old", Server: "https://edge.example.net:9000", TokenFile: "/tmp/x.token",
	}, "")
	require.NoError(t, err)
	s := string(data)
	assert.Contains(t, s, "# operator notes")
	assert.Contains(t, s, "# keep me")
	assert.Contains(t, s, "name: keep")
	assert.Contains(t, s, "https://edge.example.net:9000")
	assert.NotContains(t, s, "127.0.0.1:9000")

	rf, err := cli.LoadRemotesFile(writeTemp(t, data))
	require.NoError(t, err)
	require.Len(t, rf.Remotes, 2)
	assert.Equal(t, "old", rf.CurrentRemote)
}

func TestUpsertRemoteEntryPreservesExistingPins(t *testing.T) {
	pinned := []byte(`current-remote: innerspace
remotes:
  - name: innerspace
    server: kube://thylong-innerspace/bouine-admin:9000
    context: default
    kubeconfig: /infra/kubeconfig-innerspace.yaml
    token-file: /x/.config/bouine/innerspace.token
`)
	// A manual --server re-run (labels, credential) carries no pins: it
	// must not silently drop what the discovery run pinned (#967).
	out, err := upsertRemoteEntry(pinned, cli.RemoteEntry{
		Name: "innerspace", Server: "kube://thylong-innerspace/bouine-admin:9000", TokenEnv: "BOUINE_TOKEN_INNERSPACE",
	}, "")
	require.NoError(t, err)
	rf, err := cli.LoadRemotesFile(writeTemp(t, out))
	require.NoError(t, err)
	require.Len(t, rf.Remotes, 1)
	assert.Equal(t, "default", rf.Remotes[0].Context, "same-server upsert keeps the context pin")
	assert.Equal(t, "/infra/kubeconfig-innerspace.yaml", rf.Remotes[0].Kubeconfig, "same-server upsert keeps the kubeconfig pin")

	// A discovery re-run that sets new pins wins.
	out, err = upsertRemoteEntry(out, cli.RemoteEntry{
		Name: "innerspace", Server: "kube://thylong-innerspace/bouine-admin:9000",
		Context: "other", Kubeconfig: "/new/kc.yaml", TokenEnv: "BOUINE_TOKEN_INNERSPACE",
	}, "")
	require.NoError(t, err)
	rf, err = cli.LoadRemotesFile(writeTemp(t, out))
	require.NoError(t, err)
	assert.Equal(t, "other", rf.Remotes[0].Context)
	assert.Equal(t, "/new/kc.yaml", rf.Remotes[0].Kubeconfig)

	// Repointing the server drops the stale pins of another cluster.
	out, err = upsertRemoteEntry(out, cli.RemoteEntry{
		Name: "innerspace", Server: "kube://other-ns/bouine-admin:9000", TokenEnv: "BOUINE_TOKEN_INNERSPACE",
	}, "")
	require.NoError(t, err)
	rf, err = cli.LoadRemotesFile(writeTemp(t, out))
	require.NoError(t, err)
	assert.Empty(t, rf.Remotes[0].Context)
	assert.Empty(t, rf.Remotes[0].Kubeconfig)
}

func TestUpsertRemoteEntryIdempotent(t *testing.T) {
	entry := cli.RemoteEntry{Name: "a", Server: "127.0.0.1:9000"}
	data, err := upsertRemoteEntry(nil, entry, "a")
	require.NoError(t, err)
	data, err = upsertRemoteEntry(data, cli.RemoteEntry{Name: "a", Server: "10.0.0.1:9000", Labels: map[string]string{"x": "y"}}, "a")
	require.NoError(t, err)
	rf, err := cli.LoadRemotesFile(writeTemp(t, data))
	require.NoError(t, err)
	require.Len(t, rf.Remotes, 1)
	assert.Equal(t, "10.0.0.1:9000", rf.Remotes[0].Server)
	assert.Equal(t, map[string]string{"x": "y"}, rf.Remotes[0].Labels)
}

func TestUpsertRemoteEntryRejectsNonMappingRoot(t *testing.T) {
	_, err := upsertRemoteEntry([]byte("- just\n- a\n- list\n"), cli.RemoteEntry{Name: "a", Server: "s"}, "")
	require.Error(t, err)
}

func TestWriteRemotesAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "remotes.yaml")

	payload, err := upsertRemoteEntry(nil, cli.RemoteEntry{Name: "a", Server: "127.0.0.1:9000"}, "a")
	require.NoError(t, err)
	require.NoError(t, writeRemotesAtomic(path, payload, true))

	fi, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())

	// second write keeps a backup of the first generation
	payload2, err := upsertRemoteEntry(payload, cli.RemoteEntry{Name: "b", Server: "10.0.0.1:9000"}, "b")
	require.NoError(t, err)
	require.NoError(t, writeRemotesAtomic(path, payload2, true))
	bak, err := os.ReadFile(path + ".bak")
	require.NoError(t, err)
	assert.Contains(t, string(bak), "name: a")

	rf, err := cli.LoadRemotesFile(path)
	require.NoError(t, err)
	assert.Len(t, rf.Remotes, 2)
	assert.Equal(t, "b", rf.CurrentRemote)
}

func TestWriteRemotesAtomicRejectsInvalidPayloadAndKeepsOriginal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "remotes.yaml")
	good, err := upsertRemoteEntry(nil, cli.RemoteEntry{Name: "a", Server: "127.0.0.1:9000"}, "a")
	require.NoError(t, err)
	require.NoError(t, writeRemotesAtomic(path, good, true))

	bad := []byte("remotes:\n  - name: dup\n    server: x:1\n  - name: dup\n    server: y:2\n")
	err = writeRemotesAtomic(path, bad, true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate remote name")

	still, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	assert.Equal(t, good, still, "invalid payload must not touch the existing file")
}

func TestWriteRemotesAtomicConcurrent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "remotes.yaml")
	payload, err := upsertRemoteEntry(nil, cli.RemoteEntry{Name: "a", Server: "127.0.0.1:9000"}, "a")
	require.NoError(t, err)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := writeRemotesAtomic(path, payload, false); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	rf, err := cli.LoadRemotesFile(path)
	require.NoError(t, err)
	assert.Len(t, rf.Remotes, 1)
}

func TestUpdateRemotesFileConcurrentNoLostUpdates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "remotes.yaml")
	names := []string{"a", "b", "c", "d", "e", "f", "g", "h"}
	var wg sync.WaitGroup
	for _, name := range names {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			mutate := func(data []byte) ([]byte, error) {
				return upsertRemoteEntry(data, cli.RemoteEntry{Name: name, Server: "127.0.0.1:9000"}, "")
			}
			if err := updateRemotesFile(path, mutate, false); err != nil {
				t.Error(err)
			}
		}(name)
	}
	wg.Wait()
	rf, err := cli.LoadRemotesFile(path)
	require.NoError(t, err)
	assert.Len(t, rf.Remotes, len(names), "locked read-modify-write must not lose concurrent upserts")
}

func TestUpsertRemoteEntryNullRemotesKey(t *testing.T) {
	data, err := upsertRemoteEntry([]byte("current-remote: \"\"\nremotes:\n"), cli.RemoteEntry{Name: "a", Server: "127.0.0.1:9000"}, "a")
	require.NoError(t, err)
	rf, err := cli.LoadRemotesFile(writeTemp(t, data))
	require.NoError(t, err)
	require.Len(t, rf.Remotes, 1)
	assert.Equal(t, "a", rf.CurrentRemote)
}

func TestWriteTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "prod.token")
	require.NoError(t, createTokenFile(path, "s3cret"))
	fi, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "s3cret\n", string(data))

	// rewriting keeps 0600
	require.NoError(t, overwriteTokenFile(path, "rotated"))
	fi, err = os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

func TestCreateTokenFileNoOverwrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prod.token")
	require.NoError(t, createTokenFile(path, "first"))

	// createTokenFile must never truncate an existing token file (issue #972)
	err := createTokenFile(path, "second")
	require.ErrorIs(t, err, errTokenFileExists)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "first\n", string(data))

	require.NoError(t, overwriteTokenFile(path, "second"))
	data, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "second\n", string(data))
	fi, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), fi.Mode().Perm())
}

func TestExpandHome(t *testing.T) {
	home, err := os.UserHomeDir()
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(home, "secrets", "prod.token"), expandHome("~/secrets/prod.token"))
	assert.Equal(t, home, expandHome("~"))
	assert.Equal(t, "/abs/path.token", expandHome("/abs/path.token"))
	assert.Equal(t, "rel/path.token", expandHome("rel/path.token"))
	assert.Equal(t, "$BOUINE_TOKENS/prod", expandHome("$BOUINE_TOKENS/prod"))
}

func TestValidateEntries(t *testing.T) {
	entries := []cli.RemoteEntry{{Name: "a", Server: "s"}, {Name: "b", Server: "s"}}
	require.NoError(t, validateEntries(entries, nil))

	err := validateEntries(nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no remotes selected")

	err = validateEntries([]cli.RemoteEntry{{Name: " ", Server: "s"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "name must not be empty")

	err = validateEntries([]cli.RemoteEntry{{Name: "a", Server: "s"}, {Name: "a", Server: "s2"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `duplicate remote name "a"`)

	err = validateEntries([]cli.RemoteEntry{{Name: "a", Server: ""}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "has no server")

	err = validateEntries([]cli.RemoteEntry{{Name: "a", Server: "https://x", Context: "ctx"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not kube://")

	err = validateEntries([]cli.RemoteEntry{{Name: "a", Server: "https://x", Kubeconfig: "/kc"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not kube://")

	pendings := []pendingTokenWrite{{name: "a", path: "/t/x.token", token: "t1"}, {name: "b", path: "/t/x.token", token: "t2"}}
	err = validateEntries(entries, pendings)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "more than one remote")

	// a pasted path colliding with another remote's existing token file
	withFile := []cli.RemoteEntry{{Name: "a", Server: "s", TokenFile: "/t/x.token"}, {Name: "b", Server: "s"}}
	err = validateEntries(withFile, []pendingTokenWrite{{name: "b", path: "/t/x.token", token: "t"}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `both "a" and "b"`)

	// the pending's own entry pointing at the same path is fine
	own := []cli.RemoteEntry{{Name: "a", Server: "s", TokenFile: "/t/x.token"}}
	require.NoError(t, validateEntries(own, []pendingTokenWrite{{name: "a", path: "/t/x.token", token: "t"}}))
}

func TestNormalizeTokenPath(t *testing.T) {
	t.Setenv("BOUINE_TOKENS", "/run/secrets")
	home, err := os.UserHomeDir()
	require.NoError(t, err)
	// resolveToken runs os.ExpandEnv on the stored path at use time, so
	// the prompt must expand env vars: written path == stored path.
	assert.Equal(t, "/run/secrets/prod.token", normalizeTokenPath("  $BOUINE_TOKENS/prod.token "))
	assert.Equal(t, filepath.Join(home, "t.token"), normalizeTokenPath("~/t.token"))
	assert.Equal(t, "/abs/t.token", normalizeTokenPath("/abs/t.token"))
	// relative paths are absolutized: the stored path must resolve from
	// any cwd at use time, not just the init cwd
	cwd, err := os.Getwd()
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(cwd, "rel", "t.token"), normalizeTokenPath("rel/t.token"))
}

func TestWarnIfTokenFileUnusable(t *testing.T) {
	dir := t.TempDir()
	var buf bytes.Buffer

	missing := filepath.Join(dir, "missing.token")
	warnIfTokenFileUnusable(&buf, missing)
	assert.Contains(t, buf.String(), "not readable yet")

	buf.Reset()
	loose := filepath.Join(dir, "loose.token")
	require.NoError(t, os.WriteFile(loose, []byte("x"), 0o644))
	warnIfTokenFileUnusable(&buf, loose)
	assert.Contains(t, buf.String(), "0644")
	assert.Contains(t, buf.String(), "0600")

	buf.Reset()
	tight := filepath.Join(dir, "tight.token")
	require.NoError(t, os.WriteFile(tight, []byte("x"), 0o600))
	warnIfTokenFileUnusable(&buf, tight)
	assert.Empty(t, buf.String())
}

func TestValidateRemotes(t *testing.T) {
	rf := &cli.RemotesFile{Remotes: []cli.RemoteEntry{{Name: "a", Server: "s", TokenEnv: "X", TokenFile: "f"}}}
	err := cli.ValidateRemotes(rf, "test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "both token-env and token-file")

	rf = &cli.RemotesFile{Remotes: []cli.RemoteEntry{{Name: "", Server: "s"}}}
	require.Error(t, cli.ValidateRemotes(rf, "test"))
}

func writeTemp(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "remotes.yaml")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	return path
}
