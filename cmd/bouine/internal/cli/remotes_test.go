package cli

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

func TestLoadRemotesFile_Validation(t *testing.T) {
	t.Parallel()
	base := `
remotes:
  - name: edge
    server: edge.example.net:9000
    token-env: BOUINE_TOKEN_EDGE
    labels: {tier: edge}
`
	t.Run("valid", func(t *testing.T) {
		rf, err := LoadRemotesFile(testfile.Write(t, "remotes.yaml", base))
		require.NoError(t, err)
		require.Len(t, rf.Remotes, 1)
		assert.Equal(t, "edge", rf.Remotes[0].Name)
	})
	t.Run("missing file is fine", func(t *testing.T) {
		rf, err := LoadRemotesFile(filepath.Join(t.TempDir(), "nope.yaml"))
		require.NoError(t, err)
		assert.Empty(t, rf.Remotes)
	})
	t.Run("malformed", func(t *testing.T) {
		_, err := LoadRemotesFile(testfile.Write(t, "remotes.yaml", "remotes: [not yaml"))
		require.Error(t, err)
	})
	t.Run("duplicate names", func(t *testing.T) {
		_, err := LoadRemotesFile(testfile.Write(t, "remotes.yaml", `
remotes:
  - {name: a, server: a:1}
  - {name: a, server: b:1}
`))
		require.ErrorContains(t, err, "duplicate")
	})
	t.Run("both credential kinds", func(t *testing.T) {
		_, err := LoadRemotesFile(testfile.Write(t, "remotes.yaml", `
remotes:
  - {name: a, server: a:1, token-env: X, token-file: /tmp/x}
`))
		require.ErrorContains(t, err, "both token-env and token-file")
	})
}

func TestResolveToken_TokenFilePerms(t *testing.T) {
	dir := t.TempDir()
	loose := filepath.Join(dir, "loose.token")
	require.NoError(t, os.WriteFile(loose, []byte("secret"), 0o644))
	_, err := RemoteEntry{Name: "x", TokenFile: loose}.resolveToken()
	require.ErrorContains(t, err, "0600")

	tight := filepath.Join(dir, "tight.token")
	require.NoError(t, os.WriteFile(tight, []byte("secret\n"), 0o600))
	tok, err := RemoteEntry{Name: "x", TokenFile: tight}.resolveToken()
	require.NoError(t, err)
	assert.Equal(t, "secret", tok)

	t.Setenv("MY_TOK", "envtok")
	tok, err = RemoteEntry{Name: "x", TokenEnv: "MY_TOK"}.resolveToken()
	require.NoError(t, err)
	assert.Equal(t, "envtok", tok)

	_, err = RemoteEntry{Name: "x", TokenEnv: "MISSING_VAR_XYZ"}.resolveToken()
	require.ErrorContains(t, err, "not set")
}

func TestResolveToken_MissingFileNamesThePath(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.token")
	_, err := RemoteEntry{Name: "x", TokenFile: missing}.resolveToken()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "token file "+missing+" is missing")
	assert.NotContains(t, err.Error(), "stat token file", "the path must not appear twice in one message")
}

func TestCheckWriteTransport(t *testing.T) {
	t.Parallel()
	require.NoError(t, checkWriteTransport("127.0.0.1:9000", false))
	require.NoError(t, checkWriteTransport("[::1]:9000", false))
	require.NoError(t, checkWriteTransport("https://edge:9000", false))
	require.Error(t, checkWriteTransport("edge.example.net:9000", false))
	require.NoError(t, checkWriteTransport("edge.example.net:9000", true))
}

func TestParseKubeServer(t *testing.T) {
	t.Parallel()
	ns, svc, port, err := parseKubeServer("kube://cache/bouine-admin:9000")
	require.NoError(t, err)
	assert.Equal(t, "cache", ns)
	assert.Equal(t, "bouine-admin", svc)
	assert.Equal(t, 9000, port)

	_, _, _, err = parseKubeServer("http://x:1")
	require.Error(t, err)
	_, _, _, err = parseKubeServer("kube://cache/svc")
	require.Error(t, err)
	_, _, _, err = parseKubeServer("kube://cache/svc:abc")
	require.Error(t, err)
}

func TestVersionAtLeast(t *testing.T) {
	t.Parallel()
	assert.True(t, versionAtLeast("dev"))
	assert.True(t, versionAtLeast("0.7.0"))
	assert.True(t, versionAtLeast("v0.7.1"))
	assert.True(t, versionAtLeast("0.8.0"))
	assert.True(t, versionAtLeast("0.8.0-rc1"))
	assert.True(t, versionAtLeast("0.8.0+build"))
	assert.False(t, versionAtLeast("0.6.7"))
	assert.False(t, versionAtLeast("v0.6.7"))
	assert.False(t, versionAtLeast("pre-0.8.0"))
	assert.False(t, versionAtLeast("pre-pr-968-e5d97255c3a1"))

	// the gate must tell an unparseable version from a too-old one:
	// "predates the services/proxy support" would be a lie for a
	// custom build tag
	assert.True(t, daemonVersionKnown("dev"))
	assert.True(t, daemonVersionKnown("0.6.9"))
	assert.True(t, daemonVersionKnown("v0.8.0-rc1"))
	assert.False(t, daemonVersionKnown("pre-bouine-2025"))
	assert.False(t, daemonVersionKnown(""))
}

func TestConfigFilePath_PrefersConfigYaml(t *testing.T) {
	dir := t.TempDir()
	bouineDir := filepath.Join(dir, "bouine")
	require.NoError(t, os.MkdirAll(bouineDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bouineDir, "config.yaml"), []byte("remotes: []"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(bouineDir, "remotes.yaml"), []byte("remotes: []"), 0o600))
	t.Setenv("XDG_CONFIG_HOME", dir)

	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	assert.Equal(t, filepath.Join(bouineDir, "config.yaml"), ConfigFilePath(cmd))
}

func TestConfigFilePath_FallsBackToLegacyRemotesYaml(t *testing.T) {
	dir := t.TempDir()
	bouineDir := filepath.Join(dir, "bouine")
	require.NoError(t, os.MkdirAll(bouineDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bouineDir, "remotes.yaml"), []byte("remotes: []"), 0o600))
	t.Setenv("XDG_CONFIG_HOME", dir)

	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	assert.Equal(t, filepath.Join(bouineDir, "remotes.yaml"), ConfigFilePath(cmd))
}

func TestConfigFilePath_NoFilesReturnsConfigYaml(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)

	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	assert.Equal(t, filepath.Join(dir, "bouine", "config.yaml"), ConfigFilePath(cmd))
}

func TestAdminClient_UsesCurrentRemoteWhenNoServerFlag(t *testing.T) {
	dir := t.TempDir()
	kc := writeTestKubeconfig(t, dir)
	cfgDir := t.TempDir()
	bouineDir := filepath.Join(cfgDir, "bouine")
	require.NoError(t, os.MkdirAll(bouineDir, 0o755))
	token := "test-token-123"
	cfg := `current-remote: prod
remotes:
  - name: prod
    server: 10.0.0.5:9000
    token-env: BOUINE_TEST_TOKEN
`
	_ = token
	require.NoError(t, os.WriteFile(filepath.Join(bouineDir, "config.yaml"), []byte(cfg), 0o600))
	t.Setenv("XDG_CONFIG_HOME", cfgDir)
	t.Setenv("BOUINE_TEST_TOKEN", token)
	t.Setenv("KUBECONFIG", kc)
	t.Setenv("BOUINE_SERVER", "")

	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	require.NoError(t, cmd.ParseFlags([]string{}))

	c, err := AdminClient(cmd)
	require.NoError(t, err)
	assert.Equal(t, "http://10.0.0.5:9000", c.BaseURL)
	assert.Equal(t, token, c.Token)
}

func TestAdminClient_FallsBackToDefaultWithoutConfig(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("BOUINE_SERVER", "")

	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	require.NoError(t, cmd.ParseFlags([]string{}))

	c, err := AdminClient(cmd)
	require.NoError(t, err)
	assert.Equal(t, "http://"+DefaultServer, c.BaseURL)
}

func TestAdminClient_UnusableCurrentRemoteIsAnError(t *testing.T) {
	buildCmd := func(cfg string) *cobra.Command {
		t.Helper()
		cfgDir := t.TempDir()
		bouineDir := filepath.Join(cfgDir, "bouine")
		require.NoError(t, os.MkdirAll(bouineDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(bouineDir, "config.yaml"), []byte(cfg), 0o600))
		t.Setenv("XDG_CONFIG_HOME", cfgDir)
		t.Setenv("BOUINE_SERVER", "")
		cmd := &cobra.Command{}
		AddGlobalFlags(cmd)
		require.NoError(t, cmd.ParseFlags([]string{}))
		return cmd
	}

	// kube:// remote whose pinned kubeconfig is missing: the transport
	// error must surface, not silently degrade to a fasthttp client
	// that would fail with "unsupported protocol \"kube\"".
	_, err := AdminClient(buildCmd(`current-remote: prod
remotes:
  - name: prod
    server: kube://cache/bouine-admin:9000
    context: default
    kubeconfig: /no/such/kubeconfig.yaml
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "/no/such/kubeconfig.yaml")

	// Unresolvable token reference: no silent fall-back to the local
	// daemon, which would query the wrong deployment.
	_, err = AdminClient(buildCmd(`current-remote: prod
remotes:
  - name: prod
    server: 10.0.0.5:9000
    token-env: BOUINE_TOKEN_MISSING_XYZ
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "BOUINE_TOKEN_MISSING_XYZ")

	// current-remote naming a nonexistent entry: same honesty as
	// findRemote on the fan-out path.
	_, err = AdminClient(buildCmd(`current-remote: ghost
remotes:
  - name: prod
    server: 10.0.0.5:9000
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), `current-remote "ghost" not found`)
}

func TestValidateRemotes_ContextRequiresKubeServer(t *testing.T) {
	rf := &RemotesFile{Remotes: []RemoteEntry{{Name: "a", Server: "10.0.0.1:9000", Context: "prod-eu"}}}
	err := ValidateRemotes(rf, "test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "context but its server is not kube://")

	rf = &RemotesFile{Remotes: []RemoteEntry{{Name: "a", Server: "kube://cache/bouine-admin:9000", Context: "prod-eu"}}}
	require.NoError(t, ValidateRemotes(rf, "test"))
}

func TestValidateRemotes_KubeconfigRequiresKubeServer(t *testing.T) {
	rf := &RemotesFile{Remotes: []RemoteEntry{{Name: "a", Server: "10.0.0.1:9000", Kubeconfig: "/kc"}}}
	err := ValidateRemotes(rf, "test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "kubeconfig but its server is not kube://")

	rf = &RemotesFile{Remotes: []RemoteEntry{{Name: "a", Server: "kube://cache/bouine-admin:9000", Context: "prod-eu", Kubeconfig: "/kc"}}}
	require.NoError(t, ValidateRemotes(rf, "test"))
}
