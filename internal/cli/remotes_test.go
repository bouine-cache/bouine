package cli

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/bouine-cache/bouine/internal/testutil/testfile"
	"github.com/bouine-cache/bouine/pkg/client"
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
	isolateClientEnv(t)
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
	isolateClientEnv(t)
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
	isolateClientEnv(t)
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)

	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	assert.Equal(t, filepath.Join(dir, "bouine", "config.yaml"), ConfigFilePath(cmd))
}

func TestAdminClient_UsesCurrentRemoteWhenNoServerFlag(t *testing.T) {
	isolateClientEnv(t)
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

	c, err := AdminClient(t.Context(), cmd)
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

	c, err := AdminClient(t.Context(), cmd)
	require.NoError(t, err)
	assert.Equal(t, "http://"+DefaultServer, c.BaseURL)
}

func TestAdminClient_UnusableCurrentRemoteIsAnError(t *testing.T) {
	isolateClientEnv(t)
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
	_, err := AdminClient(t.Context(), buildCmd(`current-remote: prod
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
	_, err = AdminClient(t.Context(), buildCmd(`current-remote: prod
remotes:
  - name: prod
    server: 10.0.0.5:9000
    token-env: BOUINE_TOKEN_MISSING_XYZ
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "BOUINE_TOKEN_MISSING_XYZ")

	// current-remote naming a nonexistent entry: same honesty as
	// findRemote on the fan-out path.
	_, err = AdminClient(t.Context(), buildCmd(`current-remote: ghost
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

func TestRemotesFilePathFollowsConfigFilePath(t *testing.T) {
	isolateClientEnv(t)
	path := writeClientConfig(t, "remotes: []\n")

	assert.Equal(t, path, RemotesFilePath(mustGlobalCmd(t)))
	assert.Equal(t, path, ConfigFilePath(mustGlobalCmd(t)))
}

func TestConfigFilePathSources(t *testing.T) {
	isolateClientEnv(t)
	cases := []struct {
		name string
		args []string
		env  map[string]string
		path string
	}{
		{name: "remotes-file flag", args: []string{"--remotes-file", "/x/flag.yaml"}, path: "/x/flag.yaml"},
		{name: "remotes-file flag beats config-file flag",
			args: []string{"--remotes-file", "/x/flag.yaml", "--config-file", "/x/other.yaml"}, path: "/x/flag.yaml"},
		{name: "config-file flag", args: []string{"--config-file", "/x/flag.yaml"}, path: "/x/flag.yaml"},
		{name: "config-file env", env: map[string]string{envConfigFile: "/x/env.yaml"}, path: "/x/env.yaml"},
		{name: "remotes-file env", env: map[string]string{envRemotesFile: "/x/env.yaml"}, path: "/x/env.yaml"},
		{name: "remotes-file env beats config-file env",
			env: map[string]string{envConfigFile: "/x/other.yaml", envRemotesFile: "/x/env.yaml"}, path: "/x/env.yaml"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for name, value := range tc.env {
				t.Setenv(name, value)
			}
			cmd, _, _ := newGlobalCmd(t, tc.args...)
			assert.Equal(t, tc.path, ConfigFilePath(cmd))
		})
	}
}

func TestConfigFilePathHomeFallback(t *testing.T) {
	isolateClientEnv(t)
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", "")
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	assert.Equal(t, filepath.Join(home, ".config", "bouine", "config.yaml"), ConfigFilePath(mustGlobalCmd(t)))

	for _, name := range []string{"XDG_CONFIG_HOME", "HOME", "USERPROFILE"} {
		t.Setenv(name, "")
	}
	assert.Empty(t, ConfigFilePath(mustGlobalCmd(t)), "without a home there is no default config path")
}

func TestLoadRemotesFile(t *testing.T) {
	t.Run("no path", func(t *testing.T) {
		rf, err := LoadRemotesFile("")
		require.NoError(t, err)
		assert.Empty(t, rf.Remotes)
		assert.Empty(t, rf.CurrentRemote)
	})
	t.Run("empty file", func(t *testing.T) {
		rf, err := LoadRemotesFile(testfile.Write(t, "config.yaml", ""))
		require.NoError(t, err)
		assert.Empty(t, rf.Remotes)
	})
	t.Run("directory", func(t *testing.T) {
		_, err := LoadRemotesFile(t.TempDir())
		require.ErrorContains(t, err, "read remotes file: ")
	})
	t.Run("parsed", func(t *testing.T) {
		path := testfile.Write(t, "config.yaml", loopbackRemotes+"current-remote: b\n")

		rf, err := LoadRemotesFile(path)

		require.NoError(t, err)
		assert.Equal(t, "b", rf.CurrentRemote)
		require.Len(t, rf.Remotes, 2)
		assert.Equal(t, "a", rf.Remotes[0].Name)
		assert.Equal(t, "b", rf.Remotes[1].Name)
		assert.Equal(t, path, rf.path, "errors name the file that was read")
	})
	t.Run("invalid entry", func(t *testing.T) {
		_, err := LoadRemotesFile(testfile.Write(t, "config.yaml", "remotes:\n  - server: a:1\n"))
		require.ErrorContains(t, err, ": entry without a name")
	})
}

func TestValidateRemotes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		remotes []RemoteEntry
		want    string
	}{
		{name: "entry without a name", remotes: []RemoteEntry{{Server: "a:1"}},
			want: "remotes file cfg: entry without a name"},
		{name: "entry without a server", remotes: []RemoteEntry{{Name: "a"}},
			want: `remotes file cfg: remote "a" has no server`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRemotes(&RemotesFile{Remotes: tc.remotes}, "cfg")
			assert.EqualError(t, err, tc.want)
		})
	}
	t.Run("kube pins on a kube server", func(t *testing.T) {
		entry := RemoteEntry{Name: "a", Server: "kube://prod/bouine-admin:9000", Context: "prod", Kubeconfig: "/kc"}
		assert.NoError(t, ValidateRemotes(&RemotesFile{Remotes: []RemoteEntry{entry}}, "cfg"))
	})
}

func TestResolveTokenTokenFile(t *testing.T) {
	t.Run("unreadable path", func(t *testing.T) {
		tok := RemoteEntry{Name: "x", TokenFile: filepath.Join(testfile.Write(t, "file", "f"), "child")}

		_, err := tok.resolveToken()

		require.ErrorContains(t, err, "token file "+tok.TokenFile+": ", "stat failures are wrapped with the path")
	})
	t.Run("expanded path", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("BOUINE_TEST_TOKEN_DIR", dir)
		tight := filepath.Join(dir, "tight.token")
		require.NoError(t, os.WriteFile(tight, []byte("secret\n"), 0o600))

		token, err := RemoteEntry{Name: "x", TokenFile: "$BOUINE_TEST_TOKEN_DIR/tight.token"}.resolveToken()

		require.NoError(t, err)
		assert.Equal(t, "secret", token)
	})
	t.Run("unreadable content", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("directory mode bits are not 0600 on Windows")
		}
		dir := filepath.Join(t.TempDir(), "0600.token")
		require.NoError(t, os.Mkdir(dir, 0o600))

		_, err := RemoteEntry{Name: "x", TokenFile: dir}.resolveToken()

		require.ErrorContains(t, err, "read token file: ")
	})
}

func TestToRemote(t *testing.T) {
	t.Setenv("BOUINE_TEST_TO_REMOTE_TOKEN", "env-token")

	remote, err := RemoteEntry{
		Name:          "prod",
		Server:        "kube://prod/bouine-admin:9000",
		TokenEnv:      "BOUINE_TEST_TO_REMOTE_TOKEN",
		Context:       "prod",
		Kubeconfig:    "/kc",
		Labels:        map[string]string{"tier": "edge"},
		AllowInsecure: true,
	}.ToRemote()

	require.NoError(t, err)
	assert.Equal(t, client.Remote{
		Name:          "prod",
		Server:        "kube://prod/bouine-admin:9000",
		Token:         "env-token",
		Context:       "prod",
		Kubeconfig:    "/kc",
		Labels:        map[string]string{"tier": "edge"},
		AllowInsecure: true,
	}, remote)
}

func TestFindRemoteReportsMissingCredential(t *testing.T) {
	t.Setenv("BOUINE_TEST_TO_REMOTE_TOKEN", "")
	rf := &RemotesFile{path: "remotes.yaml", Remotes: []RemoteEntry{
		{Name: "edge", Server: "http://10.0.0.5:9000", TokenEnv: "BOUINE_TEST_TO_REMOTE_TOKEN"},
	}}

	_, err := findRemote("edge", rf)

	assert.EqualError(t, err, `remote "edge": environment variable BOUINE_TEST_TO_REMOTE_TOKEN is not set`)
}

// TestAdminClient_UsesNamedRemote pins the order in which a command that talks to one server
// picks it: --remote or --selector ahead of $BOUINE_SERVER and of the file's current-remote.
func TestAdminClient_UsesNamedRemote(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_NAMED_TOKEN", "named-token")
	writeClientConfig(t, `
current-remote: alpha
remotes:
  - name: alpha
    server: 10.0.0.1:9000
  - name: demo
    server: 10.0.0.5:9000
    token-env: BOUINE_TEST_NAMED_TOKEN
    labels: {tier: edge, only: yes}
  - name: other
    server: 10.0.0.6:9000
    labels: {tier: edge}
`)
	t.Setenv(EnvServer, "10.0.0.9:9000")

	cases := []struct {
		name string
		args []string
		want string
		err  string
	}{
		{name: "remote flag beats the environment and the current remote", args: []string{"--remote", "demo"},
			want: "http://10.0.0.5:9000"},
		{name: "selector that matches one remote", args: []string{"--selector", "only=yes"},
			want: "http://10.0.0.5:9000"},
		{name: "selector that matches several remotes", args: []string{"--selector", "tier=edge"},
			err: `selector "tier=edge" matched 2 remotes (demo, other): this command talks to one server, name it with --remote`},
		{name: "selector that matches nothing", args: []string{"--selector", "tier=nope"},
			err: `selector "tier=nope" matched no remotes`},
		{name: "unknown remote", args: []string{"--remote", "ghost"},
			err: `unknown remote "ghost" not found in `},
		{name: "server flag with a remote flag", args: []string{"--server", "10.0.0.9:9000", "--remote", "demo"},
			err: "--server cannot be combined with --remote or --selector"},
		{name: "server flag with a selector flag", args: []string{"--server", "10.0.0.9:9000", "--selector", "only=yes"},
			err: "--server cannot be combined with --remote or --selector"},
		{name: "remote flag with a selector flag", args: []string{"--remote", "demo", "--selector", "only=yes"},
			err: "--remote and --selector are mutually exclusive"},
		{name: "no flag keeps the server from the environment", want: "http://10.0.0.9:9000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd, _, _ := newGlobalCmd(t, tc.args...)

			client, err := AdminClient(t.Context(), cmd)

			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, client.BaseURL)
			if tc.want == "http://10.0.0.5:9000" {
				assert.Equal(t, "named-token", client.Token, "the remote brings its own credential")
			} else {
				assert.Empty(t, client.Token)
			}
		})
	}
}

// TestAdminClient_NamedRemoteWithoutCredentialIsAnError pins that a remote chosen with --remote or
// --selector is never used without its credential.
func TestAdminClient_NamedRemoteWithoutCredentialIsAnError(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_NAMED_TOKEN", "")
	writeClientConfig(t, `
remotes:
  - name: demo
    server: 10.0.0.5:9000
    token-env: BOUINE_TEST_NAMED_TOKEN
    labels: {tier: edge}
`)

	for _, args := range [][]string{{"--remote", "demo"}, {"--selector", "tier=edge"}} {
		cmd, _, _ := newGlobalCmd(t, args...)

		_, err := AdminClient(t.Context(), cmd)

		assert.EqualError(t, err, `remote "demo": environment variable BOUINE_TEST_NAMED_TOKEN is not set`)
	}
}

// TestResolveRemotes_ReportsMissingCredential pins that a named remote without its credential
// stops a fan-out command before any remote is touched, for a fan-out command too.
func TestResolveRemotes_ReportsMissingCredential(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_NAMED_TOKEN", "")
	writeClientConfig(t, `
remotes:
  - name: closed
    server: 127.0.0.1:9000
  - name: demo
    server: 10.0.0.5:9000
    token-env: BOUINE_TEST_NAMED_TOKEN
    labels: {tier: edge}
`)

	for _, args := range [][]string{{"--remote", "demo"}, {"--selector", "tier=edge"}} {
		cmd, _, _ := newGlobalCmd(t, args...)

		remotes, err := ResolveRemotes(cmd)

		require.ErrorContains(t, err, `remote "demo": environment variable BOUINE_TEST_NAMED_TOKEN is not set`)
		assert.Nil(t, remotes)
	}
}

func TestRemotesFileFallback(t *testing.T) {
	t.Parallel()
	out := []client.Remote{{Name: "adhoc"}}
	cause := errors.New("read remotes file: is a directory")

	got, err := remotesFileFallback(out, cause, true, "", "")
	require.NoError(t, err)
	assert.Equal(t, out, got, "an ad-hoc server is not affected by a broken remotes file")

	cases := []struct {
		name     string
		server   bool
		remote   string
		selector string
	}{
		{name: "named remote", server: true, remote: "a"},
		{name: "selector", server: true, selector: "tier=edge"},
		{name: "no ad-hoc server", server: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := remotesFileFallback(out, cause, tc.server, tc.remote, tc.selector)
			assert.ErrorIs(t, err, cause)
			assert.Nil(t, got)
		})
	}
}

// remoteNames lists the names of remotes, in order.
func remoteNames(remotes []client.Remote) []string {
	names := make([]string, 0, len(remotes))
	for _, remote := range remotes {
		names = append(names, remote.Name)
	}
	return names
}

func TestResolveRemotes(t *testing.T) {
	isolateClientEnv(t)
	resolve := func(t *testing.T, args ...string) ([]client.Remote, error) {
		t.Helper()
		cmd, _, _ := newGlobalCmd(t, args...)
		return ResolveRemotes(cmd)
	}

	t.Run("conflicting selection", func(t *testing.T) {
		_, err := resolve(t, "--remote", "a", "--selector", "tier=edge")
		assert.EqualError(t, err, "--remote and --selector are mutually exclusive")
	})
	t.Run("ad-hoc server ignores a broken config file", func(t *testing.T) {
		t.Setenv(envConfigFile, t.TempDir())

		got, err := resolve(t, "--server", "edge.example.net:9000", "--token", "adhoc-token")

		require.NoError(t, err)
		assert.Equal(t, []client.Remote{{Name: "adhoc", Server: "edge.example.net:9000", Token: "adhoc-token"}}, got)
	})
	t.Run("server from env", func(t *testing.T) {
		t.Setenv(EnvServer, "env.example.net:9000")
		t.Setenv(EnvToken, "env-token")

		got, err := resolve(t)

		require.NoError(t, err)
		assert.Equal(t, []client.Remote{{Name: "adhoc", Server: "env.example.net:9000", Token: "env-token"}}, got)
	})
	t.Run("server plus named remote", func(t *testing.T) {
		writeClientConfig(t, loopbackRemotes)
		t.Setenv(EnvServer, "env.example.net:9000")

		got, err := resolve(t, "--remote", "b")

		require.NoError(t, err)
		assert.Equal(t, []string{"adhoc", "b"}, remoteNames(got))
	})
	t.Run("named remote", func(t *testing.T) {
		path := writeClientConfig(t, loopbackRemotes)

		got, err := resolve(t, "--remote", "a")
		require.NoError(t, err)
		assert.Equal(t, []client.Remote{{Name: "a", Server: "127.0.0.1:9000", Labels: map[string]string{"tier": "edge"}}}, got)

		_, err = resolve(t, "--remote", "ghost")
		assert.EqualError(t, err, `unknown remote "ghost" not found in `+path)
	})
	t.Run("selector", func(t *testing.T) {
		writeClientConfig(t, loopbackRemotes)

		got, err := resolve(t, "--selector", "tier=edge")
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, remoteNames(got))

		_, err = resolve(t, "--selector", "tier=core")
		assert.EqualError(t, err, `selector "tier=core" matched no remotes`)
	})
	t.Run("selector reports a remote whose credential is missing", func(t *testing.T) {
		writeClientConfig(t, "remotes:\n  - name: a\n    server: 127.0.0.1:9000\n"+
			"    token-env: BOUINE_TEST_UNSET_TOKEN\n    labels: {tier: edge}\n")

		_, err := resolve(t, "--selector", "tier=edge")

		assert.EqualError(t, err, `remote "a": environment variable BOUINE_TEST_UNSET_TOKEN is not set`)
	})
	t.Run("current-remote", func(t *testing.T) {
		writeClientConfig(t, loopbackRemotes+"current-remote: b\n")

		got, err := resolve(t)

		require.NoError(t, err)
		assert.Equal(t, []string{"b"}, remoteNames(got))
	})
	t.Run("current-remote naming a missing entry", func(t *testing.T) {
		path := writeClientConfig(t, "current-remote: ghost\nremotes:\n  - name: a\n    server: 127.0.0.1:9000\n")

		_, err := resolve(t)

		assert.EqualError(t, err, `current-remote "ghost" not found in `+path)
	})
	t.Run("default remote", func(t *testing.T) {
		got, err := resolve(t)
		require.NoError(t, err)
		assert.Equal(t, []client.Remote{{Name: "default", Server: DefaultServer}}, got)

		t.Setenv(EnvToken, "env-token")
		got, err = resolve(t)
		require.NoError(t, err)
		assert.Equal(t, []client.Remote{{Name: "default", Server: DefaultServer, Token: "env-token"}}, got)
	})
	t.Run("broken config without a server", func(t *testing.T) {
		t.Setenv(envConfigFile, t.TempDir())

		_, err := resolve(t)

		assert.ErrorContains(t, err, "read remotes file: ")
	})
}

func TestCheckWriteTransportSchemes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		server  string
		allowed bool
	}{
		{name: "https", server: "https://edge.example.net:9000", allowed: true},
		{name: "kube", server: "kube://prod/bouine-admin:9000", allowed: true},
		{name: "ipv6 loopback URL", server: "http://[::1]:9000", allowed: true},
		{name: "empty host", server: "http://:9000"},
		{name: "hostless port", server: ":9000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkWriteTransport(tc.server, false)
			if tc.allowed {
				assert.NoError(t, err)
				return
			}
			assert.EqualError(t, err, `refusing plaintext write to non-loopback remote "`+tc.server+
				`": use https:// or a kube:// remote, or set allow-insecure: true on the remote`)
			assert.NoError(t, checkWriteTransport(tc.server, true), "allow-insecure lifts the refusal")
		})
	}
}

func TestWarnDuplicateTokens(t *testing.T) {
	t.Run("nothing shared", func(t *testing.T) {
		cmd, _, stderr := newGlobalCmd(t)
		warnDuplicateTokens(cmd, []client.Remote{{Name: "a", Token: "one"}, {Name: "b", Token: "two"}, {Name: "c"}})
		assert.Empty(t, stderr.String())
	})
	t.Run("shared credential", func(t *testing.T) {
		cmd, _, stderr := newGlobalCmd(t)
		warnDuplicateTokens(cmd, []client.Remote{{Name: "a", Token: "same"}, {Name: "b"}, {Name: "c", Token: "same"}})
		assert.Equal(t,
			"warning: remotes a, c share the same credential value; a single leak fans out to all of them\n",
			stderr.String())
	})
}

func TestCredSource(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "none", CredSource(RemoteEntry{}))
	assert.Equal(t, "env:BOUINE_TOKEN", CredSource(RemoteEntry{TokenEnv: "BOUINE_TOKEN"}))
	assert.Equal(t, "file:/tokens/admin", CredSource(RemoteEntry{TokenFile: "/tokens/admin"}))
	assert.Equal(t, "env:BOUINE_TOKEN",
		CredSource(RemoteEntry{TokenEnv: "BOUINE_TOKEN", TokenFile: "/tokens/admin"}), "env wins when both are set")
}

func TestLabelsString(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "{}", LabelsString(nil))
	assert.Equal(t, "{k=v}", LabelsString(map[string]string{"k": "v"}))

	two := LabelsString(map[string]string{"a": "1", "b": "2"})
	assert.Len(t, two, len("{a=1,b=2}"))
	assert.Contains(t, two, "a=1")
	assert.Contains(t, two, "b=2")
}

func TestMapping(t *testing.T) {
	t.Parallel()
	var doc yaml.Node
	require.NoError(t, yaml.Unmarshal([]byte("current-remote: a\n"), &doc))

	root := Mapping(&doc)

	require.NotNil(t, root)
	assert.Equal(t, yaml.MappingNode, root.Kind)
	assert.Same(t, root, Mapping(root), "a mapping node is returned as is")
	assert.Nil(t, Mapping(&yaml.Node{Kind: yaml.DocumentNode}), "an empty document holds no mapping")
	assert.Nil(t, Mapping(&yaml.Node{Kind: yaml.SequenceNode}))
	assert.Nil(t, Mapping(&yaml.Node{Kind: yaml.ScalarNode, Value: "x"}))
}

func TestSetMappingValue(t *testing.T) {
	t.Parallel()
	var doc yaml.Node
	require.NoError(t, yaml.Unmarshal([]byte("current-remote: a\nremotes: []\n"), &doc))
	root := Mapping(&doc)
	require.NotNil(t, root)

	SetMappingValue(root, "current-remote", "b")
	SetMappingValue(root, "server", "edge:9000")

	require.Len(t, root.Content, 6, "two original pairs plus the added pair")
	assert.Equal(t, "b", root.Content[1].Value, "an existing key keeps its position")
	assert.Equal(t, "server", root.Content[4].Value)
	assert.Equal(t, "edge:9000", root.Content[5].Value)
}
