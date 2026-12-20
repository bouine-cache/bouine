package cli

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net/http/httptest"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/testutil/testfile"
)

// newGlobalCmd builds a command carrying the global flags, parsed from args, with
// captured stdout and stderr.
func newGlobalCmd(t *testing.T, args ...string) (*cobra.Command, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	cmd := &cobra.Command{Use: "bouine"}
	AddGlobalFlags(cmd)
	var stdout, stderr bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetErr(&stderr)
	require.NoError(t, cmd.ParseFlags(args))
	return cmd, &stdout, &stderr
}

// mustGlobalCmd builds a parsed command carrying only the global flag defaults.
func mustGlobalCmd(t *testing.T) *cobra.Command {
	t.Helper()
	cmd, _, _ := newGlobalCmd(t)
	return cmd
}

// isolateClientEnv clears every environment variable the package reads and points the
// config directory at an empty directory.
func isolateClientEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{EnvServer, EnvToken, envFormat, envConfigFile, envRemotesFile} {
		t.Setenv(name, "")
	}
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
}

// writeClientConfig writes the remotes file and points the client at it.
func writeClientConfig(t *testing.T, content string) string {
	t.Helper()
	path := testfile.Write(t, "config.yaml", content)
	t.Setenv(envConfigFile, path)
	return path
}

// failingWriter rejects every write with err.
type failingWriter struct {
	err error
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestAddGlobalFlags(t *testing.T) {
	cmd := &cobra.Command{}
	AddGlobalFlags(cmd)
	flags := cmd.PersistentFlags()

	cases := []struct {
		name      string
		shorthand string
		defValue  string
	}{
		{name: FlagServer, defValue: DefaultServer},
		{name: FlagToken},
		{name: flagFormat, defValue: FormatText},
		{name: flagRemotesFile},
		{name: flagConfigFile},
		{name: FlagRemote},
		{name: FlagSelector, shorthand: "l"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			flag := flags.Lookup(tc.name)
			require.NotNil(t, flag)
			assert.Equal(t, tc.shorthand, flag.Shorthand)
			assert.Equal(t, tc.defValue, flag.DefValue)
		})
	}
	t.Run(FlagDryRun, func(t *testing.T) {
		flag := flags.Lookup(FlagDryRun)
		require.NotNil(t, flag)
		assert.Equal(t, "false", flag.DefValue)
	})
}

func TestLookupFlag(t *testing.T) {
	root := &cobra.Command{Use: "bouine"}
	AddGlobalFlags(root)
	root.Flags().String("root-only", "", "")
	child := &cobra.Command{Use: "child"}
	child.Flags().String("child-only", "", "")
	leaf := &cobra.Command{Use: "leaf"}
	root.AddCommand(child)
	child.AddCommand(leaf)

	assert.NotNil(t, LookupFlag(root, FlagServer), "persistent flag of the command itself")
	assert.NotNil(t, LookupFlag(root, "root-only"), "local flag")
	assert.NotNil(t, LookupFlag(child, "child-only"), "local flag of a child")
	assert.NotNil(t, LookupFlag(leaf, FlagServer), "persistent flag of a grandparent")
	assert.NotNil(t, LookupFlag(leaf, FlagToken), "another persistent flag of the same ancestor")
	assert.Nil(t, LookupFlag(leaf, "no-such-flag"))
}

func TestFlagOrEnv(t *testing.T) {
	const env = "BOUINE_TEST_PICK"
	t.Setenv(env, "")
	cmd, _, _ := newGlobalCmd(t)
	assert.Equal(t, "def", FlagOrEnv(cmd, FlagServer, env, "def"), "unset flag and empty env give the default")

	t.Setenv(env, "from-env")
	assert.Equal(t, "from-env", FlagOrEnv(cmd, FlagServer, env, "def"), "env beats the default")
	assert.Equal(t, "from-env", FlagOrEnv(cmd, "no-such-flag", env, "def"), "an unknown flag falls to env")

	require.NoError(t, cmd.Flags().Set(FlagServer, "from-flag"))
	assert.Equal(t, "from-flag", FlagOrEnv(cmd, FlagServer, env, "def"), "flag beats env")

	require.NoError(t, cmd.Flags().Set(FlagServer, ""))
	assert.Equal(t, "", FlagOrEnv(cmd, FlagServer, env, "def"), "an explicitly emptied flag beats env and default")
}

func TestOutputFormat(t *testing.T) {
	t.Run("default is text", func(t *testing.T) {
		t.Setenv(envFormat, "")
		cmd, _, _ := newGlobalCmd(t)
		format, err := OutputFormat(cmd)
		require.NoError(t, err)
		assert.Equal(t, FormatText, format)
	})
	t.Run("env", func(t *testing.T) {
		t.Setenv(envFormat, FormatJSON)
		cmd, _, _ := newGlobalCmd(t)
		format, err := OutputFormat(cmd)
		require.NoError(t, err)
		assert.Equal(t, FormatJSON, format)
	})
	t.Run("flag beats env", func(t *testing.T) {
		t.Setenv(envFormat, FormatJSON)
		cmd, _, _ := newGlobalCmd(t, "--format", FormatText)
		format, err := OutputFormat(cmd)
		require.NoError(t, err)
		assert.Equal(t, FormatText, format)
	})
	t.Run("unsupported value", func(t *testing.T) {
		cmd, _, _ := newGlobalCmd(t, "--format", "yaml")
		_, err := OutputFormat(cmd)
		require.ErrorContains(t, err, `invalid --format "yaml"`)
	})
}

func TestPrintResult(t *testing.T) {
	type payload struct {
		Status string `json:"status"`
	}
	body := payload{Status: "purged"}

	t.Run("text", func(t *testing.T) {
		cmd, stdout, _ := newGlobalCmd(t)
		require.NoError(t, PrintResult(cmd, "purged", body))
		assert.Equal(t, "purged\n", stdout.String())
	})
	t.Run("json", func(t *testing.T) {
		cmd, stdout, _ := newGlobalCmd(t, "--format", FormatJSON)
		require.NoError(t, PrintResult(cmd, "purged", body))
		assert.Equal(t, "{\n  \"status\": \"purged\"\n}\n", stdout.String())
	})
	t.Run("unsupported format", func(t *testing.T) {
		cmd, stdout, _ := newGlobalCmd(t, "--format", "yaml")
		require.Error(t, PrintResult(cmd, "purged", body))
		assert.Empty(t, stdout.String())
	})
	t.Run("unmarshalable payload", func(t *testing.T) {
		cmd, stdout, _ := newGlobalCmd(t, "--format", FormatJSON)
		err := PrintResult(cmd, "purged", math.NaN())
		require.ErrorContains(t, err, "marshal result:")
		assert.Empty(t, stdout.String())
	})
	t.Run("write failure", func(t *testing.T) {
		cause := errors.New("stdout closed")
		cmd, _, _ := newGlobalCmd(t)
		cmd.SetOut(failingWriter{err: cause})
		assert.ErrorIs(t, PrintResult(cmd, "purged", body), cause)

		cmd, _, _ = newGlobalCmd(t, "--format", FormatJSON)
		cmd.SetOut(failingWriter{err: cause})
		assert.ErrorIs(t, PrintResult(cmd, "purged", body), cause)
	})
}

func TestAdminClientServerFlagSkipsRemotesFile(t *testing.T) {
	t.Setenv(EnvServer, "env.example:9000")
	t.Setenv(envConfigFile, t.TempDir())
	cmd, _, _ := newGlobalCmd(t, "--server", "flag.example:9000", "--token", "flag-token")

	client, err := AdminClient(t.Context(), cmd)

	require.NoError(t, err, "an explicit --server never reads the remotes file")
	assert.Equal(t, "http://flag.example:9000", client.BaseURL)
	assert.Equal(t, "flag-token", client.Token)
	assert.Nil(t, client.Transport)
}

func TestAdminClientServerFromEnv(t *testing.T) {
	t.Setenv(EnvServer, "env.example:9000")
	t.Setenv(EnvToken, "env-token")
	t.Setenv(envConfigFile, t.TempDir())

	client, err := AdminClient(t.Context(), mustGlobalCmd(t))

	require.NoError(t, err)
	assert.Equal(t, "http://env.example:9000", client.BaseURL)
	assert.Equal(t, "env-token", client.Token)
}

func TestAdminClientUnreadableRemotesFile(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv(envConfigFile, t.TempDir())

	_, err := AdminClient(t.Context(), mustGlobalCmd(t))

	require.ErrorContains(t, err, "read remotes file")
}

func TestAdminClientDefaultRemote(t *testing.T) {
	isolateClientEnv(t)
	t.Run("without token", func(t *testing.T) {
		t.Setenv(EnvToken, "")

		client, err := AdminClient(t.Context(), mustGlobalCmd(t))

		require.NoError(t, err)
		assert.Equal(t, "http://"+DefaultServer, client.BaseURL)
		assert.Empty(t, client.Token)
	})
	t.Run("token from env", func(t *testing.T) {
		t.Setenv(EnvToken, "env-token")

		client, err := AdminClient(t.Context(), mustGlobalCmd(t))

		require.NoError(t, err)
		assert.Equal(t, "http://"+DefaultServer, client.BaseURL)
		assert.Equal(t, "env-token", client.Token)
	})
}

func TestAdminClientCurrentRemote(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_REMOTE_TOKEN", "remote-token")
	const entry = "current-remote: prod\nremotes:\n  - name: prod\n    server: %s\n    token-env: BOUINE_TEST_REMOTE_TOKEN\n%s"

	t.Run("plain server", func(t *testing.T) {
		writeClientConfig(t, fmt.Sprintf(entry, "10.0.0.5:9000", ""))

		client, err := AdminClient(t.Context(), mustGlobalCmd(t))

		require.NoError(t, err)
		assert.Equal(t, "http://10.0.0.5:9000", client.BaseURL)
		assert.Equal(t, "remote-token", client.Token)
		assert.Nil(t, client.Transport)
	})
	t.Run("kube server", func(t *testing.T) {
		srv := httptest.NewServer(serveVersion("0.7.0"))
		t.Cleanup(srv.Close)
		server := "kube://cache/bouine-admin:9000"
		pin := fmt.Sprintf("    kubeconfig: %q\n", writeKubeconfigForServer(t, srv.URL))
		writeClientConfig(t, fmt.Sprintf(entry, server, pin))

		client, err := AdminClient(t.Context(), mustGlobalCmd(t))

		require.NoError(t, err)
		assert.Equal(t, server, client.BaseURL)
		assert.Equal(t, "remote-token", client.Token)
		assert.NotNil(t, client.Transport)
	})
	t.Run("kube server of a daemon too old for the proxy", func(t *testing.T) {
		srv := httptest.NewServer(serveVersion("0.6.9"))
		t.Cleanup(srv.Close)
		pin := fmt.Sprintf("    kubeconfig: %q\n", writeKubeconfigForServer(t, srv.URL))
		writeClientConfig(t, fmt.Sprintf(entry, "kube://cache/bouine-admin:9000", pin))

		_, err := AdminClient(t.Context(), mustGlobalCmd(t))

		assert.EqualError(t, err, "daemon 0.6.9 predates the services/proxy support (needs >= 0.7.0)")
	})
	t.Run("malformed kube server", func(t *testing.T) {
		writeClientConfig(t, fmt.Sprintf(entry, "kube://cache/bouine-admin", ""))

		_, err := AdminClient(t.Context(), mustGlobalCmd(t))

		require.ErrorContains(t, err, "kube service must include a port")
	})
}

// TestAdminWriteClient pins the transport check of the commands that change a server: they
// select the server as AdminClient does, and a write over plain HTTP to a server outside the
// loopback interface is refused unless the remote sets allow-insecure.
func TestAdminWriteClient(t *testing.T) {
	isolateClientEnv(t)
	t.Setenv("BOUINE_TEST_REMOTE_TOKEN", "remote-token")
	const entry = "current-remote: prod\nremotes:\n  - name: prod\n" +
		"    server: %s\n    token-env: BOUINE_TEST_REMOTE_TOKEN\n%s"
	const refusal = `refusing plaintext write to non-loopback remote "10.0.0.5:9000": ` +
		`use https:// or a kube:// remote, or set allow-insecure: true on the remote`
	plain := fmt.Sprintf(entry, "10.0.0.5:9000", "")
	secure := fmt.Sprintf(entry, "https://10.0.0.5:9000", "")
	allowed := fmt.Sprintf(entry, "10.0.0.5:9000", "    allow-insecure: true\n")

	cases := []struct {
		name    string
		args    []string
		env     string
		file    string
		baseURL string
		err     string
	}{
		{name: "local default", baseURL: "http://" + DefaultServer},
		{name: "--server over plain HTTP", args: []string{"--server", "10.0.0.5:9000"}, err: refusal},
		{name: "$BOUINE_SERVER over plain HTTP", env: "10.0.0.5:9000", err: refusal},
		{
			name:    "--server over HTTPS",
			args:    []string{"--server", "https://10.0.0.5:9000"},
			baseURL: "https://10.0.0.5:9000",
		},
		{name: "current remote over plain HTTP", file: plain, err: refusal},
		{
			name:    "current remote over plain HTTP with allow-insecure",
			file:    allowed,
			baseURL: "http://10.0.0.5:9000",
		},
		{name: "current remote over HTTPS", file: secure, baseURL: "https://10.0.0.5:9000"},
		{
			name: "remote named with --remote",
			args: []string{"--remote", "prod"},
			file: plain,
			err:  refusal,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvServer, tc.env)
			if tc.file != "" {
				writeClientConfig(t, tc.file)
			}
			cmd, _, _ := newGlobalCmd(t, tc.args...)

			c, err := AdminWriteClient(t.Context(), cmd)

			if tc.err != "" {
				assert.EqualError(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.baseURL, c.BaseURL)
		})
	}

	t.Run("a remote that cannot be used is an error", func(t *testing.T) {
		cmd, _, _ := newGlobalCmd(t, "--remote", "prod")

		_, err := AdminWriteClient(t.Context(), cmd)

		assert.ErrorContains(t, err, `unknown remote "prod" not found`)
	})
	t.Run("an unreadable remotes file is an error", func(t *testing.T) {
		t.Setenv(envConfigFile, t.TempDir())
		cmd, _, _ := newGlobalCmd(t, "--remote", "prod")

		_, err := AdminWriteClient(t.Context(), cmd)

		assert.ErrorContains(t, err, "read remotes file: ")
	})

	t.Run("the same server serves a read", func(t *testing.T) {
		writeClientConfig(t, fmt.Sprintf(entry, "10.0.0.5:9000", ""))

		c, err := AdminClient(t.Context(), mustGlobalCmd(t))

		require.NoError(t, err)
		assert.Equal(t, "http://10.0.0.5:9000", c.BaseURL)
	})
}

// TestAdminClientServerForms pins that --server takes the same addresses for these commands as
// for purge, ban and refresh: a host:port, an http:// or https:// URL, or a kube:// address.
func TestAdminClientServerForms(t *testing.T) {
	isolateClientEnv(t)
	srv := httptest.NewServer(serveVersion("0.7.0"))
	t.Cleanup(srv.Close)
	t.Setenv("KUBECONFIG", writeKubeconfigForServer(t, srv.URL))

	cases := []struct {
		server  string
		baseURL string
		kube    bool
	}{
		{server: "edge.example.net:9000", baseURL: "http://edge.example.net:9000"},
		{server: "http://edge.example.net:9000", baseURL: "http://edge.example.net:9000"},
		{server: "https://edge.example.net:9000", baseURL: "https://edge.example.net:9000"},
		{server: "kube://prod/bouine-admin:9000", baseURL: "kube://prod/bouine-admin:9000", kube: true},
	}
	for _, tc := range cases {
		t.Run(tc.server, func(t *testing.T) {
			cmd, _, _ := newGlobalCmd(t, "--server", tc.server)
			c, err := AdminClient(t.Context(), cmd)

			require.NoError(t, err)
			assert.Equal(t, tc.baseURL, c.BaseURL)
			assert.Equal(t, tc.kube, c.Transport != nil)
		})
	}
}
