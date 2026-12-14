package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/valyala/fasthttp"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/cmd/bouine/cluster"
	"github.com/bouine-cache/bouine/cmd/bouine/config"
	"github.com/bouine-cache/bouine/cmd/bouine/purge"
	"github.com/bouine-cache/bouine/internal/testutil/fasthttptest"
)

func TestNewPurgeCmd(t *testing.T) {
	t.Parallel()
	c := purge.New()
	require.NotNil(t, c)
	assert.Equal(t, "purge <url>", c.Use)
}

func TestNewBanCmd(t *testing.T) {
	t.Parallel()
	c := purge.NewBan()
	require.NotNil(t, c)
	assert.Equal(t, "ban <predicate>", c.Use)
}

func TestNewRefreshCmd(t *testing.T) {
	t.Parallel()
	c := purge.NewRefresh()
	require.NotNil(t, c)
	assert.Equal(t, "refresh <url>", c.Use)
}

func TestNewCompletionCmd(t *testing.T) {
	t.Parallel()
	c := newCompletionCmd()
	require.NotNil(t, c)
	assert.Equal(t, "completion [shell]", c.Use)
}

func TestNewConfigCmd(t *testing.T) {
	t.Parallel()
	c := config.New()
	require.NotNil(t, c)
	assert.Equal(t, "config", c.Use)
}

func TestNewClusterCmd(t *testing.T) {
	t.Parallel()
	c := cluster.New()
	require.NotNil(t, c)
	assert.Equal(t, "cluster", c.Use)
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
	root := Root()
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
	root := Root()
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
	root := Root()
	root.SetArgs([]string{"ban", "invalid_predicate", "--server", "127.0.0.1:9999"})
	err := root.Execute()
	require.Error(t, err)
}

func TestBanCmd_UnknownKey(t *testing.T) {
	t.Parallel()
	root := Root()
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
	root := Root()
	root.SetArgs([]string{"refresh", "http://example.com/page", "--server", addr})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "ok")
}

func TestConfigValidateCmd_Valid(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "bouine.yaml")
	err := os.WriteFile(cfgPath, []byte("listen:\n  http: \":0\"\n  admin: \":0\"\n"), 0o600)
	require.NoError(t, err)

	root := Root()
	root.SetArgs([]string{"config", "validate", cfgPath})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err = root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "config is valid")
}

func TestConfigValidateCmd_Invalid(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"config", "validate", "/nonexistent/config.yaml"})
	err := root.Execute()
	require.Error(t, err)
}

func TestConfigSchemaCmd(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"config", "schema"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

func TestCompletionCmd_Bash(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"completion", "bash"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

func TestCompletionCmd_Zsh(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"completion", "zsh"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

func TestCompletionCmd_Fish(t *testing.T) {
	t.Parallel()
	root := Root()
	root.SetArgs([]string{"completion", "fish"})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.NotEmpty(t, stdout.String())
}

func TestClusterPeersCmd_Exec(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		assert.Equal(t, "/v1/cluster/peers", string(ctx.Path()))
		ctx.Response.Header.Set("Content-Type", "application/json")
		_, _ = ctx.Write([]byte(`[{"name":"node1","addr":"10.0.0.1:7946"}]`))
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := Root()
	root.SetArgs([]string{"cluster", "peers", "--server", addr})
	var stdout bytes.Buffer
	root.SetOut(&stdout)
	err := root.Execute()
	require.NoError(t, err)
	assert.Contains(t, stdout.String(), "node1")
}

func TestClusterPeersCmd_ServerError(t *testing.T) {
	t.Parallel()
	originSrv := fasthttptest.NewServer(t, func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusInternalServerError)
	})
	defer originSrv.Close()

	addr := originSrv.Addr
	root := Root()
	root.SetArgs([]string{"cluster", "peers", "--server", addr})
	err := root.Execute()
	require.Error(t, err)
}
