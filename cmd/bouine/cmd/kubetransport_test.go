package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeTestKubeconfig(t *testing.T, dir string) string {
	t.Helper()
	kc := `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
    insecure-skip-tls-verify: true
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user:
    token: abc
`
	path := filepath.Join(dir, "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(kc), 0o600))
	return path
}

func TestNewKubeTransport_BuildsRESTClient(t *testing.T) {
	dir := t.TempDir()
	kc := writeTestKubeconfig(t, dir)
	t.Setenv("KUBECONFIG", kc)

	tr, err := newKubeTransport("kube://thylong-innerspace/bouine-admin:9000")
	require.NoError(t, err)
	require.NotNil(t, tr.client)
	assert.Equal(t, "/api/v1/namespaces/thylong-innerspace/services/bouine-admin:9000/proxy", tr.basePath)
}

func TestNewKubeTransport_InvalidServer(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("KUBECONFIG", writeTestKubeconfig(t, dir))

	_, err := newKubeTransport("http://127.0.0.1:9000")
	require.Error(t, err)
}
