package cmd

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestParseLabels(t *testing.T) {
	labels, err := parseLabels("tier=edge,region=eu")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"tier": "edge", "region": "eu"}, labels)

	labels, err = parseLabels("")
	require.NoError(t, err)
	assert.Empty(t, labels)

	_, err = parseLabels("novalue")
	require.Error(t, err)
}

func TestSanitizeAndDefaultTokenEnv(t *testing.T) {
	assert.Equal(t, "prod-eu", sanitizeRemoteName("prod eu"))
	assert.Equal(t, "BOUINE_TOKEN_PROD_EU", defaultTokenEnv("prod-eu"))
	assert.Equal(t, "BOUINE_TOKEN_LOCAL", defaultTokenEnv("local"))
}

func TestAdminServicePort(t *testing.T) {
	svc := corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: "cache", Name: "bouine-admin"},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{
			{Name: "metrics", Port: 9090},
			{Name: "admin", Port: 9000},
		}},
	}
	assert.Equal(t, 9000, adminServicePort(svc))

	fallback := corev1.Service{Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 8080}, {Port: 9000}}}}
	assert.Equal(t, 9000, adminServicePort(fallback))

	none := corev1.Service{Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "metrics", Port: 9090}}}}
	assert.Equal(t, 0, adminServicePort(none))
}

func TestServiceCandidates(t *testing.T) {
	svcs := []corev1.Service{
		{
			ObjectMeta: metav1.ObjectMeta{Namespace: "cache", Name: "bouine-admin"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "admin", Port: 9000}}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Namespace: "other", Name: "bouine"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 9000}}},
		},
		{ // no admin port: skipped
			ObjectMeta: metav1.ObjectMeta{Namespace: "x", Name: "bouine-metrics"},
			Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "metrics", Port: 9090}}},
		},
	}
	cands := serviceCandidates("prod-eu", svcs)
	require.Len(t, cands, 2)
	assert.Equal(t, "kube://cache/bouine-admin:9000", cands[0].Server)
	assert.Equal(t, "kube://other/bouine:9000", cands[1].Server)
	assert.Equal(t, "prod-eu", cands[0].Context)
	assert.Equal(t, map[string]string{"context": "prod-eu"}, cands[0].Labels)
}

func TestDedupeCandidateNames(t *testing.T) {
	cands := []initCandidate{
		{Name: "prod", Server: "kube://a/s:9000", Context: "prod"},
		{Name: "prod", Server: "kube://b/t:9000", Context: "prod"},
		{Name: "local", Server: "127.0.0.1:9000"},
	}
	dedupeCandidateNames(cands)
	names := []string{cands[0].Name, cands[1].Name, cands[2].Name}
	assert.Len(t, map[string]bool{names[0]: true, names[1]: true, names[2]: true}, 3)
	assert.Equal(t, "prod", names[0])
	assert.Equal(t, "local", names[2])
}

func TestKubeconfigContexts(t *testing.T) {
	dir := t.TempDir()
	kc := filepath.Join(dir, "config")
	content := `apiVersion: v1
kind: Config
contexts:
- name: kind-local
  context: {cluster: local, user: local}
- name: prod-eu
  context: {cluster: prod, user: prod}
clusters: []
users: []
`
	require.NoError(t, os.WriteFile(kc, []byte(content), 0o600))
	contexts, err := kubeconfigContexts(kc)
	require.NoError(t, err)
	assert.Equal(t, []string{"kind-local", "prod-eu"}, contexts)

	_, err = kubeconfigContexts(filepath.Join(dir, "missing"))
	require.Error(t, err)

	empty := filepath.Join(dir, "empty")
	require.NoError(t, os.WriteFile(empty, []byte("apiVersion: v1\nkind: Config\ncontexts: []\n"), 0o600))
	_, err = kubeconfigContexts(empty)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no contexts")
}

func TestSelectModel(t *testing.T) {
	m := newSelectModel([]string{"a", "b", "c"})
	assert.Equal(t, []int{0, 1, 2}, m.selectedIndexes(), "all preselected")

	// toggle first off with space (cursor starts at 0)
	done, abort := m.handleKey(' ')
	assert.False(t, done)
	assert.False(t, abort)
	assert.Equal(t, []int{1, 2}, m.selectedIndexes())

	// n = none, a = all, i = invert
	m.handleKey('n')
	assert.Empty(t, m.selectedIndexes())
	m.handleKey('a')
	assert.Equal(t, []int{0, 1, 2}, m.selectedIndexes())
	m.handleKey('i')
	assert.Empty(t, m.selectedIndexes())

	// filter: / "b" enter leaves only b visible and selected
	m2 := newSelectModel([]string{"alpha", "beta", "gamma"})
	m2.handleKey('/')
	m2.handleKey('b')
	m2.handleKey('e')
	m2.handleKey('t')
	m2.handleKey('a')
	assert.Equal(t, []int{1}, m2.visible())
	m2.handleKey('\r') // leaves filter mode
	done, _ = m2.handleKey('\r')
	assert.True(t, done)
	assert.Equal(t, []int{0, 1, 2}, m2.selectedIndexes(), "filter does not change selection")

	// q aborts
	_, abort = m2.handleKey('q')
	assert.True(t, abort)

	// enter confirms
	done, _ = m2.handleKey('\r')
	assert.True(t, done)
}

func TestPromptLine(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("\ncustom\n"))
	out := &strings.Builder{}
	got, err := promptLine(r, out, "path", "default")
	require.NoError(t, err)
	assert.Equal(t, "default", got)
	got, err = promptLine(r, out, "path", "default")
	require.NoError(t, err)
	assert.Equal(t, "custom", got)
}

func TestPromptKubeconfigPath(t *testing.T) {
	dir := t.TempDir()
	kc := filepath.Join(dir, "my-kubeconfig")
	require.NoError(t, os.WriteFile(kc, []byte("apiVersion: v1\nkind: Config\n"), 0o600))

	// empty accepts the suggested default
	out := &strings.Builder{}
	path, scan, err := promptKubeconfigPath(bufio.NewReader(strings.NewReader("\n")), out, "/suggested/config")
	require.NoError(t, err)
	assert.True(t, scan)
	assert.Equal(t, "/suggested/config", path)

	// n declines
	path, scan, err = promptKubeconfigPath(bufio.NewReader(strings.NewReader("n\n")), out, "/suggested/config")
	require.NoError(t, err)
	assert.False(t, scan)
	assert.Empty(t, path)

	// custom path is validated: missing file re-prompts, existing accepted
	path, scan, err = promptKubeconfigPath(bufio.NewReader(strings.NewReader("/nope\n"+kc+"\n")), out, "/suggested/config")
	require.NoError(t, err)
	assert.True(t, scan)
	assert.Equal(t, kc, path)
}
