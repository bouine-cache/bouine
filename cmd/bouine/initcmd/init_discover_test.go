package initcmd

import (
	"os"
	"path/filepath"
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
	var admin []initSvc
	for _, svc := range svcs {
		if port := adminServicePort(svc); port > 0 {
			admin = append(admin, initSvc{namespace: svc.Namespace, name: svc.Name, port: port})
		}
	}
	cands := serviceCandidates("prod-eu", admin)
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

func TestKubeconfigPin(t *testing.T) {
	t.Setenv("KUBECONFIG", "")
	home, err := os.UserHomeDir()
	require.NoError(t, err)

	// default resolution: nothing pinned, later commands keep resolving
	// through the live loading rules
	assert.Empty(t, kubeconfigPin(""))
	assert.Empty(t, kubeconfigPin(filepath.Join(home, ".kube", "config")))

	// custom file: pinned, ~ expanded and absolutized
	assert.Equal(t, "/abs/kubeconfig-innerspace.yaml", kubeconfigPin("/abs/kubeconfig-innerspace.yaml"))
	assert.Equal(t, filepath.Join(home, "infra", "kubeconfig-innerspace.yaml"), kubeconfigPin("~/infra/kubeconfig-innerspace.yaml"))

	// $KUBECONFIG first entry is the default resolution: no pin
	t.Setenv("KUBECONFIG", "/first:/second")
	assert.Empty(t, kubeconfigPin("/first"))
	assert.Equal(t, "/second", kubeconfigPin("/second"))
}

func TestServiceCandidatesForPathPinsKubeconfig(t *testing.T) {
	t.Setenv("KUBECONFIG", "")
	cands := serviceCandidatesForPath("/abs/kubeconfig-innerspace.yaml", "default",
		[]initSvc{{namespace: "thylong-innerspace", name: "bouine-admin", port: 9000}})
	require.Len(t, cands, 1)
	assert.Equal(t, "innerspace", cands[0].Name)
	assert.Equal(t, "default", cands[0].Context)
	assert.Equal(t, "/abs/kubeconfig-innerspace.yaml", cands[0].Kubeconfig)

	// the default kubeconfig is not pinned
	cands = serviceCandidatesForPath(defaultKubeconfigPath(), "default",
		[]initSvc{{namespace: "thylong-innerspace", name: "bouine-admin", port: 9000}})
	require.Len(t, cands, 1)
	assert.Empty(t, cands[0].Kubeconfig)
}
