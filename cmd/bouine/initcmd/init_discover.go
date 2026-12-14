package initcmd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/valyala/fasthttp"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// bouineServiceLabel selects bouine Services in a cluster; the Helm
// chart applies it to every resource (deploy/helm/bouine/templates/_helpers.tpl).
const bouineServiceLabel = "app.kubernetes.io/name=bouine"

// adminPortName is the preferred Service port name for the admin API;
// port 9000 is the fallback (listen.admin default).
const (
	adminPortName   = "admin"
	adminPortNumber = 9000
)

// initCandidate is one discovered (or manually entered) remote proposal.
type initCandidate struct {
	Name       string
	Server     string
	Context    string // kubeconfig context for kube:// candidates, "" otherwise
	Kubeconfig string // kubeconfig file the kube:// candidate was discovered from, "" otherwise
	Labels     map[string]string
	Source     string // human-readable origin: kubecontext name, "local", "manual"
}

// defaultKubeconfigPath suggests $KUBECONFIG (first entry) or
// ~/.kube/config. The interactive prompt offers this value editable.
func defaultKubeconfigPath() string {
	if k := os.Getenv("KUBECONFIG"); k != "" {
		if first, _, _ := strings.Cut(k, string(os.PathListSeparator)); first != "" {
			return first
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".kube", "config")
}

// kubeconfigContexts lists the context names of the kubeconfig at path
// (path == "" uses the default loading rules, i.e. $KUBECONFIG merged).
func kubeconfigContexts(path string) ([]string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if path != "" {
		rules.ExplicitPath = path
	}
	raw, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, nil).RawConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	names := make([]string, 0, len(raw.Contexts))
	for name := range raw.Contexts {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, fmt.Errorf("kubeconfig has no contexts")
	}
	return names, nil
}

// listBouineServices returns the bouine-labeled Services of one
// listBouineServices returns the bouine-labeled Services of one
// kubeconfig context that expose an admin port (data-plane and headless
// services are not CLI targets).
func listBouineServices(ctx context.Context, kubeconfigPath, contextName string) ([]initSvc, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		rules.ExplicitPath = kubeconfigPath
	}
	overrides := &clientcmd.ConfigOverrides{CurrentContext: contextName}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("context %q: build API client: %w", contextName, err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("context %q: clientset: %w", contextName, err)
	}
	list, err := cs.CoreV1().Services("").List(ctx, metav1.ListOptions{LabelSelector: bouineServiceLabel})
	if err != nil {
		return nil, fmt.Errorf("context %q: list services: %w", contextName, err)
	}
	var out []initSvc
	for _, svc := range list.Items {
		if port := adminServicePort(svc); port > 0 {
			out = append(out, initSvc{namespace: svc.Namespace, name: svc.Name, port: port})
		}
	}
	return out, nil
}

// adminServicePort picks the admin port of a bouine Service: the port
// named "admin", else the first port on 9000, else 0 (not an admin svc).
func adminServicePort(svc corev1.Service) int {
	for _, p := range svc.Spec.Ports {
		if p.Name == adminPortName && p.Port > 0 {
			return int(p.Port)
		}
	}
	for _, p := range svc.Spec.Ports {
		if p.Port == adminPortNumber {
			return int(p.Port)
		}
	}
	return 0
}

// friendlyContextName derives a human-friendly remote name from a
// kubeconfig context: context "default" is uninformative, so prefer the
// kubeconfig file stem with the generic "kubeconfig-" prefix stripped
// (kubeconfig-innerspace.yaml -> "innerspace"); otherwise use the
// context's cluster or user name when available; finally fall back to
// the context name itself.
func friendlyContextName(kubeconfigPath, contextName string) string {
	if stem := kubeconfigStem(kubeconfigPath); stem != "" && stem != "config" {
		return stem
	}
	if contextName == "" || contextName == "default" || contextName == "kubernetes" {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		if kubeconfigPath != "" {
			rules.ExplicitPath = kubeconfigPath
		}
		raw, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, nil).RawConfig()
		if err != nil {
			return contextName
		}
		if c, ok := raw.Contexts[contextName]; ok {
			if c.Cluster != "" && c.Cluster != "default" {
				return sanitizeRemoteName(c.Cluster)
			}
			if c.AuthInfo != "" && c.AuthInfo != "default" {
				return sanitizeRemoteName(c.AuthInfo)
			}
		}
	}
	return contextName
}

// kubeconfigStem returns the sanitized file stem of the kubeconfig path
// with a leading "kubeconfig-"/"kubeconfig_" prefix removed
// (kubeconfig-innerspace.yaml -> "innerspace"). Empty when path is "".
func kubeconfigStem(path string) string {
	if path == "" {
		return ""
	}
	base := filepath.Base(path)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	stem = strings.TrimPrefix(stem, "kubeconfig-")
	stem = strings.TrimPrefix(stem, "kubeconfig_")
	return sanitizeRemoteName(stem)
}

// kubeconfigPin returns the kubeconfig path to persist on a kube://
// remote discovered from kubeconfigPath: the normalized path when the
// scan used a specific file, "" when it is the default resolution
// ($KUBECONFIG first entry or ~/.kube/config) so default setups keep
// resolving through the live loading rules instead of a frozen absolute
// path (issue #967).
func kubeconfigPin(kubeconfigPath string) string {
	if kubeconfigPath == "" || kubeconfigPath == defaultKubeconfigPath() {
		return ""
	}
	return normalizeKubeconfigPath(kubeconfigPath)
}

// normalizeKubeconfigPath canonicalizes a typed kubeconfig path: ~ is
// expanded and the result is absolutized, because the kube transport
// resolves the stored path from the cwd of whatever command runs later,
// not the init cwd.
func normalizeKubeconfigPath(path string) string {
	path = expandHome(strings.TrimSpace(path))
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return path
}

// serviceCandidates converts discovered admin Services into remote
// proposals, one per (context, service). The remote name prefers the
// kubeconfig-derived friendly name over the bare context name
// (context "default" + file kubeconfig-innerspace.yaml -> "innerspace").
func serviceCandidates(contextName string, svcs []initSvc) []initCandidate {
	return serviceCandidatesNamed(contextName, friendlyContextName("", contextName), "", svcs)
}

// serviceCandidatesForPath is serviceCandidates with the kubeconfig path
// available, so the file stem can seed the friendly remote name and the
// kubeconfig pin can be stored on kube:// candidates (issue #967: a
// remote discovered from a non-default kubeconfig must keep resolving
// against that file, not the default loading rules).
func serviceCandidatesForPath(kubeconfigPath, contextName string, svcs []initSvc) []initCandidate {
	return serviceCandidatesNamed(contextName, friendlyContextName(kubeconfigPath, contextName), kubeconfigPin(kubeconfigPath), svcs)
}

// serviceCandidatesNamed is serviceCandidates with an explicit friendly
// name and kubeconfig pin. svcs are pre-filtered to admin-port services, so
// the count is the admin-service count; suffix by service name only when
// more than one admin service was found.
func serviceCandidatesNamed(contextName, friendlyName, kubeconfig string, svcs []initSvc) []initCandidate {
	var out []initCandidate
	for _, svc := range svcs {
		name := friendlyName
		if name == "" {
			name = contextName
		}
		if len(svcs) > 1 && svc.name != "" {
			name = sanitizeRemoteName(name + "-" + svc.name)
		}
		out = append(out, initCandidate{
			Name:       name,
			Server:     fmt.Sprintf("kube://%s/%s:%d", svc.namespace, svc.name, svc.port),
			Context:    contextName,
			Kubeconfig: kubeconfig,
			Labels:     map[string]string{"context": contextName},
			Source:     "kubeconfig context " + contextName,
		})
	}
	return out
}

// initSvc is a discovered Service reduced to what init needs.
type initSvc struct {
	namespace string
	name      string
	port      int
}

// dedupeCandidateNames makes candidate names unique by appending
// "-<ns>" style suffixes derived from the server URL when a name is
// already taken.
func dedupeCandidateNames(cands []initCandidate) {
	used := map[string]bool{}
	for i := range cands {
		name := cands[i].Name
		if name == "" {
			name = "remote"
		}
		if used[name] {
			suffix := cands[i].Context
			if suffix == "" {
				suffix = cands[i].Server
			}
			name = sanitizeRemoteName(name + "-" + suffix)
			for used[name] {
				name += "-x"
			}
		}
		used[name] = true
		cands[i].Name = name
	}
}

var remoteNameSanitizer = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)

// sanitizeRemoteName makes s safe as a remote name and env-var suffix.
func sanitizeRemoteName(s string) string {
	return remoteNameSanitizer.ReplaceAllString(s, "-")
}

// defaultTokenEnv derives the default credential env var for a remote
// name: BOUINE_TOKEN_<NAME uppercased, non-alnum -> _>.
func defaultTokenEnv(name string) string {
	up := strings.ToUpper(sanitizeRemoteName(name))
	up = strings.NewReplacer("-", "_", ".", "_").Replace(up)
	return "BOUINE_TOKEN_" + up
}

// probeLocalDaemon returns a "local" candidate when a bouine admin
// server answers on the default loopback address, nil otherwise.
func probeLocalDaemon(ctx context.Context) *initCandidate {
	c := bouineapi.New(cli.DefaultServer)
	c.HTTPClient = &fasthttp.Client{ReadTimeout: time.Second, WriteTimeout: time.Second}
	if _, err := c.Version(ctx); err != nil {
		return nil
	}
	return &initCandidate{Name: "local", Server: cli.DefaultServer, Source: "local daemon", Labels: map[string]string{}}
}

// parseLabels parses a comma-separated k=v list into a map.
func parseLabels(s string) (map[string]string, error) {
	out := map[string]string{}
	if strings.TrimSpace(s) == "" {
		return out, nil
	}
	for _, pair := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid label %q (want k=v)", pair)
		}
		out[k] = v
	}
	return out, nil
}
