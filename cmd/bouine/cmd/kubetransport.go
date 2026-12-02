package cmd

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// kubeProxyMinVersion is the first bouine version whose admin server
// strips the API-server services/proxy path prefix. kube:// remotes are
// refused against older daemons via an explicit GET /version check.
const kubeProxyMinVersion = "0.7.0"

// kubeTransport implements bouineapi.RoundTripper over the Kubernetes
// API-server services/proxy subresource:
// /api/v1/namespaces/<ns>/services/<svc>:<port>/proxy/<path>.
type kubeTransport struct {
	client   *rest.RESTClient
	basePath string
}

// parseKubeServer parses kube://<namespace>/<service>:<port>.
func parseKubeServer(server string) (ns, svc string, port int, err error) {
	rest0, ok := strings.CutPrefix(server, "kube://")
	if !ok {
		return "", "", 0, fmt.Errorf("not a kube:// server %q", server)
	}
	nsPart, svcPart, ok := strings.Cut(rest0, "/")
	if !ok || nsPart == "" || svcPart == "" {
		return "", "", 0, fmt.Errorf("kube server must be kube://<namespace>/<service>:<port>, got %q", server)
	}
	var portStr string
	svc, portStr, ok = strings.Cut(svcPart, ":")
	if !ok {
		return "", "", 0, fmt.Errorf("kube service must include a port, got %q", svcPart)
	}
	var p int
	if _, err := fmt.Sscanf(portStr, "%d", &p); err != nil || p <= 0 || p > 65535 {
		return "", "", 0, fmt.Errorf("invalid port %q", portStr)
	}
	return nsPart, svc, p, nil
}

// newKubeTransport builds the transport for kube://<ns>/<svc>:<port>.
// kubeconfigPath, when non-empty, pins the kubeconfig file the transport
// resolves to the one the remote was discovered from; otherwise the
// default loading rules apply ($KUBECONFIG or ~/.kube/config). When
// contextName is non-empty it pins the API client to that kubeconfig
// context instead of the current one, and fails early if the context
// does not exist.
func newKubeTransport(server, contextName, kubeconfigPath string) (*kubeTransport, error) {
	ns, svc, port, err := parseKubeServer(server)
	if err != nil {
		return nil, err
	}
	loading := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfigPath != "" {
		loading.ExplicitPath = kubeconfigPath
	}
	overrides := &clientcmd.ConfigOverrides{}
	if contextName != "" {
		raw, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loading, nil).RawConfig()
		if err != nil {
			return nil, fmt.Errorf("load kubeconfig: %w", err)
		}
		if _, ok := raw.Contexts[contextName]; !ok {
			return nil, fmt.Errorf("kubeconfig context %q not found in %s", contextName, kubeconfigSearchPath(kubeconfigPath))
		}
		overrides.CurrentContext = contextName
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loading, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	cfg.GroupVersion = &schema.GroupVersion{Group: "", Version: "v1"}
	cfg.APIPath = "/api"
	// The scheme must know the apimachinery meta types (Status among
	// them): with an empty scheme the API server's JSON error bodies
	// cannot be decoded, and every services/proxy failure (an RBAC 403,
	// a service-not-found 404) collapses into client-go's per-code
	// generic strings ("unknown", "the server could not find the
	// requested resource"), discarding the actual message.
	scheme := runtime.NewScheme()
	metav1.AddToGroupVersion(scheme, schema.GroupVersion{Group: "", Version: "v1"})
	cfg.NegotiatedSerializer = serializer.WithoutConversionCodecFactory{CodecFactory: serializer.NewCodecFactory(scheme)}
	rc, err := rest.RESTClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("build API-server client: %w", err)
	}
	return &kubeTransport{
		basePath: fmt.Sprintf("/api/v1/namespaces/%s/services/%s:%d/proxy", ns, svc, port),
		client:   rc,
	}, nil
}

// kubeconfigSearchPath names the kubeconfig a context pin is resolved
// against, so a failed pin points at the file that was actually searched
// instead of leaving the operator to guess between an explicit pin and
// the default loading rules.
func kubeconfigSearchPath(kubeconfigPath string) string {
	if kubeconfigPath != "" {
		return kubeconfigPath
	}
	if k := os.Getenv("KUBECONFIG"); k != "" {
		return "$KUBECONFIG (" + k + ")"
	}
	return "~/.kube/config"
}

// Do implements bouineapi.RoundTripper.
func (t *kubeTransport) Do(ctx context.Context, method, path string, body []byte, bearerToken string) (int, []byte, error) {
	var req *rest.Request
	switch method {
	case "GET":
		req = t.client.Get()
	case "POST":
		req = t.client.Post()
	default:
		return 0, nil, fmt.Errorf("unsupported method %q over kube proxy", method)
	}
	// Split path and query: AbsPath runs path.Join over its arguments,
	// which would mangle an embedded query string. Query values are
	// percent-decoded before Param() re-encodes them, so the wire gets
	// exactly one level of encoding.
	base, rawQuery, _ := strings.Cut(path, "?")
	req = req.AbsPath(t.basePath + base)
	if rawQuery != "" {
		for pair := range strings.SplitSeq(rawQuery, "&") {
			k, v, _ := strings.Cut(pair, "=")
			if dec, err := url.QueryUnescape(v); err == nil {
				v = dec
			}
			req = req.Param(k, v)
		}
	}
	req.SetHeader("Accept", "application/json")
	if method == "POST" {
		req.SetHeader("Content-Type", "application/json")
		if body != nil {
			req.Body(bytes.NewReader(body))
		}
	}
	if bearerToken != "" {
		// The API server owns the Authorization header for its own
		// authentication and strips it before proxying, so the bouine
		// bearer token travels in X-Forwarded-Authorization; the daemon
		// accepts it only from peers in admin.proxy_peer_cidrs.
		req.SetHeader("X-Forwarded-Authorization", "Bearer "+bearerToken)
	}
	res := req.Do(ctx)
	raw, err := res.Raw()
	if err != nil {
		// res.Error() enriches the failure by decoding the API
		// server's JSON Status body (the RBAC sentence, the Service
		// name); Raw()'s error alone is the generic per-code message
		// ("unknown", "the server could not find the requested
		// resource"). The wrap uses the base path: the query string is
		// an SDK detail (?node=1), not something the operator typed.
		if result := res.Error(); result != nil {
			return 0, nil, fmt.Errorf("kube proxy %s %s: %w", method, base, result)
		}
		return 0, nil, fmt.Errorf("kube proxy %s %s: %w", method, base, err)
	}
	var status int
	res.StatusCode(&status)
	return status, raw, nil
}

var _ bouineapi.RoundTripper = (*kubeTransport)(nil)
