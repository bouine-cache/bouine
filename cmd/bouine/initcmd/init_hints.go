package initcmd

import "strings"

// verificationHints maps raw probe-error substrings to a cause/remedy
// hint, per transport family: the same wrapped error means Kubernetes
// or kubeconfig trouble for a kube:// remote, daemon or token trouble
// for a direct one. The raw error always prints; a matching hint is
// appended so the operator sees what to fix while the raw text stays
// available for bug reports. Empty family strings leave the raw error
// alone (the other family's wording would be misleading).
var verificationHints = []struct {
	substr       string
	direct, kube string
}{
	{"status 401",
		"the token was rejected, check it for this remote",
		"the token was rejected via the kube proxy; check it, and make sure the API server is listed in admin.proxy_peer_cidrs"},
	{"the server has asked for the client to provide credentials",
		"",
		"credentials rejected; check the bouine token and admin.proxy_peer_cidrs, or re-authenticate to the cluster with kubectl"},
	{"connect: connection refused",
		"cannot reach the daemon, is it running?",
		"cannot reach the Kubernetes API server, cluster or VPN down?"},
	{"no such host",
		"cannot resolve the host, check the server address",
		"cannot resolve the Kubernetes API server host, check the kubeconfig"},
	{"x509: certificate signed by unknown authority",
		"certificate not trusted, install the CA locally or use a kube:// remote",
		"the API server certificate is not trusted, check certificate-authority-data in the kubeconfig"},
	{"forbidden",
		"", "the kubeconfig user lacks permission to proxy Services (the services/proxy subresource)"},
	{"the server could not find the requested resource",
		"", "the Service does not exist in that cluster or namespace"},
	{"services \"",
		"", "the Service does not exist in that cluster or namespace"},
	{"no configuration has been provided",
		"", "no kubeconfig found, a kube:// remote needs one ($KUBECONFIG or ~/.kube/config)"},
	{"kubeconfig context",
		"", "run `kubectl config get-contexts` against that kubeconfig"},
	{"fasthttp: timeout",
		"connected but no response within 10s", ""},
	{"timed out",
		"connection timed out (10s)", "the Kubernetes API server did not answer in time"},
	{"jsontext:",
		"answered, but not with a bouine document, wrong port?", ""},
	{"invalid character '<'",
		"answered, but not with a bouine document, wrong port?", ""},
	{"status 404",
		"answered, but /version does not exist there, wrong port?",
		"the proxied daemon returned 404, is the admin port right?"},
}

// verificationHint returns the cause/remedy hint for a verification
// error, or "" when no known shape matches. server selects the
// transport family so the same raw error can carry a family-specific
// meaning.
func verificationHint(server string, err error) string {
	kube := strings.HasPrefix(server, "kube://")
	s := err.Error()
	for _, h := range verificationHints {
		if !strings.Contains(s, h.substr) {
			continue
		}
		hint := h.direct
		if kube {
			hint = h.kube
		}
		if hint != "" {
			return hint
		}
	}
	return ""
}

// failText renders one verification failure: the raw error, with the
// hint in parentheses when one matched.
func failText(res initRemoteResult) string {
	if res.Hint == "" {
		return res.Error
	}
	return res.Error + " (" + res.Hint + ")"
}
