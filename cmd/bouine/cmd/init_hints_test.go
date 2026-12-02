package cmd

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestVerificationHint(t *testing.T) {
	cases := []struct {
		server string
		err    string
		want   string
	}{
		{"127.0.0.1:9000",
			"status probe: bouineapi: GET /v1/status: status 401: unauthorized",
			"the token was rejected, check it for this remote"},
		{"kube://prod/bouine-admin:9000",
			"status probe: kube proxy GET /v1/status: the server has asked for the client to provide credentials",
			"credentials rejected; check the bouine token and admin.proxy_peer_cidrs, or re-authenticate to the cluster with kubectl"},
		{"127.0.0.1:9000",
			"version probe: error when dialing 127.0.0.1:1: dial tcp4 127.0.0.1:1: connect: connection refused",
			"cannot reach the daemon, is it running?"},
		{"kube://prod/bouine-admin:9000",
			"version probe via kube proxy: kube proxy GET /version: Get \"https://10.0.0.1:6443/api\": dial tcp 10.0.0.1:6443: connect: connection refused",
			"cannot reach the Kubernetes API server, cluster or VPN down?"},
		{"cache.internal.example:9000",
			"version probe: lookup cache.internal.example: no such host",
			"cannot resolve the host, check the server address"},
		{"https://cache.example:9000",
			"version probe: tls: failed to verify certificate: x509: certificate signed by unknown authority",
			"certificate not trusted, install the CA locally or use a kube:// remote"},
		{"kube://prod/bouine-admin:9000",
			"version probe via kube proxy: kube proxy GET /version: services \"bouine-admin:9000\" not found",
			"the Service does not exist in that cluster or namespace"},
		{"kube://prod/bouine-admin:9000",
			"version probe via kube proxy: kube proxy GET /version: the server could not find the requested resource",
			"the Service does not exist in that cluster or namespace"},
		{"kube://prod/bouine-admin:9000",
			"version probe via kube proxy: kube proxy GET /version: services \"bouine-admin:9000\" is forbidden: User \"ops\" cannot get path \"services/proxy\"",
			"the kubeconfig user lacks permission to proxy Services (the services/proxy subresource)"},
		{"kube://prod/bouine-admin:9000",
			"load kubeconfig: invalid configuration: no configuration has been provided, try setting KUBERNETES_MASTER environment variable",
			"no kubeconfig found, a kube:// remote needs one ($KUBECONFIG or ~/.kube/config)"},
		{"kube://prod/bouine-admin:9000",
			"kubeconfig context \"prod-ctx\" not found in /home/ops/kubeconfig-prod.yaml",
			"run `kubectl config get-contexts` against that kubeconfig"},
		{"127.0.0.1:9000",
			"version probe: fasthttp: timeout",
			"connected but no response within 10s"},
		{"127.0.0.1:9000",
			"version probe: jsontext: invalid character '<' at start of value",
			"answered, but not with a bouine document, wrong port?"},
	}
	for _, tc := range cases {
		assert.Equal(t, tc.want, verificationHint(tc.server, errors.New(tc.err)), tc.err)
	}

	// unknown shapes carry no hint; the raw error stands alone
	assert.Empty(t, verificationHint("127.0.0.1:9000", errors.New("something exotic")))
	// family-specific rows never leak to the other family
	assert.Empty(t, verificationHint("127.0.0.1:9000", errors.New("the server could not find the requested resource")))
	assert.Empty(t, verificationHint("127.0.0.1:9000", errors.New("the server has asked for the client to provide credentials")))
}

func TestFailText(t *testing.T) {
	assert.Equal(t, "boom", failText(initRemoteResult{Error: "boom"}))
	assert.Equal(t, "boom (fix it)", failText(initRemoteResult{Error: "boom", Hint: "fix it"}))
}
