package config

import (
	"strings"
	"testing"
)

func TestValidate_CloudflareURLScheme_Allowed(t *testing.T) {
	t.Parallel()
	for _, scheme := range []string{"", "auto", "http", "https"} {
		cfg := cloudflareURLSchemeConfig(scheme)
		if err := cfg.Validate(); err != nil {
			t.Errorf("url_scheme %q must be valid, got %v", scheme, err)
		}
	}
}

func TestValidate_CloudflareURLScheme_Rejected(t *testing.T) {
	t.Parallel()
	cfg := cloudflareURLSchemeConfig("ftp")
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "cloudflare.propagate.url_scheme") {
		t.Fatalf("expected cloudflare.propagate.url_scheme error, got %v", err)
	}
}

func cloudflareURLSchemeConfig(scheme string) Config {
	pool := UpstreamPool{Name: "app", Targets: []string{"a:1"}}
	return Config{
		Listen:        Listen{Admin: ":9000"},
		UpstreamPools: []UpstreamPool{pool},
		Routes:        []Route{{Pool: "app"}},
		Cloudflare: CloudflareConfig{
			Propagate: CloudflarePropagation{URLScheme: scheme},
		},
	}
}
