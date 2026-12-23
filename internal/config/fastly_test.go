package config

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func fastlyURLSchemeConfig(scheme string) Config {
	pool := UpstreamPool{Name: "app", Targets: []string{"a:1"}}
	return Config{
		Listen:        Listen{Admin: ":9000"},
		UpstreamPools: []UpstreamPool{pool},
		Routes:        []Route{{Pool: "app"}},
		Fastly:        FastlyConfig{Propagate: CDNPropagation{URLScheme: scheme}},
	}
}

func TestValidate_FastlyURLScheme_Allowed(t *testing.T) {
	t.Parallel()
	for _, scheme := range []string{"", "auto", "http", "https"} {
		cfg := fastlyURLSchemeConfig(scheme)
		assert.NoError(t, cfg.Validate(), "url_scheme %q", scheme)
	}
}

func TestValidate_FastlyURLScheme_Rejected(t *testing.T) {
	t.Parallel()
	cfg := fastlyURLSchemeConfig("ftp")
	err := cfg.Validate()

	require.ErrorContains(t, err, "fastly.propagate.url_scheme")
}

func TestParse_FastlyBlock(t *testing.T) {
	t.Parallel()
	cfg, err := Parse([]byte(`
upstream_pools:
  - name: app
    targets: [a:1]
routes:
  - pool: app
fastly:
  service_id: svc-1
  async: false
  batch:
    max_batch_size: 256
    max_pending: 5000
  propagate:
    purge: true
    ban: false
    refresh: true
    writes: true
    url_scheme: https
`))
	require.NoError(t, err)

	assert.Equal(t, "svc-1", cfg.Fastly.ServiceID)
	assert.Equal(t, 256, cfg.Fastly.Batch.MaxBatchSize)
	assert.Equal(t, 5000, cfg.Fastly.Batch.MaxPending)
	assert.Equal(t, CDNPropagation{Purge: true, Refresh: true, Writes: true, URLScheme: "https"}, cfg.Fastly.Propagate)
	settings := cfg.Fastly.Settings()
	assert.False(t, settings.IsAsync())
	assert.Equal(t, cfg.Fastly.Propagate, settings.Propagate)
	assert.True(t, cfg.Cloudflare.Settings().IsAsync(), "omitted async means asynchronous")
}

func TestParse_RejectsUnknownKeyUnderFastly(t *testing.T) {
	t.Parallel()

	_, err := Parse([]byte("fastly:\n  api_tokens: [a, b]\n"))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "api_tokens")
}

// TestMarshal_OmitsAnUnsetFastlyBlock pins that a configuration without a fastly block
// serialises exactly as it did before the block existed: the hash of the serialised
// configuration is what peers compare during a rolling upgrade.
func TestMarshal_OmitsAnUnsetFastlyBlock(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		Cloudflare: CloudflareConfig{
			ZoneID:    "zone-1",
			APIToken:  "token",
			Batch:     CDNBatchConfig{MaxBatchSize: 30},
			Propagate: CDNPropagation{Purge: true, URLScheme: "https"},
		},
	}

	out, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	text := string(out)
	start := strings.Index(text, "cloudflare:")
	require.GreaterOrEqual(t, start, 0)
	assert.NotContains(t, text, "fastly:")
	cloudflareBlock := text[start:]
	assert.Equal(t, `cloudflare:
    zone_id: zone-1
    api_token: token
    batch:
        max_batch_size: 30
    propagate:
        url_scheme: https
        purge: true
`, cloudflareBlock)
}
