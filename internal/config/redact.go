package config

// Redacted returns a copy of the configuration with every secret emptied: the admin bearer
// token, the CDN provider API tokens, and the TLS certificate and key settings. It backs the
// surfaces that show the configuration to administrators (the config API and the dashboard
// config page); the running configuration must not be handed to them.
func (c Config) Redacted() Config {
	out := c
	out.Admin.Token = ""
	out.Cloudflare.APIToken = ""
	out.Cloudflare.APITokens = nil
	out.Fastly.APIToken = ""
	out.TLS = TLS{}
	out.Cluster.TLS = ClusterTLS{}
	return out
}
