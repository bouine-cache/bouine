package serve

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/bouine-cache/bouine/internal/admin"
	"github.com/bouine-cache/bouine/internal/cdn"
	"github.com/bouine-cache/bouine/internal/cdn/cloudflare"
	"github.com/bouine-cache/bouine/internal/cdn/fastly"
	"github.com/bouine-cache/bouine/internal/config"
	"github.com/bouine-cache/bouine/internal/observability"
)

// initCDN builds the propagator over every CDN provider the configuration enables.
func (e *engine) initCDN(ctx context.Context) *cdn.Propagator {
	var pipelines []*cdn.Pipeline
	for _, provider := range []func(context.Context) *cdn.Pipeline{e.cloudflarePipeline, e.fastlyPipeline} {
		if pipeline := provider(ctx); pipeline != nil {
			pipelines = append(pipelines, pipeline)
		}
	}
	return cdn.NewPropagator(pipelines...)
}

// providerPipeline builds the pipeline of a target from the settings every provider shares.
func (e *engine) providerPipeline(ctx context.Context, target cdn.Target, settings config.CDNSettings, batchingHelp string) (*cdn.Pipeline, error) {
	metrics, err := observability.NewCDNPurgeMetrics(e.metrics.Registry, target.Name())
	if err != nil {
		return nil, fmt.Errorf("register the %s propagation metrics: %w", target.Name(), err)
	}
	cfg := cdn.PipelineConfig{
		Async:     settings.IsAsync(),
		URLScheme: settings.Propagate.URLScheme,
		Purge:     settings.Propagate.Purge,
		Ban:       settings.Propagate.Ban,
		Refresh:   settings.Propagate.Refresh,
		Writes:    settings.Propagate.Writes,
		Batch: cdn.BatchConfig{
			MaxBatchSize: settings.Batch.MaxBatchSize,
			MaxWait:      settings.Batch.MaxWait,
			MaxPending:   settings.Batch.MaxPending,
		},
	}
	if settings.Retry.Enabled {
		cfg.Retry = &cdn.RetryQueueConfig{
			MaxQueueSize: settings.Retry.MaxQueueSize,
			MaxRetries:   settings.Retry.MaxRetries,
			BaseDelay:    settings.Retry.BaseDelay,
			MaxDelay:     settings.Retry.MaxDelay,
		}
	}
	if settings.Circuit.Enabled {
		cfg.Circuit = &cdn.CircuitConfig{
			FailureThreshold: settings.Circuit.FailureThreshold,
			OpenTimeout:      settings.Circuit.OpenTimeout,
			HalfOpenMaxCalls: settings.Circuit.HalfOpenMaxCalls,
		}
	}
	if cfg.Writes && cfg.Batch.MaxBatchSize == 0 {
		e.logger.Warn(target.Name()+" propagate.writes enabled without batching", "detail", batchingHelp)
	}
	return cdn.NewPipeline(target, cfg, metrics, e.logger, ctx), nil
}

// cloudflarePipeline builds the Cloudflare pipeline, or nil when Cloudflare is not set up.
func (e *engine) cloudflarePipeline(ctx context.Context) *cdn.Pipeline {
	block := e.cfg.Cloudflare
	token := block.APIToken
	if token == "" {
		token = os.Getenv("CF_API_TOKEN")
	}
	tokens := block.APITokens
	if len(tokens) == 0 {
		if env := os.Getenv("CF_API_TOKENS"); env != "" {
			tokens = strings.Split(env, ",")
			for i := range tokens {
				tokens[i] = strings.TrimSpace(tokens[i])
			}
		}
	}
	if block.ZoneID == "" && token == "" && len(tokens) == 0 {
		return nil
	}
	if block.ZoneID == "" || (token == "" && len(tokens) == 0) {
		e.logger.Warn("cloudflare propagation disabled",
			"reason", "the block needs zone_id and an API token (api_token or the CF_API_TOKEN environment variable)")
		return cdn.NewDisabled(cloudflare.ProviderName)
	}
	client, err := cloudflare.New(cloudflare.Config{
		ZoneID:    block.ZoneID,
		APIToken:  token,
		APITokens: tokens,
		Timeout:   block.Timeout,
	})
	if err != nil {
		e.logger.Warn("cloudflare init failed", "reason", "propagation disabled", "error", err)
		return nil
	}
	target, err := cloudflare.NewTarget(client, e.metrics.Registry)
	if err != nil {
		e.logger.Warn("cloudflare init failed", "reason", "propagation disabled", "error", err)
		return nil
	}
	pipeline, err := e.providerPipeline(ctx, target, block.Settings(),
		"every origin write sends one purge-by-URL call; enable cloudflare.batch under write-heavy traffic")
	if err != nil {
		e.logger.Warn("cloudflare init failed", "reason", "propagation disabled", "error", err)
		return nil
	}
	e.logger.Info("cloudflare invalidation enabled",
		"zone", client.ZoneID(),
		"async", block.Settings().IsAsync(),
		"propagate", block.Propagate,
		"token_count", 1+len(tokens))
	return pipeline
}

// fastlyPipeline builds the Fastly pipeline, or nil when Fastly is not set up.
func (e *engine) fastlyPipeline(ctx context.Context) *cdn.Pipeline {
	block := e.cfg.Fastly
	token := block.APIToken
	if token == "" {
		token = os.Getenv("FASTLY_API_TOKEN")
	}
	if block.ServiceID == "" && token == "" {
		return nil
	}
	if block.ServiceID == "" || token == "" {
		e.logger.Warn("fastly propagation disabled",
			"reason", "the block needs service_id and an API token (api_token or the FASTLY_API_TOKEN environment variable)")
		return cdn.NewDisabled(fastly.ProviderName)
	}
	client, err := fastly.New(fastly.Config{
		ServiceID: block.ServiceID,
		APIToken:  token,
		Timeout:   block.Timeout,
	})
	if err != nil {
		e.logger.Warn("fastly init failed", "reason", "propagation disabled", "error", err)
		return nil
	}
	pipeline, err := e.providerPipeline(ctx, fastly.NewTarget(client), block.Settings(),
		"Fastly takes one purge request per URL whatever the batch size, so batching only removes duplicates")
	if err != nil {
		e.logger.Warn("fastly init failed", "reason", "propagation disabled", "error", err)
		return nil
	}
	e.logger.Info("fastly invalidation enabled",
		"service", client.ServiceID(),
		"async", block.Settings().IsAsync(),
		"propagate", block.Propagate)
	return pipeline
}

// cloudflareStatus is the answer of the Cloudflare-only status route, in the shape that route
// has always had: the state of the Cloudflare pipeline, or a disabled one without it.
func cloudflareStatus(propagator *cdn.Propagator, block config.CloudflareConfig) admin.CloudflareStatus {
	status := admin.CloudflareStatus{Enabled: false, Async: block.Settings().IsAsync()}
	for _, provider := range propagator.Status() {
		if provider.Provider != cloudflare.ProviderName {
			continue
		}
		status = admin.CloudflareStatus{
			LastError:     provider.LastError,
			LastSuccessAt: provider.LastSuccessAt,
			ZoneID:        provider.ScopeID,
			CircuitState:  provider.CircuitState,
			LastLagMs:     provider.LastLagMs,
			DLQDepth:      provider.DLQDepth,
			TokenCount:    provider.TokenCount,
			Enabled:       provider.Enabled,
			Async:         provider.Async,
			BatchEnabled:  provider.BatchEnabled,
		}
	}
	return status
}
