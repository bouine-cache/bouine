package cdn

import (
	"context"
	"errors"

	"github.com/bouine-cache/bouine/pkg/api"
)

// ErrNotEnabled is returned when no configured provider can forward a request.
var ErrNotEnabled = errors.New("cdn propagation is not enabled")

// Propagator forwards every bouine invalidation to each configured CDN provider. It is the
// one object the engine hands invalidations to; a provider joins by adding its Pipeline.
type Propagator struct {
	pipelines []*Pipeline
}

// NewPropagator creates a propagator over the enabled pipelines.
func NewPropagator(pipelines ...*Pipeline) *Propagator {
	p := &Propagator{pipelines: make([]*Pipeline, 0, len(pipelines))}
	for _, pipeline := range pipelines {
		if pipeline.Enabled() {
			p.pipelines = append(p.pipelines, pipeline)
		}
	}
	return p
}

// Providers lists the configured providers, in configuration order.
func (p *Propagator) Providers() []string {
	names := make([]string, len(p.pipelines))
	for i, pipeline := range p.pipelines {
		names[i] = pipeline.Name()
	}
	return names
}

// PropagateForPurge forwards the purge of one URL to every provider.
func (p *Propagator) PropagateForPurge(ctx context.Context, url string) {
	for _, pipeline := range p.pipelines {
		pipeline.PropagateForPurge(ctx, url)
	}
}

// PropagateForBan forwards a ban to every provider.
func (p *Propagator) PropagateForBan(ctx context.Context, expr api.BanExpr) {
	for _, pipeline := range p.pipelines {
		pipeline.PropagateForBan(ctx, expr)
	}
}

// PropagateForRefresh forwards the soft purge of one URL to every provider.
func (p *Propagator) PropagateForRefresh(ctx context.Context, url string) {
	for _, pipeline := range p.pipelines {
		pipeline.PropagateForRefresh(ctx, url)
	}
}

// PropagateForRefreshSurrogate forwards the soft purge of a surrogate key to every provider.
func (p *Propagator) PropagateForRefreshSurrogate(ctx context.Context, surrogateKey string) {
	for _, pipeline := range p.pipelines {
		pipeline.PropagateForRefreshSurrogate(ctx, surrogateKey)
	}
}

// PropagateForWrite forwards a data-plane write invalidation to every provider. It is on the
// path of every unsafe-method request and does nothing when no provider takes writes.
func (p *Propagator) PropagateForWrite(url string) {
	for _, pipeline := range p.pipelines {
		pipeline.PropagateForWrite(url)
	}
}

// PropagateExternal forwards the items of an external request to every provider. A provider
// that cannot purge by the requested kind counts the request as skipped. The call fails
// only when no provider took it.
func (p *Propagator) PropagateExternal(ctx context.Context, req api.CDNPropagateRequest) error {
	if len(p.pipelines) == 0 {
		return ErrNotEnabled
	}
	var unsupported int
	for _, pipeline := range p.pipelines {
		if errors.Is(pipeline.PropagateExternal(ctx, req.Kind, req.Items), ErrUnsupportedKind) {
			unsupported++
		}
	}
	if unsupported == len(p.pipelines) {
		return ErrUnsupportedKind
	}
	return nil
}

// PropagateExternalTo forwards the items of an external request to one provider, for the
// API routes dedicated to that provider.
func (p *Propagator) PropagateExternalTo(ctx context.Context, provider string, req api.CDNPropagateRequest) error {
	for _, pipeline := range p.pipelines {
		if pipeline.Name() == provider {
			return pipeline.PropagateExternal(ctx, req.Kind, req.Items)
		}
	}
	return ErrNotEnabled
}

// Status lists the state of every provider, in configuration order.
func (p *Propagator) Status() []api.CDNStatus {
	statuses := make([]api.CDNStatus, len(p.pipelines))
	for i, pipeline := range p.pipelines {
		statuses[i] = pipeline.Status()
	}
	return statuses
}

// SkippedTotal is the number of invalidations, or parts of them, a provider was not told
// about, over every provider and reason.
func (p *Propagator) SkippedTotal() int64 {
	var total int64
	for _, pipeline := range p.pipelines {
		total += pipeline.metrics.SkippedTotal()
	}
	return total
}

// Close drains every pipeline; ctx bounds each drain. It returns the error of the first
// drain its deadline cut short.
func (p *Propagator) Close(ctx context.Context) error {
	for _, pipeline := range p.pipelines {
		if err := pipeline.Close(ctx); err != nil {
			return err
		}
	}
	return nil
}
