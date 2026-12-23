package cdn

import (
	"context"
	"errors"
	"sync"

	"github.com/bouine-cache/bouine/pkg/api"
)

// ErrNotEnabled is returned when no configured provider can forward a request.
var ErrNotEnabled = errors.New("cdn propagation is not enabled")

// Propagator forwards every bouine invalidation to each configured CDN provider. It is the
// one object the engine hands invalidations to; a provider joins by adding its Pipeline.
//
// Unstable.
type Propagator struct {
	pipelines []*Pipeline
}

// NewPropagator creates a propagator over the pipelines, in configuration order. A pipeline
// whose provider is not enabled forwards nothing and is listed by Status as not enabled; the
// forwarding calls skip it.
func NewPropagator(pipelines ...*Pipeline) *Propagator {
	kept := make([]*Pipeline, 0, len(pipelines))
	for _, pipeline := range pipelines {
		if pipeline.Name() != "" {
			kept = append(kept, pipeline)
		}
	}
	return &Propagator{pipelines: kept}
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
	var enabled, unsupported int
	for _, pipeline := range p.pipelines {
		if !pipeline.Enabled() {
			continue
		}
		enabled++
		if errors.Is(pipeline.PropagateExternal(ctx, req.Kind, req.Items), ErrUnsupportedKind) {
			unsupported++
		}
	}
	if enabled == 0 {
		return ErrNotEnabled
	}
	if unsupported == enabled {
		return ErrUnsupportedKind
	}
	return nil
}

// PropagateExternalTo forwards the items of an external request to one provider, for the
// API routes dedicated to that provider.
func (p *Propagator) PropagateExternalTo(ctx context.Context, provider string, req api.CDNPropagateRequest) error {
	for _, pipeline := range p.pipelines {
		if pipeline.Name() == provider && pipeline.Enabled() {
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
		if pipeline.metrics != nil {
			total += pipeline.metrics.SkippedTotal()
		}
	}
	return total
}

// Close drains every pipeline and returns the errors of the drains their deadline cut
// short. The drains run at the same time, each with the whole of ctx, so a provider that
// hangs holds back none of the others and every pipeline is closed whatever the others do.
func (p *Propagator) Close(ctx context.Context) error {
	errs := make([]error, len(p.pipelines))
	var wg sync.WaitGroup
	for i, pipeline := range p.pipelines {
		wg.Go(func() { errs[i] = pipeline.Close(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}
