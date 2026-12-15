package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
)

// Metrics is the daemon's shared Prometheus registry: injected into every
// component, never a package-level global (Stable).
type Metrics struct {
	Registry *prometheus.Registry
}

// NewMetrics builds a fresh registry seeded with the Go, process, and build-info
// collectors; the bouine_ namespace is reserved for custom collectors (Stable).
func NewMetrics() *Metrics {
	r := prometheus.NewRegistry()
	r.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewBuildInfoCollector(),
	)
	return &Metrics{Registry: r}
}

// Handler returns the /metrics fasthttp handler, mounted on the admin port —
// never the data plane (Stable).
func (m *Metrics) Handler() fasthttp.RequestHandler {
	h := promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
		Registry:          m.Registry,
	})
	return fasthttpadaptor.NewFastHTTPHandler(h)
}
