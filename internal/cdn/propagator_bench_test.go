package cdn_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bouine-cache/bouine/internal/cdn"
)

// benchmarkPipeline builds the pipeline of a fake provider with writes on or off. Batching is
// on when batchSize is above 0.
func benchmarkPipeline(b *testing.B, writes bool, batchSize int) *cdn.Pipeline {
	b.Helper()
	target := newFakeTarget()
	// A benchmark provider takes a whole batch in one call, as Cloudflare does, and
	// records nothing: the number must show the pipeline, not the fake.
	target.kinds = []cdn.KindSpec{
		{Name: "urls", FlushOp: cdn.OpPurge},
		{Name: "tags", FlushOp: cdn.OpBan},
	}
	target.silent = true
	pipeline := newHarness(b, cdn.PipelineConfig{
		Writes: writes,
		Batch:  cdn.BatchConfig{MaxBatchSize: batchSize, MaxWait: time.Hour},
	}, target).pipeline
	b.Cleanup(func() { _ = pipeline.Close(context.Background()) })
	return pipeline
}

// The names match the benchmarks of the Cloudflare-only propagator they replaced, so the
// numbers compare across the change.
func benchmarkWrite(b *testing.B, propagator *cdn.Propagator) {
	b.Helper()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		propagator.PropagateForWrite("https://bench.local/item/" + fmt.Sprint(i%64))
	}
}

func BenchmarkPropagator_Write_Disabled(b *testing.B) {
	benchmarkWrite(b, cdn.NewPropagator())
}

func BenchmarkPropagator_Write_ConfiguredWritesOff(b *testing.B) {
	benchmarkWrite(b, cdn.NewPropagator(benchmarkPipeline(b, false, 0)))
}

func BenchmarkPropagator_Write_Batched(b *testing.B) {
	benchmarkWrite(b, cdn.NewPropagator(benchmarkPipeline(b, true, 30)))
}

func BenchmarkPropagator_Write_PassthroughAsync(b *testing.B) {
	benchmarkWrite(b, cdn.NewPropagator(benchmarkPipeline(b, true, 0)))
}

// BenchmarkPropagator_Write_TwoProviders is the cost of a second provider: each configured
// pipeline handles the write on its own.
func BenchmarkPropagator_Write_TwoProviders(b *testing.B) {
	benchmarkWrite(b, cdn.NewPropagator(benchmarkPipeline(b, true, 30), benchmarkPipeline(b, true, 30)))
}
