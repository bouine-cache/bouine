package cloudflare

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/bouine-cache/bouine/internal/config"
)

func benchPropagator(b *testing.B, inv Invalidator, writes bool, batchSize int) *Propagator {
	b.Helper()
	cfg := config.CloudflareConfig{
		Propagate: config.CloudflarePropagation{Purge: true, Writes: writes},
		Batch:     config.CloudflareBatchConfig{MaxBatchSize: batchSize},
	}
	p := NewPropagator(inv, cfg, testMetrics(), slog.Default(), context.Background())
	b.Cleanup(func() { _ = p.Close(context.Background()) })
	return p
}

func benchWrite(b *testing.B, p *Propagator, distinct int) {
	b.Helper()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		p.PropagateForWrite("https://bench.local/item/" + fmt.Sprint(i%distinct))
	}
}

func BenchmarkPropagator_Write_Disabled(b *testing.B) {
	benchWrite(b, benchPropagator(b, nil, false, 0), 1)
}

func BenchmarkPropagator_Write_ConfiguredWritesOff(b *testing.B) {
	benchWrite(b, benchPropagator(b, &fakeInvalidator{}, false, 0), 1)
}

func BenchmarkPropagator_Write_Batched(b *testing.B) {
	benchWrite(b, benchPropagator(b, &fakeInvalidator{}, true, 30), 64)
}

func BenchmarkPropagator_Write_PassthroughAsync(b *testing.B) {
	benchWrite(b, benchPropagator(b, &fakeInvalidator{}, true, 0), 64)
}
