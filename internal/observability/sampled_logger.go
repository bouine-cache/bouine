package observability

import (
	"log/slog"
	"sync/atomic"

	"github.com/bouine-cache/bouine/pkg/api"
)

// DefaultKeySampleRate is the default 1-in-N sampling rate for Info-level records.
const DefaultKeySampleRate uint64 = 1000

// Logger is the structured logging interface used throughout bouine; *slog.Logger,
// *SampledLogger, and NoopLogger satisfy it. Injected by the caller, never created
// by components; tests use NoopLogger.
type Logger interface {
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
	Debug(msg string, args ...any)
}

// NoopLogger discards all records: the zero Logger value, so every component can
// call logger.Info(...) unconditionally — no nil checks, no defensive fallbacks.
type NoopLogger struct{}

// Info implements Logger by discarding the record.
func (NoopLogger) Info(string, ...any) {}

// Warn implements Logger by discarding the record.
func (NoopLogger) Warn(string, ...any) {}

// Error implements Logger by discarding the record.
func (NoopLogger) Error(string, ...any) {}

// Debug implements Logger by discarding the record.
func (NoopLogger) Debug(string, ...any) {}

// ResolveLogger returns l or NoopLogger{}; default a nil Logger field in one line.
func ResolveLogger(l Logger) Logger {
	if l == nil {
		return NoopLogger{}
	}
	return l
}

// SampledLogger wraps a slog.Logger with deterministic sampling: Info is sampled
// 1-in-sampleRate — by key hash when a "key" attribute is present, by counter
// otherwise; Warn/Error/Debug are never sampled.
type SampledLogger struct {
	logger     *slog.Logger
	sampleRate uint64
	counter    atomic.Uint64
}

// NewSampledLogger wraps base with key-based 1-in-sampleRate sampling; 0 disables
// sampling. base must be non-nil (use NoopLogger instead).
func NewSampledLogger(base *slog.Logger, sampleRate uint64) *SampledLogger {
	return &SampledLogger{logger: base, sampleRate: sampleRate}
}

// Info emits a sampled info record: deterministically by key when a "key"
// attribute is present, by counter otherwise.
func (l *SampledLogger) Info(msg string, args ...any) {
	if l.sampleRate != 0 {
		if key, ok := extractKey(args); ok {
			if key.Hash64()%l.sampleRate != 0 {
				return
			}
		} else if l.counter.Add(1)%l.sampleRate != 0 {
			return
		}
	}
	l.logger.Info(msg, args...)
}

// Warn emits a warn record. Never sampled.
func (l *SampledLogger) Warn(msg string, args ...any) { l.logger.Warn(msg, args...) }

// Error emits an error record. Never sampled.
func (l *SampledLogger) Error(msg string, args ...any) { l.logger.Error(msg, args...) }

// Debug emits a debug record. Never sampled.
func (l *SampledLogger) Debug(msg string, args ...any) { l.logger.Debug(msg, args...) }

// extractKey scans slog's alternating key-value args for a "key" attribute.
func extractKey(args []any) (api.Key, bool) {
	for i := 0; i+1 < len(args); i += 2 {
		if s, ok := args[i].(string); ok && s == "key" {
			if k, ok := args[i+1].(api.Key); ok {
				return k, true
			}
		}
	}
	return api.Key{}, false
}
