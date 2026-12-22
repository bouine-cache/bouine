package cdn

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRetryAfter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	in45s := now.Add(45 * time.Second).UTC().Format(httpTimeFormat)
	inAYear := now.Add(365 * 24 * time.Hour).UTC().Format(httpTimeFormat)
	tenSecondsAgo := now.Add(-10 * time.Second).UTC().Format(httpTimeFormat)
	cases := map[string]struct {
		value string
		want  time.Duration
	}{
		"empty":            {"", 0},
		"seconds":          {"30", 30 * time.Second},
		"at the cap":       {"60", 60 * time.Second},
		"just below":       {"59", 59 * time.Second},
		"above the cap":    {"999999999", MaxRetryAfter},
		"negative":         {"-5", 0},
		"http date":        {in45s, 45 * time.Second},
		"http date past":   {tenSecondsAgo, 0},
		"http date capped": {inAYear, MaxRetryAfter},
		"not a value":      {"not-a-date", 0},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, RetryAfter(tc.value, now))
		})
	}
}

func TestJitter_StaysWithinAQuarter(t *testing.T) {
	t.Parallel()
	for range 200 {
		d := Jitter(time.Second)
		assert.GreaterOrEqual(t, d, 750*time.Millisecond)
		assert.LessOrEqual(t, d, 1250*time.Millisecond)
	}
	assert.Equal(t, time.Duration(0), Jitter(0))
}
