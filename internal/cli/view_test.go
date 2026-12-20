package cli

import (
	"io"
	"math"
	"os"
	"testing"

	"github.com/charmbracelet/lipgloss"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsTTYDefaultProbeIsNotATerminal(t *testing.T) {
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = reader.Close()
		_ = writer.Close()
	})

	assert.False(t, IsTTY(reader.Fd()))
}

func TestNewPalette(t *testing.T) {
	palette := NewPalette(lipgloss.NewRenderer(io.Discard))

	assert.True(t, palette.Title.GetBold())
	assert.Equal(t, lipgloss.NoColor{}, palette.Title.GetForeground())
	assert.True(t, palette.Dim.GetFaint())
	assert.Equal(t, lipgloss.NoColor{}, palette.Dim.GetForeground())
	assert.True(t, palette.BarEmpty.GetFaint())

	tints := []struct {
		name  string
		style lipgloss.Style
		color lipgloss.Color
	}{
		{"Healthy", palette.Healthy, "46"},
		{"Sick", palette.Sick, "196"},
		{"Stale", palette.Stale, "220"},
		{"High", palette.High, "196"},
		{"Med", palette.Med, "220"},
		{"Low", palette.Low, "46"},
		{"BarFill", palette.BarFill, "46"},
	}
	for _, tint := range tints {
		t.Run(tint.name, func(t *testing.T) {
			assert.Equal(t, tint.color, tint.style.GetForeground())
		})
	}
}

func TestHumanBytes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		bytes int64
		want  string
	}{
		{"negative", -1, "-1B"},
		{"zero", 0, "0B"},
		{"last byte value", 1023, "1023B"},
		{"first kibibyte", 1024, "1.0KiB"},
		{"fractional kibibyte", 1536, "1.5KiB"},
		{"mebibyte", 1 << 20, "1.0MiB"},
		{"fractional mebibyte", 5<<20 + 512<<10, "5.5MiB"},
		{"gibibyte", 1 << 30, "1.0GiB"},
		{"tebibyte", 1 << 40, "1.0TiB"},
		{"pebibyte", 1 << 50, "1.0PiB"},
		{"exbibyte", 1 << 60, "1.0EiB"},
		{"largest int64", math.MaxInt64, "8.0EiB"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, HumanBytes(tc.bytes))
		})
	}
}
