// Package view holds the rendering primitives shared by the status
// and explain commands: the TUI palette, the terminal probe, and
// human-readable byte formatting.
package view

import (
	"fmt"

	"github.com/charmbracelet/lipgloss"
	"golang.org/x/term"
)

// IsTTY is the terminal probe; a var so tests can route the
// non-TTY paths without a pty.
var IsTTY = func(fd uintptr) bool {
	return term.IsTerminal(int(fd))
}

// Palette holds the semantic styles. Colors degrade automatically
// with the renderer's profile (NO_COLOR, TERM=dumb, pipes).
type Palette struct {
	Title    lipgloss.Style
	Dim      lipgloss.Style
	Healthy  lipgloss.Style
	Sick     lipgloss.Style
	Stale    lipgloss.Style
	High     lipgloss.Style
	Med      lipgloss.Style
	Low      lipgloss.Style
	BarFill  lipgloss.Style
	BarEmpty lipgloss.Style
}

// NewPalette builds the palette from a renderer.
func NewPalette(r *lipgloss.Renderer) Palette {
	return Palette{
		Title:    r.NewStyle().Bold(true),
		Dim:      r.NewStyle().Faint(true),
		Healthy:  r.NewStyle().Foreground(lipgloss.Color("46")),
		Sick:     r.NewStyle().Foreground(lipgloss.Color("196")),
		Stale:    r.NewStyle().Foreground(lipgloss.Color("220")),
		High:     r.NewStyle().Foreground(lipgloss.Color("196")),
		Med:      r.NewStyle().Foreground(lipgloss.Color("220")),
		Low:      r.NewStyle().Foreground(lipgloss.Color("46")),
		BarFill:  r.NewStyle().Foreground(lipgloss.Color("46")),
		BarEmpty: r.NewStyle().Faint(true),
	}
}

// HumanBytes renders a byte count in human units (KiB, MiB, ...).
func HumanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
