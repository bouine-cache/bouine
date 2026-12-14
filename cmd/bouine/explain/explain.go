package explain

import (
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/cmd/bouine/internal/view"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// explainEaseSteps is the fill animation's frame budget: ~300 ms ease-out at ~30 fps (issue #814).
const (
	explainEaseSteps = 9
	explainEaseFPS   = 30
	flagExplainNode  = "node"
)

// New returns the explain command: the decision tree for one URL, cluster-targeted by default.
func New() *cobra.Command {
	c := &cobra.Command{
		Use:   "explain <url>",
		Short: "Explain the cache decision chain for one URL",
		Long: "Recomputes the full cache decision chain for one URL: key " +
			"derivation, route, variant bucket, cacheability, freshness " +
			"lifecycle, bans, and ring ownership. Read-only on the server. " +
			"Text mode renders a decision tree with a freshness bar and a " +
			"node attribution header; --format json emits the raw document. " +
			"The default answer is cluster-targeted (issue #971): in strong " +
			"cluster mode a non-owner answering node forwards to the ring " +
			"owner over the peer channel, so behind a load-balanced admin " +
			"Service every pod returns the same owner's document; when the " +
			"owner cannot be reached the local document is served marked " +
			"partial. --node restricts the answer to the answering node " +
			"itself.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			format, err := cli.OutputFormat(cmd)
			if err != nil {
				return err
			}
			node, err := cmd.Flags().GetBool(flagExplainNode)
			if err != nil {
				return err
			}
			// SIGINT cancels ctx so Ctrl-C aborts the in-flight fetch, same contract as status.
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			client, err := cli.AdminClient(cmd)
			if err != nil {
				return err
			}
			doc, err := client.Explain(ctx, args[0], node)
			if err != nil {
				return err
			}
			if format == cli.FormatJSON {
				out, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					return fmt.Errorf("marshal explain: %w", err)
				}
				_, err = fmt.Fprintln(cmd.OutOrStdout(), string(out))
				return err
			}
			return runExplainText(cmd.OutOrStdout(), doc, os.Stdout.Fd())
		},
	}
	c.Flags().Bool(flagExplainNode, false,
		"answer from the answering node only; the default is the cluster view, which in strong cluster mode forwards to the ring owner so a load-balanced admin Service yields one deterministic document")
	return c
}

// explainNodeLine is the attribution header above the document (issue #971): the
// producing node, the ring owner, and the partial mark for a fallback document.
func explainNodeLine(doc *bouineapi.ExplainResult) string {
	node := doc.Cluster.Node
	if node == "" {
		node = "unknown"
	}
	line := "node: " + node
	if doc.Cluster.OwnerPeer != "" {
		line += "  owner: " + doc.Cluster.OwnerPeer
	}
	if doc.Partial {
		line += "  PARTIAL"
		if doc.PeerError != "" {
			line += " (" + doc.PeerError + ")"
		}
	}
	return line + "\n"
}

// runExplainText renders the styled TTY frame (with the bar's ease-in animation) on a
// terminal, plain line-based output everywhere else (issue #814; pipes never see escapes).
func runExplainText(w interface{ Write([]byte) (int, error) }, doc *bouineapi.ExplainResult, fd uintptr) error {
	// The producer may be the ring owner, not this pod; always print the header (issue #971).
	header := ""
	if doc.Cluster.Node != "" {
		header = explainNodeLine(doc)
	}
	out, isTTY := w.(*os.File)
	if !isTTY || !view.IsTTY(fd) {
		return printExplain(w, header+renderExplainPlain(doc))
	}
	renderer := lipgloss.NewRenderer(out)
	if meta, ok := newExplainBarMeta(doc); ok {
		// The animation is decoration; a failing program run must never lose the document.
		_ = animateExplainBar(renderer, meta)
	}
	st := tuiExplainStylist(renderer, view.NewPalette(renderer))
	return printExplain(w, header+renderExplain(doc, st))
}

// renderExplainPlain renders the byte-stable version: zero escape codes, identical
// modulo ANSI to the styled frame.
func renderExplainPlain(doc *bouineapi.ExplainResult) string {
	var b strings.Builder
	renderExplainText(&b, doc)
	return b.String()
}

func printExplain(w interface{ Write([]byte) (int, error) }, s string) error {
	_, err := fmt.Fprint(w, s)
	return err
}

// animateExplainBar runs the inline ~300 ms ease-out fill animation (no alt screen),
// leaving the final frame in scrollback; it byte-equals the static render — pinned by test.
func animateExplainBar(renderer *lipgloss.Renderer, meta explainBarMeta) error {
	palette := view.NewPalette(renderer)
	prog := tea.NewProgram(&explainBarModel{
		stylist: tuiExplainStylist(renderer, palette),
		meta:    meta,
	}, tea.WithInput(nil))
	_, err := prog.Run()
	return err
}

// explainBarModel eases the bar's fillScale from 0 to 1 across explainEaseSteps frames
// with a cubic ease-out, then quits; any keypress skips straight to the final frame.
type explainBarModel struct {
	stylist explainStylist
	meta    explainBarMeta
	step    int
}

type explainBarTickMsg struct{}

func (m *explainBarModel) Init() tea.Cmd {
	return explainBarTick()
}

func explainBarTick() tea.Cmd {
	return tea.Tick(time.Second/explainEaseFPS, func(time.Time) tea.Msg {
		return explainBarTickMsg{}
	})
}

func (m *explainBarModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg.(type) {
	case explainBarTickMsg:
		m.step++
		if m.step >= explainEaseSteps {
			return m, tea.Quit
		}
		return m, explainBarTick()
	case tea.KeyMsg:
		m.step = explainEaseSteps - 1
		return m, tea.Quit
	}
	return m, nil
}

// View renders the strip at the eased fill; the final frame (scale 1) must byte-equal
// the static strip — pinned by test — so the animation ends at the static render.
func (m *explainBarModel) View() string {
	meta := m.meta
	meta.fillScale = explainEaseOut(float64(m.step) / float64(explainEaseSteps-1))
	return renderExplainBarStrip(meta, m.stylist)
}

// explainEaseOut is a cubic ease-out on t in [0,1] — the charm progress feel, no dependency.
func explainEaseOut(t float64) float64 {
	if t < 0 {
		return 0
	}
	if t > 1 {
		return 1
	}
	return 1 - (1-t)*(1-t)*(1-t)
}
