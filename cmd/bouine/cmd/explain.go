package cmd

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

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// explainEaseSteps is the fill animation's frame budget at ~30 fps:
// ~300 ms of ease-out, then the program quits on the final frame
// (issue #814's flag-less TTY flourish).
const (
	explainEaseSteps = 9
	explainEaseFPS   = 30
	flagExplainPeer  = "peer"
)

func newExplainCmd() *cobra.Command {
	c := &cobra.Command{
		Use:   "explain <url>",
		Short: "Explain the cache decision chain for one URL",
		Long: "Recomputes the full cache decision chain for one URL against " +
			"the node's stored view: key derivation, route, variant bucket, " +
			"cacheability, freshness lifecycle, bans, and ring ownership. " +
			"Read-only on the server. Text mode renders a decision tree with " +
			"a freshness bar; --format json emits the raw document. " +
			"With --peer (cluster mode, issue #971) the local answer is shown " +
			"next to the ring owner's: when the answering node is not the " +
			"owner it forwards to the owner over the peer channel; a no-op " +
			"when the answering node is the owner, and marked partial when " +
			"the owner could not be reached. The two requests are independent, " +
			"so behind a load-balanced admin Service the local block is " +
			"whichever pod answered that request; the owner block always comes " +
			"from the ring owner.",
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			format, err := outputFormat(cmd)
			if err != nil {
				return err
			}
			peer, err := cmd.Flags().GetBool(flagExplainPeer)
			if err != nil {
				return err
			}
			// Ctrl-C must abort the in-flight fetch cleanly, same
			// contract as status.
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			client := adminClient(cmd)
			doc, err := client.Explain(ctx, args[0], false)
			if err != nil {
				return err
			}
			var owner *bouineapi.ExplainResult
			if peer {
				owner, err = client.Explain(ctx, args[0], true)
				if err != nil {
					return err
				}
			}
			if format == formatJSON {
				if peer {
					out, err := json.MarshalIndent(struct {
						Local *bouineapi.ExplainResult `json:"local"`
						Owner *bouineapi.ExplainResult `json:"owner"`
					}{Local: doc, Owner: owner}, "", "  ")
					if err != nil {
						return fmt.Errorf("marshal explain: %w", err)
					}
					_, err = fmt.Fprintln(cmd.OutOrStdout(), string(out))
					return err
				}
				out, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					return fmt.Errorf("marshal explain: %w", err)
				}
				_, err = fmt.Fprintln(cmd.OutOrStdout(), string(out))
				return err
			}
			if peer {
				return printExplain(cmd.OutOrStdout(), renderExplainPair(doc, owner))
			}
			return runExplainText(cmd.OutOrStdout(), doc, os.Stdout.Fd())
		},
	}
	c.Flags().Bool(flagExplainPeer, false,
		"also show the ring owner's answer (cluster mode): the answering node forwards to the owner when it is not the owner itself; no-op when it is")
	return c
}

// renderExplainPair renders the --peer augmenting view (issue #971):
// the answering node's document, then the ring owner's document when
// the owner answer came from a different node. When the answering
// node is the owner, or the owner query fell back to the local
// answer, a single block is printed and the fallback is marked. The
// default (no --peer) rendering path is untouched and byte-identical.
func renderExplainPair(local, owner *bouineapi.ExplainResult) string {
	var b strings.Builder
	if owner.Cluster.Node != "" && owner.Cluster.Node != local.Cluster.Node && !owner.Partial {
		b.WriteString(explainNodeLine(local, false))
		b.WriteString(renderExplainPlain(local))
		b.WriteString("\n")
		b.WriteString(explainNodeLine(owner, true))
		b.WriteString(renderExplainPlain(owner))
		return b.String()
	}
	b.WriteString(explainNodeLine(local, false))
	if owner.Partial {
		b.WriteString("  owner answer unavailable, showing local (partial)")
		if owner.PeerError != "" {
			b.WriteString(": " + owner.PeerError)
		}
		b.WriteString("\n")
	}
	b.WriteString(renderExplainPlain(local))
	return b.String()
}

// explainNodeLine is the attribution header of a --peer block: the
// answering node, the ring owner, and the owner-answer/partial marks.
func explainNodeLine(doc *bouineapi.ExplainResult, ownerBlock bool) string {
	node := doc.Cluster.Node
	if node == "" {
		node = "unknown"
	}
	line := "node: " + node
	if doc.Cluster.OwnerPeer != "" {
		line += "  owner: " + doc.Cluster.OwnerPeer
	}
	if ownerBlock {
		line += "  (owner answer)"
	}
	if doc.Partial {
		line += "  PARTIAL"
	}
	return line + "\n"
}

// runExplainText renders the document: the styled TTY frame (with
// the bar's ease-in animation) on a terminal, the plain line-based
// rendering everywhere else — pipes and scripts never see escape
// sequences (issue #814; same routing probe as bouine status).
func runExplainText(w interface{ Write([]byte) (int, error) }, doc *bouineapi.ExplainResult, fd uintptr) error {
	out, isTTY := w.(*os.File)
	if !isTTY || !statusIsTTY(fd) {
		return printExplain(w, renderExplainPlain(doc))
	}
	renderer := lipgloss.NewRenderer(out)
	if meta, ok := newExplainBarMeta(doc); ok {
		// The animation is decoration; a failing program run must
		// never lose the document.
		_ = animateExplainBar(renderer, meta)
	}
	st := tuiExplainStylist(renderer, newTuiPalette(renderer))
	return printExplain(w, renderExplain(doc, st))
}

// renderExplainPlain renders the byte-stable version: zero escape
// codes, identical modulo ANSI to the styled frame.
func renderExplainPlain(doc *bouineapi.ExplainResult) string {
	var b strings.Builder
	renderExplainText(&b, doc)
	return b.String()
}

func printExplain(w interface{ Write([]byte) (int, error) }, s string) error {
	_, err := fmt.Fprint(w, s)
	return err
}

// animateExplainBar runs the inline fill animation: the current
// zone's fill eases from 0 to final over ~300 ms via a small
// bubbletea program (inline mode, no alt screen), leaving the final
// frame in the scrollback. The final frame is byte-identical to the
// static render — pinned by test — so the animation cannot change
// what a pipe would have seen.
func animateExplainBar(renderer *lipgloss.Renderer, meta explainBarMeta) error {
	palette := newTuiPalette(renderer)
	prog := tea.NewProgram(&explainBarModel{
		stylist: tuiExplainStylist(renderer, palette),
		meta:    meta,
	}, tea.WithInput(nil))
	_, err := prog.Run()
	return err
}

// explainBarModel eases the bar's fillScale from 0 to 1 across
// explainEaseSteps frames with a cubic ease-out, then quits. Any
// keypress skips straight to the final frame.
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

// View renders the strip at the eased fill. The final frame (step
// explainEaseSteps-1, scale 1) must byte-equal the static strip —
// the test pins it — so the animation ends exactly where the static
// render is.
func (m *explainBarModel) View() string {
	meta := m.meta
	meta.fillScale = explainEaseOut(float64(m.step) / float64(explainEaseSteps-1))
	return renderExplainBarStrip(meta, m.stylist)
}

// explainEaseOut is a cubic ease-out curve on t in [0, 1]: fast out
// of the gate, settling onto the final fill — the spring feel of
// the charm progress family without the dependency.
func explainEaseOut(t float64) float64 {
	if t < 0 {
		return 0
	}
	if t > 1 {
		return 1
	}
	return 1 - (1-t)*(1-t)*(1-t)
}
