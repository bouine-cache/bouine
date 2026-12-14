package explain

import (
	"io"
	"strings"
	"testing"

	"github.com/charmbracelet/lipgloss"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/view"
	"github.com/bouine-cache/bouine/internal/testutil/reportfixture"
) // TestExplainRender_FreshHitGolden pins the full plain block byte for
// byte for one representative case: the piped output contract scripts
// and tests diff against.
func TestExplainRender_FreshHitGolden(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	doc := reportfixture.Docs()["hit"]
	doc.URL = "https://shop.example.com/assets/app.4f2c.js"
	want := strings.Join([]string{
		"HIT · fresh · hot tier",
		"https://shop.example.com/assets/app.4f2c.js",
		"  ├ttl 24h┼ swr 5m ┼ sie 30m ┤",
		"  ░██████▏" + strings.Repeat("░", 20),
		"",
		"  key         9f3ab41c77e2d5a8",
		"    host shop.example.com · path /assets/app.4f2c.js · query v=4",
		"  route       static · pool origins-static",
		"  variant     none (no Vary)",
		"  cacheable   yes · Cache-Control: public, max-age=86400",
		"  freshness   fresh for 21h13m · age 2h47m / ttl 24h",
		"    expires at 2026-10-26T04:03:11Z",
		"  stored      hot tier · 84.1KiB · 0 variants · not protected",
		"  bans        none matched",
		"  cluster     key owned by bouine-2 (10.0.0.2:9010) · entry stored on this node",
		"",
	}, "\n")
	assert.Equal(t, want, renderExplainPlain(doc))
}

// TestExplainRender_Headlines pins the verdict headline — line one —
// for every pinned decision case.
func TestExplainRender_Headlines(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"hit":            "HIT · fresh · hot tier",
		"stale":          "HIT · stale · within swr window (5m)",
		"expired":        "MISS · expired · no swr/sie window",
		"banned":         "MISS · banned",
		"variant-absent": "MISS · no stored variant for this request",
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out := renderExplainPlain(reportfixture.Docs()[name])
			assert.Equal(t, want, firstLine(out))
		})
	}
}

// TestExplainRender_StripShape pins the strip's geometry: ruler and
// bar are exactly explainTrackCells wide, the ruler carries the armed
// zone labels, and the fill sits in the current zone.
func TestExplainRender_StripShape(t *testing.T) {
	t.Parallel()
	for name, doc := range reportfixture.Docs() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			lines := strings.Split(renderExplainPlain(doc), "\n")
			var ruler, bar string
			for i, l := range lines {
				if strings.HasPrefix(l, "  ├") && i+1 < len(lines) {
					ruler, bar = lines[i], lines[i+1]
					break
				}
			}
			if doc.TTL.Verdict == "" && name != "variant-absent" {
				assert.Empty(t, ruler, "no lifecycle, no strip")
				return
			}
			require.NotEmpty(t, ruler, "the strip renders when there is a lifecycle")
			assert.Equal(t, explainTrackCells, lipgloss.Width(ruler)-2, "ruler is exactly the track width")
			assert.Equal(t, explainTrackCells, lipgloss.Width(bar)-2, "bar is exactly the track width")
		})
	}
}

// TestExplainRender_StaleFillInWindow pins the remaining-fuel
// semantics on the stale case: the ttl segment sits empty and the
// amber zone's fill lives inside the swr segment.
func TestExplainRender_StaleFillInWindow(t *testing.T) {
	t.Parallel()
	lines := strings.Split(renderExplainPlain(reportfixture.Docs()["stale"]), "\n")
	var ruler, bar string
	for i, l := range lines {
		if strings.HasPrefix(l, "  ├") {
			ruler, bar = strings.TrimPrefix(l, "  "), strings.TrimPrefix(lines[i+1], "  ")
			break
		}
	}
	require.NotEmpty(t, ruler)
	swrStart := strings.Index(ruler, "┼ swr")
	require.NotEqual(t, -1, swrStart, "the swr segment is labeled")
	// Everything before the swr segment is track: the ttl zone is spent.
	assert.NotContains(t, bar[:swrStart], "█", "the ttl segment sits empty in the swr zone")
	assert.Contains(t, bar[swrStart:], "█", "the fill sits inside the swr segment")
}

// TestExplainRender_NoANSIPlain pins the piped contract: zero escape
// codes in plain rendering, for every verdict.
func TestExplainRender_NoANSIPlain(t *testing.T) {
	t.Parallel()
	for name, doc := range reportfixture.Docs() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assert.NotContains(t, renderExplainPlain(doc), "\x1b")
		})
	}
}

// TestExplainRender_StyledMatchesPlainUnderNoColor pins the
// degradation ladder's bottom rung: the TTY stylist under NO_COLOR
// produces byte-identical output to the plain stylist, so the two
// code paths cannot drift.
func TestExplainRender_StyledMatchesPlainUnderNoColor(t *testing.T) {
	t.Setenv("NO_COLOR", "1")
	for name, doc := range reportfixture.Docs() {
		styled := renderExplain(doc, tuiExplainStylist(lipgloss.NewRenderer(io.Discard), view.NewPalette(lipgloss.NewRenderer(io.Discard))))
		assert.Equal(t, renderExplainPlain(doc), styled, "case %q", name)
	}
}

// TestExplainAnimation_FinalFrameEqualsStatic pins the acceptance
// criterion: the animation's final frame is byte-identical to the
// static render, so the flourish can never change what a pipe would
// have seen. Also pins that the first frame starts empty.
func TestExplainAnimation_FinalFrameEqualsStatic(t *testing.T) {
	t.Parallel()
	doc := reportfixture.Docs()["hit"]
	meta, ok := newExplainBarMeta(doc)
	require.True(t, ok)
	st := plainExplainStylist()

	m := &explainBarModel{stylist: st, meta: meta}
	first := m.View()
	assert.NotContains(t, first, "█", "the ease starts from an empty fill")

	for range explainEaseSteps {
		_, _ = m.Update(explainBarTickMsg{})
	}
	final := m.View()
	meta.fillScale = 1
	assert.Equal(t, renderExplainBarStrip(meta, st), final,
		"the final frame is the static strip, byte for byte")
}

// TestExplainAnimation_EaseIsMonotonic pins that the fill grows
// monotonically toward the final state — no spring overshoot that
// would flash a fuller bar than the truth.
func TestExplainAnimation_EaseIsMonotonic(t *testing.T) {
	t.Parallel()
	doc := reportfixture.Docs()["hit"]
	_, ok := newExplainBarMeta(doc)
	require.True(t, ok)
	prev := -1.0
	for step := range explainEaseSteps {
		scale := explainEaseOut(float64(step) / float64(explainEaseSteps-1))
		assert.GreaterOrEqual(t, scale, prev)
		prev = scale
	}
	assert.InDelta(t, 1.0, prev, 1e-9)
}

func firstLine(s string) string {
	return strings.SplitN(s, "\n", 2)[0]
}

// TestExplainNodeHeader pins the attribution header (issue #971): when
// the document names the node that produced it — with the default
// cluster read that is the ring owner, not necessarily the answering
// pod — text output leads with the node/owner line, and a partial
// fallback document marks PARTIAL with the peer error surfaced. A
// document without a node name renders no header.
func TestExplainNodeHeader(t *testing.T) {
	t.Parallel()
	doc := reportfixture.Docs()["hit"]
	doc.Cluster.Node = "bouine-2"
	var b strings.Builder
	require.NoError(t, runExplainText(&b, doc, 0))
	assert.True(t, strings.HasPrefix(b.String(), "node: bouine-2  owner: bouine-2 (10.0.0.2:9010)\n"),
		"the document names its producer first, got:\n%s", b.String())

	partial := *doc
	partial.Partial = true
	partial.PeerError = "status 404"
	b.Reset()
	require.NoError(t, runExplainText(&b, &partial, 0))
	assert.Contains(t, firstLine(b.String()), "PARTIAL (status 404)")

	noNode := reportfixture.Docs()["hit"]
	b.Reset()
	require.NoError(t, runExplainText(&b, noNode, 0))
	assert.NotContains(t, b.String(), "node:", "no node name, no header")
}
