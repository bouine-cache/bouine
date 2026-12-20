# ADR-0078: `charmbracelet/huh` for the `bouine init` interactive UI

- **Status**: Accepted
- **Date**: 2026-11-30
- **Deciders**: @bouine-core
- **Phase**: CLI onboarding (issue #967)
- **References**: issue #967, ADR-0077 (CLI-only deps pattern), `docs/deps.md`, `cmd/bouine/initcmd/init*.go`

## Context and Problem Statement

`bouine init` (issue #967) needs an interactive flow: a yes/no/custom-path
kubeconfig question, context and remote multi-selects, per-remote forms,
a confirm-before-write, and a summary. Hand-rolled raw-mode prompts are
error-prone (the first version lost keystrokes between buffered and raw
reads, and hung on esc because the model never returned `tea.Quit`).
`bubbletea` and `lipgloss` are already direct dependencies (the
`status --watch` TUI), so the form widgets should come from the same
ecosystem instead of bespoke code.

## Decision

Admit `github.com/charmbracelet/huh` v1.0.1 (MIT) into the main module,
used **only by `cmd/bouine`** for the interactive init flow:
`Select`/`MultiSelect`/`Input`/`Confirm`/`Note` forms with the charm
theme. One question needs a select whose third row is itself an
inline-editable path with a blinking cursor; huh's stock `Select` cannot
edit option labels, so that single widget stays a small custom
`tea.Model` styled with `huh.ThemeCharm()` (same colors as the huh
forms). Non-interactive/agent mode is untouched: flags + `BOUINE_INIT_*`
env only, no TTY required, and huh is never imported on that path.

## Consequences

- New dependency subtree under `cmd/bouine` only (huh, bubbles,
  catppuccin, etc.); never imported by `internal/*` or `pkg/*`. Binary
  size grows accordingly; recorded in `docs/deps.md`.
- Signal cancellation (SIGINT/SIGTERM) is handled by
  `signal.NotifyContext` + `tea.WithContext` / `huh ...WithContext`,
  so esc/ctrl+c/signal all abort with nothing written.
- Tests drive the custom picker model directly with synthetic
  `tea.KeyMsg` (no pty needed); huh forms are not unit-tested (they
  need a TTY) and the non-interactive path is covered end-to-end.
