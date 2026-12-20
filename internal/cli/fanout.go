package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// ClientForRemote builds the SDK client for one remote, attaching the kube-proxy transport
// for kube:// servers and enforcing the version gate (daemons < kubeProxyMinVersion).
func ClientForRemote(ctx context.Context, r bouineapi.Remote) (*bouineapi.Client, error) {
	c := bouineapi.New(r.Server).WithToken(r.Token)
	if !strings.HasPrefix(r.Server, "kube://") {
		return c, nil
	}
	tr, err := newKubeTransport(r.Server, r.Context, r.Kubeconfig)
	if err != nil {
		return nil, err
	}
	c.Transport = tr
	c.BaseURL = r.Server
	ver, err := c.Version(ctx)
	if err != nil {
		// The wrap already prefixes "kube proxy"; this names only the probe, avoiding noise.
		return nil, fmt.Errorf("version probe: %w", err)
	}
	if !versionAtLeast(ver.Version) {
		if daemonVersionKnown(ver.Version) {
			return nil, fmt.Errorf("daemon %s predates the services/proxy support (needs >= %s)", ver.Version, kubeProxyMinVersion)
		}
		return nil, fmt.Errorf("daemon version %q not recognized (kube:// needs >= %s)", ver.Version, kubeProxyMinVersion)
	}
	return c, nil
}

// daemonVersionKnown reports whether v is recognizable as a version at all; it tells a
// genuinely too-old daemon from an unparseable build tag like "pre-bouine-2025".
func daemonVersionKnown(v string) bool {
	if v == "dev" {
		return true
	}
	v = strings.TrimPrefix(v, "v")
	if i := strings.IndexAny(v, "-+"); i >= 0 {
		v = v[:i]
	}
	first, _, _ := strings.Cut(v, ".")
	return first != "" && first[0] >= '0' && first[0] <= '9'
}

// versionAtLeast reports v >= min by semver-ish dot comparison; "dev" always passes and
// pre-release suffixes are stripped, but a non-numeric prefix is rejected (untrusted).
func versionAtLeast(v string) bool {
	if v == "dev" {
		return true
	}
	v = strings.TrimPrefix(v, "v")
	if i := strings.IndexAny(v, "-+"); i >= 0 {
		v = v[:i]
	}
	vp := strings.Split(v, ".")
	if len(vp) == 0 || vp[0] == "" || vp[0][0] < '0' || vp[0][0] > '9' {
		return false
	}
	mp := strings.Split(kubeProxyMinVersion, ".")
	for i := 0; i < len(mp) && i < len(vp); i++ {
		var a, b int
		_, _ = fmt.Sscanf(vp[i], "%d", &a)
		_, _ = fmt.Sscanf(mp[i], "%d", &b)
		if a != b {
			return a > b
		}
	}
	return len(vp) >= len(mp)
}

// ClosureResult pairs the human line with the JSON payload, so single-remote runs stay
// byte-identical to the pre-fan-out CLI.
//
// Unstable.
type ClosureResult struct {
	Payload any
	Text    string
}

// outcomeJSON is the multi-remote JSON shape: a bare array of {remote, ok, error?, result?}.
type outcomeJSON struct {
	Result any    `json:"result,omitempty"`
	Remote string `json:"remote"`
	Error  string `json:"error,omitempty"`
	OK     bool   `json:"ok"`
}

// RunInvalidation executes one admin write against the resolved remotes. Single-remote runs
// keep the exact legacy output; multiple remotes print one line each (or a JSON array).
func RunInvalidation(cmd *cobra.Command, plan string, fn func(*bouineapi.Client) (ClosureResult, error)) error {
	remotes, err := ResolveRemotes(cmd)
	if err != nil {
		return err
	}
	dryRun, _ := cmd.Flags().GetBool(FlagDryRun)
	if dryRun {
		for _, r := range remotes {
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\n", r.Name, plan)
		}
		return nil
	}
	if err := checkWriteRemotes(cmd, remotes); err != nil {
		return err
	}
	if len(remotes) == 1 {
		return runSingle(cmd, remotes[0], fn)
	}
	return runFanout(cmd, remotes, fn)
}

func checkWriteRemotes(cmd *cobra.Command, remotes []bouineapi.Remote) error {
	if len(remotes) > 1 {
		warnDuplicateTokens(cmd, remotes)
	}
	for _, r := range remotes {
		if err := checkWriteTransport(r.Server, r.AllowInsecure); err != nil {
			return err
		}
	}
	return nil
}

func runSingle(cmd *cobra.Command, r bouineapi.Remote, fn func(*bouineapi.Client) (ClosureResult, error)) error {
	client, err := ClientForRemote(cmd.Context(), r)
	if err != nil {
		return err
	}
	res, err := fn(client)
	if err != nil {
		return err
	}
	return PrintResult(cmd, res.Text, res.Payload)
}

func runFanout(cmd *cobra.Command, remotes []bouineapi.Remote, fn func(*bouineapi.Client) (ClosureResult, error)) error {
	format, err := OutputFormat(cmd)
	if err != nil {
		return err
	}
	outcomes := make([]outcomeJSON, 0, len(remotes))
	failed := 0
	for _, r := range remotes {
		o := runOneRemote(cmd, format, r, fn)
		if !o.OK {
			failed++
		}
		outcomes = append(outcomes, o)
	}
	if format == FormatJSON {
		out, err := json.MarshalIndent(outcomes, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal outcomes: %w", err)
		}
		_, _ = fmt.Fprintln(cmd.OutOrStdout(), string(out))
	}
	if failed > 0 {
		return fmt.Errorf("fan-out: %d of %d remotes failed", failed, len(remotes))
	}
	return nil
}

func runOneRemote(cmd *cobra.Command, format string, r bouineapi.Remote, fn func(*bouineapi.Client) (ClosureResult, error)) outcomeJSON {
	client, err := ClientForRemote(cmd.Context(), r)
	if err != nil {
		reportRemoteError(cmd, format, r.Name, err)
		return outcomeJSON{Remote: r.Name, OK: false, Error: err.Error()}
	}
	res, err := fn(client)
	if err != nil {
		reportRemoteError(cmd, format, r.Name, err)
		return outcomeJSON{Remote: r.Name, OK: false, Error: err.Error()}
	}
	if format == FormatText {
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s\t%s\n", r.Name, res.Text)
	}
	return outcomeJSON{Remote: r.Name, OK: true, Result: res.Payload}
}

func reportRemoteError(cmd *cobra.Command, format, name string, err error) {
	_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "%s: %v\n", name, err)
	if format == FormatText {
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s\tERROR: %v\n", name, err)
	}
}
