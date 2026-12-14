package initcmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/huh"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// Flags and env vars for `bouine init` (issue #967). In non-interactive
// mode every value comes from a flag or its BOUINE_INIT_* env fallback;
// the command never blocks on stdin.
const (
	flagInitNonInteractive = "non-interactive"
	flagInitName           = "name"
	flagInitKubeconfig     = "kubeconfig"
	flagInitScanKubeconfig = "scan-kubeconfig"
	flagInitContext        = "context"
	flagInitLabels         = "labels"
	flagInitTokenEnv       = "token-env"
	flagInitTokenFile      = "token-file"
	flagInitForce          = "force"
	flagInitNoVerify       = "no-verify"
	flagInitNoCurrent      = "no-current"

	envInitName       = "BOUINE_INIT_NAME"       //nolint:gosec // env var name, not a credential value
	envInitKubeconfig = "BOUINE_INIT_KUBECONFIG" //nolint:gosec // env var name
	envInitContexts   = "BOUINE_INIT_CONTEXTS"   //nolint:gosec // env var name
	envInitLabels     = "BOUINE_INIT_LABELS"     //nolint:gosec // env var name
	envInitTokenEnv   = "BOUINE_INIT_TOKEN_ENV"  //nolint:gosec // env var name
	envInitTokenFile  = "BOUINE_INIT_TOKEN_FILE" //nolint:gosec // env var name
)

// initOptions is the resolved configuration of one init run.
type initOptions struct {
	labels         map[string]string
	name           string
	kubeconfig     string
	tokenEnv       string
	tokenFile      string
	contexts       []string
	nonInteractive bool
	anyFlag        bool
	scanKubeconfig bool
	force          bool
	noVerify       bool
	noCurrent      bool
}

// initRemoteResult is the per-remote report entry. It never contains
// token material; Cred only names the credential source (issue #967).
type initRemoteResult struct {
	Name   string            `json:"name"`
	Server string            `json:"server"`
	Labels map[string]string `json:"labels,omitempty"`
	Cred   string            `json:"cred"`
	Error  string            `json:"error,omitempty"`
	Hint   string            `json:"hint,omitempty"`

	Verified bool `json:"verified"`
	Peers    int  `json:"peers,omitempty"`
}

// initReport is the --format json payload of `bouine init`.
type initReport struct {
	File          string             `json:"file"`
	CurrentRemote string             `json:"current-remote,omitempty"`
	Remotes       []initRemoteResult `json:"remotes"`
}

// initRunner carries the IO streams of one init run so tests can drive
// it without a terminal.
type initRunner struct {
	cmd    *cobra.Command
	ctx    context.Context // signal-aware: cancelled on SIGINT/SIGTERM
	out    io.Writer
	errOut io.Writer
}

// New returns the init command: interactive or agent-driven onboarding
// of the remotes file.
func New() *cobra.Command {
	c := &cobra.Command{
		Use:     "init",
		Aliases: []string{"onboard"},
		Short:   "Configure the remotes file for the admin subcommands",
		Long: `Guide the creation of the remotes file (~/.config/bouine/remotes.yaml) so
that explain, cluster, refresh, keys, purge and ban work against one or
more bouine deployments, local or in distant Kubernetes clusters.

Interactive on a terminal: asks permission to read a kubeconfig (the
suggested path is editable), lets you multi-select which contexts to
scan (all preselected, quick keys a/n/i, / filter), discovers bouine
Services and proposes kube://<ns>/<svc>:<port> remotes (each pinned to
the kubeconfig context — and file, when non-default — it was discovered
from), verifies each one before writing, and writes the file atomically.

Non-interactive (--non-interactive, any init flag given, or no TTY):
flags and BOUINE_INIT_* env vars only, never prompts, --format json
output, semantic exit codes (0 ok, 2 written with failed verification,
4 remote unreachable, 5 local error, 64 usage). Repeated runs upsert the
remote by name. See issue #967.`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runInit(cmd)
		},
	}
	f := c.Flags()
	f.Bool(flagInitNonInteractive, false, "never prompt; flags/env only (implied when stdin is not a TTY)")
	f.String(flagInitName, "", "remote name for a manual --server entry (env "+envInitName+")")
	f.String(flagInitKubeconfig, "", "kubeconfig file to scan; a non-default path is pinned on the discovered kube:// remotes (env "+envInitKubeconfig+"; default $KUBECONFIG or ~/.kube/config)")
	f.Bool(flagInitScanKubeconfig, false, "scan all contexts of the kubeconfig for bouine services")
	f.String(flagInitContext, "", "comma-separated kubeconfig contexts to scan (env "+envInitContexts+")")
	f.String(flagInitLabels, "", "labels for the new remote(s), k=v comma-separated (env "+envInitLabels+")")
	f.String(flagInitTokenEnv, "", "env var holding the bearer token (env "+envInitTokenEnv+"; default BOUINE_TOKEN_<NAME>)")
	f.String(flagInitTokenFile, "", "path where the bearer token is written at 0600 (env "+envInitTokenFile+")")
	f.Bool(flagInitForce, false, "write the remotes file even when verification fails")
	f.Bool(flagInitNoVerify, false, "skip the /version + /v1/status probe before writing")
	f.Bool(flagInitNoCurrent, false, "do not set current-remote")
	return c
}

func runInit(cmd *cobra.Command) error {
	// SIGINT/SIGTERM cancel ctx at any phase; the atomic write either
	// completes fully or not at all, and cancellation between phases
	// leaves the remotes file untouched.
	ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	r := &initRunner{ctx: ctx, cmd: cmd, out: cmd.OutOrStdout(), errOut: cmd.ErrOrStderr()}
	opts, err := r.resolveOptions()
	if err != nil {
		return err
	}
	path := cli.RemotesFilePath(cmd)
	if path == "" {
		return cli.ExitWith(cli.ExitLocal, errors.New("cannot determine remotes file path (set --remotes-file, $BOUINE_REMOTES_FILE, XDG_CONFIG_HOME or HOME)"))
	}
	nonInteractive := opts.nonInteractive || opts.anyFlag || !initIsTTY(os.Stdin.Fd())

	cands, err := r.gatherCandidates(opts, nonInteractive)
	if err != nil {
		return r.wrapCancel(err)
	}
	entries, pendings, err := r.buildEntries(cands, opts, nonInteractive)
	if err != nil {
		return r.wrapCancel(err)
	}
	// Reject invalid combinations before verification and before any
	// token file is written; persist-time validation would otherwise
	// fire only after token files exist.
	if err := validateEntries(entries, pendings); err != nil {
		return err
	}
	results, failed, err := r.verifyAndConfirm(path, entries, pendings, opts, nonInteractive)
	if err != nil {
		return r.wrapCancel(err)
	}
	current, err := r.persist(path, entries, results, opts)
	if err != nil {
		return r.wrapCancel(err)
	}
	r.smokeTest(entries, results)
	return r.report(cmd, path, current, results, failed)
}

// verifyAndConfirm verifies every entry, asks before writing
// (interactive only), then writes the pasted token files. Pasted tokens
// are written only after the write was confirmed, so an abort leaves
// every token file untouched (issue #972). It returns the per-remote
// results and the verification failure count.
func (r *initRunner) verifyAndConfirm(path string, entries []cli.RemoteEntry, pendings []pendingTokenWrite, opts initOptions, nonInteractive bool) ([]initRemoteResult, int, error) {
	results, failed := r.verifyAll(entries, pendings, opts.noVerify)
	if err := r.ctx.Err(); err != nil {
		return nil, 0, err
	}
	// Reasons print before any write decision: a bare "N remotes failed"
	// count is undiagnosable, and the interactive "write anyway?" must
	// not be asked before the user can see why verification failed.
	r.printVerificationFailures(results, failed)
	if nonInteractive {
		if failed > 0 && !opts.force {
			// The report prints to stdout before the refusal, honoring
			// --format: `--format json` is the agent-safe contract, and
			// the per-remote error/hint payload is the only structured
			// diagnosis of the refusal (issue #967).
			if err := r.reportRefusal(path, results); err != nil {
				return nil, 0, err
			}
			return nil, 0, cli.ExitWith(cli.ExitTransient, fmt.Errorf("%d of %d remotes failed verification; nothing written (use --force to write anyway)", failed, len(entries)))
		}
	} else if err := r.confirmWrite(path, failed > 0); err != nil {
		// Interactive: the confirm IS the force. Answering "write anyway?"
		// proceeds even without --force; the flag stays the
		// non-interactive escape hatch (it could not be answered on a
		// pipe anyway).
		return nil, 0, err
	}
	if err := r.writePendingTokenFiles(pendings); err != nil {
		return nil, 0, err
	}
	if err := r.ctx.Err(); err != nil {
		return nil, 0, err
	}
	return results, failed, nil
}

// wrapCancel maps user aborts to a clean exit 0 and signal cancellation
// to exit 130, both with nothing written.
func (r *initRunner) wrapCancel(err error) error {
	if errors.Is(err, ErrAbortInit) || errors.Is(err, huh.ErrUserAborted) {
		_, _ = fmt.Fprintln(r.out, "aborted, nothing written")
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		_, _ = fmt.Fprintln(r.out, "cancelled, nothing written")
		return cli.ExitWith(cli.ExitCancelled, err)
	}
	return err
}

// gatherCandidates collects remote proposals, interactively or not.
func (r *initRunner) gatherCandidates(opts initOptions, nonInteractive bool) ([]initCandidate, error) {
	if nonInteractive {
		return r.candidatesNonInteractive(opts)
	}
	return r.candidatesInteractive(opts)
}

// pendingTokenWrite is a token pasted during the interactive prompts,
// written to disk only after the remotes-file write is confirmed so an
// aborted run never creates or overwrites a token file (issue #972).
type pendingTokenWrite struct {
	name  string
	path  string
	token string
}

// buildEntries turns candidates into remotes-file entries. Interactive
// runs also return the pasted tokens waiting to be written; the
// non-interactive path writes --token-file immediately (flag parity).
func (r *initRunner) buildEntries(cands []initCandidate, opts initOptions, nonInteractive bool) ([]cli.RemoteEntry, []pendingTokenWrite, error) {
	entries := make([]cli.RemoteEntry, 0, len(cands))
	var pendings []pendingTokenWrite
	for _, cand := range cands {
		var entry cli.RemoteEntry
		var pending *pendingTokenWrite
		var err error
		if nonInteractive {
			entry, err = buildEntryNonInteractive(cand, opts)
		} else {
			entry, pending, err = r.promptEntry(cand)
			if pending != nil {
				pendings = append(pendings, *pending)
			}
		}
		if err != nil {
			return nil, nil, err
		}
		entries = append(entries, entry)
	}
	return entries, pendings, nil
}

// validateEntries rejects invalid combinations before verification and
// before any token file is written; persist-time validation would
// otherwise fire only after token files exist. It mirrors cli.ValidateRemotes
// plus the interactive-only rules: no empty selection, empty or
// duplicate remote names, missing server, a context pinned to a
// non-kube:// server, and token-file paths shared by two remotes (one
// file cannot hold two remotes' tokens).
func validateEntries(entries []cli.RemoteEntry, pendings []pendingTokenWrite) error {
	if len(entries) == 0 {
		return cli.ExitWith(cli.ExitUsage, errors.New("no remotes selected"))
	}
	seenNames := make(map[string]bool, len(entries))
	tokenFileOwner := make(map[string]string, len(entries))
	for _, e := range entries {
		if strings.TrimSpace(e.Name) == "" {
			return cli.ExitWith(cli.ExitUsage, errors.New("remote name must not be empty"))
		}
		if seenNames[e.Name] {
			return cli.ExitWith(cli.ExitUsage, fmt.Errorf("duplicate remote name %q", e.Name))
		}
		seenNames[e.Name] = true
		if e.Server == "" {
			return cli.ExitWith(cli.ExitUsage, fmt.Errorf("remote %q has no server", e.Name))
		}
		if e.Context != "" && !strings.HasPrefix(e.Server, "kube://") {
			return cli.ExitWith(cli.ExitUsage, fmt.Errorf("remote %q sets context but its server is not kube://", e.Name))
		}
		if e.Kubeconfig != "" && !strings.HasPrefix(e.Server, "kube://") {
			return cli.ExitWith(cli.ExitUsage, fmt.Errorf("remote %q sets kubeconfig but its server is not kube://", e.Name))
		}
		if e.TokenFile != "" {
			tokenFileOwner[e.TokenFile] = e.Name
		}
	}
	seenPaths := make(map[string]bool, len(pendings))
	for _, p := range pendings {
		if seenPaths[p.path] {
			return cli.ExitWith(cli.ExitUsage, fmt.Errorf("token file %s chosen for more than one remote; use a distinct file per remote", p.path))
		}
		seenPaths[p.path] = true
		if owner, ok := tokenFileOwner[p.path]; ok && owner != p.name {
			return cli.ExitWith(cli.ExitUsage, fmt.Errorf("token file %s chosen for both %q and %q; use a distinct file per remote", p.path, owner, p.name))
		}
	}
	return nil
}

// verifyAll probes every entry (GET /version + authenticated
// /v1/status) and returns per-remote results plus the failure count.
// A pasted token is verified directly instead of reading the token file,
// which is written only after this step.
func (r *initRunner) verifyAll(entries []cli.RemoteEntry, pendings []pendingTokenWrite, noVerify bool) ([]initRemoteResult, int) {
	pasted := make(map[string]string, len(pendings))
	for _, p := range pendings {
		pasted[p.name] = p.token
	}
	results := make([]initRemoteResult, 0, len(entries))
	failed := 0
	for _, entry := range entries {
		res := initRemoteResult{Name: entry.Name, Server: entry.Server, Labels: entry.Labels, Cred: cli.CredSource(entry), Verified: noVerify}
		if !noVerify {
			if err := verifyRemote(r.ctx, entry, pasted[entry.Name]); err != nil {
				res.Error = err.Error()
				res.Hint = verificationHint(entry.Server, err)
				failed++
			} else {
				res.Verified = true
			}
		}
		results = append(results, res)
	}
	return results, failed
}

// printVerificationFailures prints one line per failed remote to
// stderr before the write decision, so a refusal or the "write
// anyway?" question never hides the per-remote cause behind a count.
func (r *initRunner) printVerificationFailures(results []initRemoteResult, failed int) {
	if failed == 0 {
		return
	}
	for _, res := range results {
		if res.Verified {
			continue
		}
		_, _ = fmt.Fprintf(r.errOut, "%s: verification failed: %s\n", res.Name, failText(res))
	}
}

// writePendingTokenFiles writes the tokens pasted during the prompts.
// All overwrite confirms happen before any write, and the create path
// uses O_EXCL, so a declined confirm (ErrAbortInit) leaves every token
// file untouched and the "aborted, nothing written" message is true.
func (r *initRunner) writePendingTokenFiles(pendings []pendingTokenWrite) error {
	overwrite := make(map[string]bool, len(pendings))
	for _, p := range pendings {
		if _, err := os.Stat(p.path); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return cli.ExitWith(cli.ExitLocal, fmt.Errorf("stat token file %s: %w", p.path, err))
		}
		confirm := false
		if err := huh.NewForm(huh.NewGroup(
			huh.NewConfirm().
				Title(fmt.Sprintf("Token file %s already exists. Overwrite it?", p.path)).
				Affirmative("Yes, overwrite").
				Negative("No, abort").
				Value(&confirm),
		)).WithProgramOptions(tea.WithContext(r.ctx)).Run(); err != nil {
			return err
		}
		if !confirm {
			return ErrAbortInit
		}
		overwrite[p.path] = true
	}
	for _, p := range pendings {
		if err := r.ctx.Err(); err != nil {
			return err
		}
		var err error
		if overwrite[p.path] {
			err = overwriteTokenFile(p.path, p.token)
		} else {
			err = createTokenFile(p.path, p.token)
		}
		if err != nil {
			return cli.ExitWith(cli.ExitLocal, err)
		}
	}
	return nil
}

// persist upserts all entries into the remotes file with an atomic
// write and returns the current-remote that was set ("" when
// --no-current).
func (r *initRunner) persist(path string, entries []cli.RemoteEntry, results []initRemoteResult, opts initOptions) (string, error) {
	if len(results) == 0 {
		return "", cli.ExitWith(cli.ExitUsage, errors.New("no remotes to persist"))
	}
	current := ""
	if !opts.noCurrent {
		current = results[0].Name
		for _, res := range results {
			if res.Verified {
				current = res.Name
				break
			}
		}
	}
	mutate := func(data []byte) ([]byte, error) {
		var err error
		for _, entry := range entries {
			if data, err = upsertRemoteEntry(data, entry, ""); err != nil {
				return nil, err
			}
		}
		if current != "" {
			if data, err = withCurrentRemote(data, current); err != nil {
				return nil, err
			}
		}
		return data, nil
	}
	// Read, mutate and write all happen under the flock inside
	// updateRemotesFile, so concurrent init runs serialize.
	if err := updateRemotesFile(path, mutate, true); err != nil {
		return "", cli.ExitWith(cli.ExitLocal, err)
	}
	return current, nil
}

// reportRefusal prints the per-remote results when nothing is
// written (the non-interactive refusal), honoring --format: the JSON
// report is the machine-readable payload on exit code 4, and text
// consumers get the same summary the post-write report prints.
func (r *initRunner) reportRefusal(path string, results []initRemoteResult) error {
	report := initReport{File: path, Remotes: results}
	var sb strings.Builder
	_, _ = fmt.Fprintf(&sb, "remotes file: %s\n", path)
	for _, res := range results {
		status := "OK"
		if !res.Verified {
			status = "FAIL: " + failText(res)
		}
		_, _ = fmt.Fprintf(&sb, "%s\t%s\t%s\t%s\n", res.Name, res.Server, res.Cred, status)
	}
	return cli.PrintResult(r.cmd, strings.TrimRight(sb.String(), "\n"), report)
}

// smokeTest runs the post-write smoke test (cluster peers) per verified
// remote and records the peer count in the results.
func (r *initRunner) smokeTest(entries []cli.RemoteEntry, results []initRemoteResult) {
	for i := range results {
		if !results[i].Verified {
			continue
		}
		peers, err := smokeTestPeers(r.ctx, entries[i])
		if err != nil {
			results[i].Error = err.Error()
		} else {
			results[i].Peers = peers
		}
	}
}

// report prints the text or JSON summary and maps partial verification
// to the exit code.
func (r *initRunner) report(cmd *cobra.Command, path, current string, results []initRemoteResult, failed int) error {
	report := initReport{File: path, CurrentRemote: current, Remotes: results}
	var sb strings.Builder
	_, _ = fmt.Fprintf(&sb, "remotes file: %s\n", path)
	for _, res := range results {
		status := "OK"
		switch {
		case !res.Verified:
			status = "FAIL: " + failText(res)
		case res.Peers > 0:
			status = fmt.Sprintf("OK (%d peers)", res.Peers)
		case res.Error != "":
			// The smoke test (cluster peers) failed on a verified remote:
			// the remote answers but the peer probe did not. Plain "OK"
			// would hide that (the JSON error carries it, text did not).
			status = "OK (peers unreachable: " + res.Error + ")"
		}
		_, _ = fmt.Fprintf(&sb, "%s\t%s\t%s\t%s\n", res.Name, res.Server, res.Cred, status)
	}
	if current != "" {
		_, _ = fmt.Fprintf(&sb, "current-remote: %s\n", current)
	}
	if err := cli.PrintResult(cmd, strings.TrimRight(sb.String(), "\n"), report); err != nil {
		return err
	}
	if failed > 0 {
		return cli.ExitWith(cli.ExitPartial, fmt.Errorf("%d of %d remotes failed verification", failed, len(results)))
	}
	return nil
}

// resolveOptions reads the init flags with flag > BOUINE_INIT_* env >
// default precedence and validates combinations.
func (r *initRunner) resolveOptions() (initOptions, error) {
	cmd := r.cmd
	var opts initOptions
	opts.nonInteractive, _ = cmd.Flags().GetBool(flagInitNonInteractive)
	opts.scanKubeconfig, _ = cmd.Flags().GetBool(flagInitScanKubeconfig)
	opts.force, _ = cmd.Flags().GetBool(flagInitForce)
	opts.noVerify, _ = cmd.Flags().GetBool(flagInitNoVerify)
	opts.noCurrent, _ = cmd.Flags().GetBool(flagInitNoCurrent)
	opts.name = cli.FlagOrEnv(cmd, flagInitName, envInitName, "")
	opts.kubeconfig = cli.FlagOrEnv(cmd, flagInitKubeconfig, envInitKubeconfig, "")
	for _, c := range strings.Split(cli.FlagOrEnv(cmd, flagInitContext, envInitContexts, ""), ",") {
		if c = strings.TrimSpace(c); c != "" {
			opts.contexts = append(opts.contexts, c)
		}
	}
	labels, err := parseLabels(cli.FlagOrEnv(cmd, flagInitLabels, envInitLabels, ""))
	if err != nil {
		return opts, cli.ExitWith(cli.ExitUsage, err)
	}
	opts.labels = labels
	opts.tokenEnv = cli.FlagOrEnv(cmd, flagInitTokenEnv, envInitTokenEnv, "")
	opts.tokenFile = cli.FlagOrEnv(cmd, flagInitTokenFile, envInitTokenFile, "")
	if opts.tokenEnv != "" && opts.tokenFile != "" {
		return opts, cli.ExitWith(cli.ExitUsage, errors.New("--token-env and --token-file are mutually exclusive"))
	}
	opts.anyFlag = r.anyInitFlagSet()
	return opts, nil
}

// anyInitFlagSet reports whether an init-specific flag or env var was
// given; any of them switches the run to non-interactive mode.
func (r *initRunner) anyInitFlagSet() bool {
	for _, name := range []string{flagInitName, flagInitKubeconfig, flagInitScanKubeconfig, flagInitContext, flagInitLabels, flagInitTokenEnv, flagInitTokenFile, cli.FlagServer} {
		if f := cli.LookupFlag(r.cmd, name); f != nil && f.Changed {
			return true
		}
	}
	return os.Getenv(cli.EnvServer) != "" || os.Getenv(envInitName) != "" ||
		os.Getenv(envInitContexts) != "" || os.Getenv(envInitKubeconfig) != ""
}

// candidatesNonInteractive builds the remote proposals from flags only:
// kubeconfig scan (--scan-kubeconfig / --context) and/or a manual entry.
// --name applies to the manual --server entry when both are given, and
// otherwise renames every scanned candidate (single remote typical).
func (r *initRunner) candidatesNonInteractive(opts initOptions) ([]initCandidate, error) {
	var cands []initCandidate
	if opts.scanKubeconfig || len(opts.contexts) > 0 {
		scanned, err := r.scanKubeCandidates(opts)
		if err != nil {
			return nil, err
		}
		cands = append(cands, scanned...)
	}
	if r.serverFlagSet() {
		if opts.name == "" {
			return nil, cli.ExitWith(cli.ExitUsage, errors.New("--name is required together with --server"))
		}
		cands = append(cands, initCandidate{
			Name:   opts.name,
			Server: cli.FlagOrEnv(r.cmd, cli.FlagServer, cli.EnvServer, cli.DefaultServer),
			Labels: copyLabels(opts.labels),
			Source: "manual",
		})
	} else if opts.name != "" && len(cands) > 0 {
		// --name without --server renames the discovered remote(s).
		for i := range cands {
			cands[i].Name = opts.name
		}
	}
	if len(cands) == 0 {
		return nil, cli.ExitWith(cli.ExitUsage, errors.New("nothing to configure: pass --name with --server, or --scan-kubeconfig / --context to discover remotes from a kubeconfig"))
	}
	applyLabels(cands, opts.labels)
	dedupeCandidateNames(cands)
	return cands, nil
}

// serverFlagSet reports whether --server or $BOUINE_SERVER was given.
func (r *initRunner) serverFlagSet() bool {
	return (cli.LookupFlag(r.cmd, cli.FlagServer) != nil && cli.LookupFlag(r.cmd, cli.FlagServer).Changed) || os.Getenv(cli.EnvServer) != ""
}

// scanKubeCandidates lists bouine Services in the selected kubeconfig
// contexts (all of them when --scan-kubeconfig is set).
func (r *initRunner) scanKubeCandidates(opts initOptions) ([]initCandidate, error) {
	kcPath := opts.kubeconfig
	if kcPath == "" {
		kcPath = defaultKubeconfigPath()
	}
	contexts := opts.contexts
	if opts.scanKubeconfig {
		all, err := kubeconfigContexts(kcPath)
		if err != nil {
			return nil, cli.ExitWith(cli.ExitLocal, fmt.Errorf("scan kubeconfig %s: %w", kcPath, err))
		}
		contexts = all
	}
	var cands []initCandidate
	for _, ctxName := range contexts {
		svcs, err := listBouineServices(r.ctx, kcPath, ctxName)
		if err != nil {
			return nil, cli.ExitWith(cli.ExitTransient, err)
		}
		cands = append(cands, serviceCandidatesForPath(kcPath, ctxName, svcs)...)
	}
	return cands, nil
}

// candidatesInteractive runs the guided flow: the kubeconfig question
// (custom picker with inline-editable path row), context multi-select,
// service discovery, local daemon probe, remote multi-select — all huh
// forms except the question picker.
func (r *initRunner) candidatesInteractive(opts initOptions) ([]initCandidate, error) {
	kcPath, scan, err := runKubeconfigChoice(r.ctx, os.Stdin, r.out, defaultKubeconfigPath())
	if err != nil {
		return nil, err
	}
	var contexts []string
	if scan {
		contexts, err = r.selectContexts(kcPath)
		if err != nil {
			return nil, err
		}
	}
	cands := r.scanSelectedContexts(kcPath, contexts)
	if local := probeLocalDaemon(r.ctx); local != nil {
		cands = append(cands, *local)
	}
	if len(cands) == 0 {
		cand, err := r.promptManualCandidate()
		if err != nil {
			return nil, err
		}
		cands = append(cands, cand)
	} else {
		chosen, err := r.chooseCandidates(cands)
		if err != nil {
			return nil, err
		}
		cands = chosen
	}
	applyLabels(cands, opts.labels)
	return cands, nil
}

// selectContexts lists the contexts of kcPath and multi-selects them
// (all preselected) with a huh form.
func (r *initRunner) selectContexts(kcPath string) ([]string, error) {
	all, err := kubeconfigContexts(kcPath)
	if err != nil {
		_, _ = fmt.Fprintf(r.errOut, "cannot load kubeconfig %s: %v (skipping scan)\n", kcPath, err)
		return nil, nil
	}
	selected := append([]string(nil), all...)
	err = huh.NewForm(huh.NewGroup(
		huh.NewMultiSelect[string]().
			Title("Select kubeconfig contexts to scan (" + kcPath + ")").
			Options(huh.NewOptions(all...)...).
			Value(&selected),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return nil, err
	}
	return selected, nil
}

// scanSelectedContexts discovers bouine Services in each context of the
// given kubeconfig; per-context failures are warnings, not fatal.
func (r *initRunner) scanSelectedContexts(kcPath string, contexts []string) []initCandidate {
	var cands []initCandidate
	for _, ctxName := range contexts {
		svcs, err := listBouineServices(r.ctx, kcPath, ctxName)
		if err != nil {
			_, _ = fmt.Fprintf(r.errOut, "context %q: %v\n", ctxName, err)
			continue
		}
		cands = append(cands, serviceCandidatesForPath(kcPath, ctxName, svcs)...)
	}
	return cands
}

// promptManualCandidate asks name and server when nothing was discovered.
func (r *initRunner) promptManualCandidate() (initCandidate, error) {
	name, server := "local", cli.DefaultServer
	err := huh.NewForm(huh.NewGroup(
		huh.NewInput().Title("remote name").Value(&name).
			Validate(func(s string) error {
				if strings.TrimSpace(s) == "" {
					return errors.New("name must not be empty")
				}
				return nil
			}),
		huh.NewInput().Title("server (host:port, https://..., kube://<ns>/<svc>:<port>)").Value(&server).
			Validate(func(s string) error {
				if strings.TrimSpace(s) == "" {
					return errors.New("server must not be empty")
				}
				return nil
			}),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return initCandidate{}, err
	}
	return initCandidate{Name: name, Server: server, Source: "manual"}, nil
}

// chooseCandidates lets the user multi-select among discovered
// candidates (all preselected).
func (r *initRunner) chooseCandidates(cands []initCandidate) ([]initCandidate, error) {
	dedupeCandidateNames(cands)
	items := make([]string, len(cands))
	byItem := make(map[string]initCandidate, len(cands))
	for i, c := range cands {
		items[i] = fmt.Sprintf("%s  (%s, via %s)", c.Name, c.Server, c.Source)
		byItem[items[i]] = c
	}
	selected := append([]string(nil), items...)
	err := huh.NewForm(huh.NewGroup(
		huh.NewMultiSelect[string]().
			Title("Select remotes to configure").
			Options(huh.NewOptions(items...)...).
			Value(&selected),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return nil, err
	}
	chosen := make([]initCandidate, 0, len(selected))
	for _, sel := range selected {
		chosen = append(chosen, byItem[sel])
	}
	return chosen, nil
}

// promptEntry asks name, labels and credential for one candidate via a
// huh form. The credential select states the consequence of each choice
// (issue #972); a pasted token is read with echo off and returned as a
// pending write, not written here, so an aborted run touches no file.
func (r *initRunner) promptEntry(cand initCandidate) (cli.RemoteEntry, *pendingTokenWrite, error) {
	name := cand.Name
	labelsStr := cli.LabelsString(cand.Labels)
	if labelsStr == "{}" {
		labelsStr = ""
	}
	err := huh.NewForm(huh.NewGroup(
		huh.NewInput().Title("remote name").Value(&name).
			Validate(func(s string) error {
				if strings.TrimSpace(s) == "" {
					return errors.New("name must not be empty")
				}
				return nil
			}),
		huh.NewInput().Title("labels (k=v, comma-separated)").Value(&labelsStr),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return cli.RemoteEntry{}, nil, err
	}
	// The credential options are computed once from the final name, in a
	// second form: binding the live-edited name via OptionsFunc raced with
	// the input field writing it on every keystroke.
	cred := "env"
	err = huh.NewForm(huh.NewGroup(
		huh.NewSelect[string]().Title("How should bouine authenticate to this remote?").Options(
			huh.NewOption(fmt.Sprintf("environment variable (default %s), token stays in your shell", defaultTokenEnv(name)), "env"),
			huh.NewOption(fmt.Sprintf("paste a token now (saved to %s at 0600)", defaultTokenFilePath(name)), "file"),
			huh.NewOption("use an existing token file (path only, nothing written)", "file-existing"),
			huh.NewOption("no token (local or unauthenticated admin only)", "none"),
		).Value(&cred),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return cli.RemoteEntry{}, nil, err
	}
	labels, err := parseLabels(labelsStr)
	if err != nil {
		return cli.RemoteEntry{}, nil, cli.ExitWith(cli.ExitUsage, err)
	}
	entry := cli.RemoteEntry{Name: name, Server: cand.Server, Labels: labels, Context: cand.Context, Kubeconfig: cand.Kubeconfig}
	switch cred {
	case "file":
		path, token, err := r.promptNewTokenFile(name)
		if err != nil {
			return cli.RemoteEntry{}, nil, err
		}
		entry.TokenFile = path
		return entry, &pendingTokenWrite{name: name, path: path, token: token}, nil
	case "file-existing":
		path, err := r.promptExistingTokenFile()
		if err != nil {
			return cli.RemoteEntry{}, nil, err
		}
		warnIfTokenFileUnusable(r.errOut, path)
		entry.TokenFile = path
	case "env":
		envName := defaultTokenEnv(name)
		err := huh.NewForm(huh.NewGroup(
			huh.NewInput().Title("env var holding the token").Value(&envName).
				Validate(func(s string) error {
					if strings.TrimSpace(s) == "" {
						return errors.New("env var name must not be empty")
					}
					return nil
				}),
		)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
		if err != nil {
			return cli.RemoteEntry{}, nil, err
		}
		entry.TokenEnv = envName
	}
	return entry, nil, nil
}

// promptNewTokenFile asks where to save a pasted token (the default path
// is shown in the field and its description) and the token itself (echo
// off). Nothing is written here; the write is deferred until the user
// confirms the remotes-file write (issue #972).
func (r *initRunner) promptNewTokenFile(name string) (string, string, error) {
	path := defaultTokenFilePath(name)
	token := ""
	err := huh.NewForm(huh.NewGroup(
		huh.NewInput().Title("Where to save the token file?").Description("default: "+path).Value(&path).
			Validate(func(s string) error {
				if strings.TrimSpace(s) == "" {
					return errors.New("path must not be empty")
				}
				return nil
			}),
		huh.NewInput().Title("token (echo off)").EchoMode(huh.EchoModePassword).Value(&token).
			Validate(func(s string) error {
				if strings.TrimSpace(s) == "" {
					return errors.New("token must not be empty")
				}
				return nil
			}),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return "", "", err
	}
	return normalizeTokenPath(path), strings.TrimSpace(token), nil
}

// promptExistingTokenFile asks for the path of an externally managed
// token file (secret manager, SOPS, 1Password...). Nothing is written;
// only the path lands in the remotes file (issue #972).
func (r *initRunner) promptExistingTokenFile() (string, error) {
	path := ""
	err := huh.NewForm(huh.NewGroup(
		huh.NewInput().Title("Path to the existing token file (nothing will be written)").Value(&path).
			Validate(func(s string) error {
				if strings.TrimSpace(s) == "" {
					return errors.New("path must not be empty")
				}
				return nil
			}),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run()
	if err != nil {
		return "", err
	}
	return normalizeTokenPath(path), nil
}

// warnIfTokenFileUnusable prints a non-fatal warning when an existing
// token file is missing or not mode 0600; resolveToken enforces both at
// use time, so this only surfaces the mistake earlier.
func warnIfTokenFileUnusable(w io.Writer, path string) {
	fi, err := os.Stat(path) //nolint:gosec // operator-typed path, not derived from a request
	switch {
	case err != nil:
		_, _ = fmt.Fprintf(w, "warning: token file %s is not readable yet: %v\n", path, err)
	case fi.Mode().Perm() != 0o600:
		_, _ = fmt.Fprintf(w, "warning: token file %s has mode %#o; it must be 0600 when the remote is used\n", path, fi.Mode().Perm())
	}
}

// expandHome expands a leading "~/" to the user's home directory; the
// remotes-file loader only runs os.ExpandEnv, which does not touch "~".
func expandHome(path string) string {
	if path == "~" || strings.HasPrefix(path, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, strings.TrimPrefix(path[1:], "/"))
		}
	}
	return path
}

// normalizeTokenPath canonicalizes a typed token-file path so the string
// passed to the token-file writer and the string stored in the remotes
// file are identical: resolveToken runs os.ExpandEnv on the stored value
// at use time, so env vars (and a leading ~) must be expanded up front.
// The result is absolutized because resolveToken resolves the stored path
// against the cwd of whatever command runs later, not the init cwd.
func normalizeTokenPath(path string) string {
	path = expandHome(os.ExpandEnv(strings.TrimSpace(path)))
	if abs, err := filepath.Abs(path); err == nil {
		return abs
	}
	return path
}

// confirmWrite asks before touching the remotes file (interactive only).
func (r *initRunner) confirmWrite(path string, partial bool) error {
	write := !partial
	title := "Write " + path + " (0600)?"
	if partial {
		title = "Some remotes failed verification — write anyway? (" + path + ")"
	}
	if err := huh.NewForm(huh.NewGroup(
		huh.NewConfirm().Title(title).
			Affirmative("Yes, write it").
			Negative("No, abort").
			Value(&write),
	)).WithProgramOptions(tea.WithContext(r.ctx)).Run(); err != nil {
		return err
	}
	if !write {
		return ErrAbortInit
	}
	return nil
}

// buildEntryNonInteractive derives the remotes-file entry from flags.
// With --token-file the token value is taken from $BOUINE_TOKEN or
// $BOUINE_TOKEN_<NAME> and written to the file at 0600; the value never
// lands in the remotes file or in output.
func buildEntryNonInteractive(cand initCandidate, opts initOptions) (cli.RemoteEntry, error) {
	entry := cli.RemoteEntry{Name: cand.Name, Server: cand.Server, Labels: cand.Labels, Context: cand.Context, Kubeconfig: cand.Kubeconfig}
	if opts.tokenFile != "" {
		token := os.Getenv(cli.EnvToken)
		if token == "" {
			token = os.Getenv(defaultTokenEnv(cand.Name))
		}
		if token == "" {
			return cli.RemoteEntry{}, cli.ExitWith(cli.ExitUsage, fmt.Errorf("no token available: set $%s or $%s", cli.EnvToken, defaultTokenEnv(cand.Name)))
		}
		// Non-interactive --token-file keeps its historical behavior:
		// the file is (re)written from $BOUINE_TOKEN without prompting.
		if err := overwriteTokenFile(opts.tokenFile, token); err != nil {
			return cli.RemoteEntry{}, cli.ExitWith(cli.ExitLocal, err)
		}
		entry.TokenFile = opts.tokenFile
		return entry, nil
	}
	entry.TokenEnv = opts.tokenEnv
	if entry.TokenEnv == "" {
		entry.TokenEnv = defaultTokenEnv(cand.Name)
	}
	return entry, nil
}

// verifyRemote probes GET /version then an authenticated GET /v1/status
// (the kube:// version gate runs inside cli.ClientForRemote). A pasted token
// is used directly instead of reading the token file, which is written
// only after verification.
func verifyRemote(ctx context.Context, entry cli.RemoteEntry, pastedToken string) error {
	var remote bouineapi.Remote
	if pastedToken != "" {
		remote = bouineapi.Remote{Name: entry.Name, Server: entry.Server, Token: pastedToken, Labels: entry.Labels, Context: entry.Context, Kubeconfig: entry.Kubeconfig}
	} else {
		var err error
		remote, err = entry.ToRemote()
		if err != nil {
			return err
		}
	}
	client, err := cli.ClientForRemote(ctx, remote)
	if err != nil {
		return err
	}
	// kube:// remotes were already probed and version-gated inside
	// cli.ClientForRemote; probing /version again would only wrap the same
	// failure in a second prefix.
	if !strings.HasPrefix(entry.Server, "kube://") {
		if _, err := client.Version(ctx); err != nil {
			return fmt.Errorf("version probe: %w", err)
		}
	}
	// Node-local probe: verifyRemote checks reachability, it must not
	// pay a peer fan-out (issue #971 default is the cluster view).
	if _, err := client.Status(ctx, true); err != nil {
		return fmt.Errorf("status probe: %w", err)
	}
	return nil
}

// smokeTestPeers runs the post-write smoke test (cluster peers) and
// returns the peer count.
func smokeTestPeers(ctx context.Context, entry cli.RemoteEntry) (int, error) {
	remote, err := entry.ToRemote()
	if err != nil {
		return 0, err
	}
	client, err := cli.ClientForRemote(ctx, remote)
	if err != nil {
		return 0, err
	}
	peers, err := client.Peers(ctx)
	if err != nil {
		return 0, err
	}
	return len(peers), nil
}

// withCurrentRemote sets current-remote in raw remotes-file bytes,
// preserving comments and key order.
func withCurrentRemote(data []byte, name string) ([]byte, error) {
	if name == "" {
		return data, nil
	}
	if len(data) == 0 {
		return nil, errors.New("cannot set current-remote on an empty remotes file")
	}
	var node yaml.Node
	if err := yaml.Unmarshal(data, &node); err != nil {
		return nil, err
	}
	root := cli.Mapping(&node)
	if root == nil {
		return nil, errors.New("remotes file root is not a mapping")
	}
	cli.SetMappingValue(root, "current-remote", name)
	return yaml.Marshal(&node)
}

// applyLabels merges extra labels into every candidate.
func applyLabels(cands []initCandidate, labels map[string]string) {
	for i := range cands {
		for k, v := range labels {
			if cands[i].Labels == nil {
				cands[i].Labels = map[string]string{}
			}
			cands[i].Labels[k] = v
		}
	}
}

// defaultTokenFilePath suggests ~/.config/bouine/<name>.token.
func defaultTokenFilePath(name string) string {
	base := os.Getenv("XDG_CONFIG_HOME")
	if base == "" {
		if home, err := os.UserHomeDir(); err == nil {
			base = filepath.Join(home, ".config")
		}
	}
	return filepath.Join(base, "bouine", sanitizeRemoteName(name)+".token")
}

func copyLabels(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func readRemotesRawOrEmpty(path string) ([]byte, error) {
	data, err := os.ReadFile(path) //nolint:gosec // operator-configured remotes file path
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read remotes file: %w", err)
	}
	return data, nil
}
