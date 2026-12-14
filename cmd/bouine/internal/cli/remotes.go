package cli

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/bouine-cache/bouine/pkg/bouineapi"
)

// Flag and environment names for the remotes file and remote
// selection (issue #953, ADR-0076).
const (
	flagRemotesFile = "remotes-file"
	flagConfigFile  = "config-file"
	FlagRemote      = "remote"
	FlagSelector    = "selector"

	envRemotesFile = "BOUINE_REMOTES_FILE" //nolint:gosec // env var name, not a credential value
	envConfigFile  = "BOUINE_CONFIG_FILE"  //nolint:gosec // env var name, not a credential value
)

// RemotesFile is the parsed remotes file: the current-remote pin and
// the named remotes.
type RemotesFile struct {
	path          string
	CurrentRemote string        `yaml:"current-remote"`
	Remotes       []RemoteEntry `yaml:"remotes"`
}

// RemoteEntry is one named remote in the remotes file: a server
// address, a credential source (token env or file), optional
// kubeconfig pins for kube:// servers, and selection labels.
type RemoteEntry struct {
	Labels        map[string]string `yaml:"labels"`
	Name          string            `yaml:"name"`
	Server        string            `yaml:"server"`
	Context       string            `yaml:"context,omitempty"`    // kubeconfig context pin for kube:// servers
	Kubeconfig    string            `yaml:"kubeconfig,omitempty"` // kubeconfig file pin for kube:// servers
	TokenEnv      string            `yaml:"token-env"`
	TokenFile     string            `yaml:"token-file"`
	AllowInsecure bool              `yaml:"allow-insecure"`
}

// ConfigFilePath resolves --config-file > $BOUINE_CONFIG_FILE >
// $XDG_CONFIG_HOME/bouine/config.yaml (~/.config/bouine/config.yaml).
// For backward compatibility, if config.yaml does not exist but the old
// remotes.yaml does, the old path is used instead. --remotes-file and
// $BOUINE_REMOTES_FILE are honored as aliases.
func ConfigFilePath(cmd *cobra.Command) string {
	if f := FlagOrEnv(cmd, flagRemotesFile, envRemotesFile, ""); f != "" {
		return f
	}
	if f := FlagOrEnv(cmd, flagConfigFile, envConfigFile, ""); f != "" {
		return f
	}
	base := ""
	if xdg := os.Getenv("XDG_CONFIG_HOME"); xdg != "" {
		base = filepath.Join(xdg, "bouine")
	} else if home, err := os.UserHomeDir(); err == nil {
		base = filepath.Join(home, ".config", "bouine")
	}
	if base == "" {
		return ""
	}
	cfg := filepath.Join(base, "config.yaml")
	if _, err := os.Stat(cfg); err == nil { //nolint:gosec // path built from XDG/home, not user input
		return cfg
	}
	legacy := filepath.Join(base, "remotes.yaml")
	if _, err := os.Stat(legacy); err == nil { //nolint:gosec // path built from XDG/home, not user input
		return legacy
	}
	return cfg
}

// RemotesFilePath resolves to the main config file (config.yaml, falling
// back to the legacy remotes.yaml).
func RemotesFilePath(cmd *cobra.Command) string {
	return ConfigFilePath(cmd)
}

// LoadRemotesFile reads and validates the remotes file. A missing or
// empty file is not an error; it yields an empty file.
func LoadRemotesFile(path string) (*RemotesFile, error) {
	rf := &RemotesFile{path: path}
	if path == "" {
		return rf, nil
	}
	data, err := os.ReadFile(path) //nolint:gosec // operator-configured remotes file path
	if errors.Is(err, os.ErrNotExist) {
		return rf, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read remotes file: %w", err)
	}
	if len(data) == 0 {
		return rf, nil
	}
	if err := yaml.Unmarshal(data, rf); err != nil {
		return nil, fmt.Errorf("parse remotes file %s: %w", path, err)
	}
	if err := ValidateRemotes(rf, path); err != nil {
		return nil, err
	}
	return rf, nil
}

// ValidateRemotes enforces the remotes-file invariants. It runs on load
// and again before any atomic write so a corrupted file is never
// persisted (issue #967).
func ValidateRemotes(rf *RemotesFile, path string) error {
	seen := map[string]bool{}
	for _, r := range rf.Remotes {
		if r.Name == "" {
			return fmt.Errorf("remotes file %s: entry without a name", path)
		}
		if seen[r.Name] {
			return fmt.Errorf("remotes file %s: duplicate remote name %q", path, r.Name)
		}
		seen[r.Name] = true
		if r.Server == "" {
			return fmt.Errorf("remotes file %s: remote %q has no server", path, r.Name)
		}
		if r.TokenEnv != "" && r.TokenFile != "" {
			return fmt.Errorf("remotes file %s: remote %q sets both token-env and token-file", path, r.Name)
		}
		if r.Context != "" && !strings.HasPrefix(r.Server, "kube://") {
			return fmt.Errorf("remotes file %s: remote %q sets context but its server is not kube://", path, r.Name)
		}
		if r.Kubeconfig != "" && !strings.HasPrefix(r.Server, "kube://") {
			return fmt.Errorf("remotes file %s: remote %q sets kubeconfig but its server is not kube://", path, r.Name)
		}
	}
	return nil
}

// resolveToken returns the credential for a remote entry. A token-file
// must be mode 0600. A literal token in the file is unsupported.
func (r RemoteEntry) resolveToken() (string, error) {
	switch {
	case r.TokenEnv != "":
		v := os.Getenv(r.TokenEnv)
		if v == "" {
			return "", fmt.Errorf("remote %q: environment variable %s is not set", r.Name, r.TokenEnv)
		}
		return v, nil
	case r.TokenFile != "":
		p := os.ExpandEnv(r.TokenFile)
		fi, err := os.Stat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("remote %q: token file %s is missing", r.Name, p)
			}
			return "", fmt.Errorf("remote %q: token file %s: %w", r.Name, p, err)
		}
		if fi.Mode().Perm() != 0o600 {
			return "", fmt.Errorf("remote %q: token file %s must be mode 0600, got %o", r.Name, p, fi.Mode().Perm())
		}
		data, err := os.ReadFile(p) //nolint:gosec // operator-configured path, 0600 enforced above
		if err != nil {
			return "", fmt.Errorf("remote %q: read token file: %w", r.Name, err)
		}
		return strings.TrimSpace(string(data)), nil
	}
	return "", nil
}

// ToRemote converts an entry to a bouineapi.Remote.
func (r RemoteEntry) ToRemote() (bouineapi.Remote, error) {
	token, err := r.resolveToken()
	if err != nil {
		return bouineapi.Remote{}, err
	}
	return bouineapi.Remote{Name: r.Name, Server: r.Server, Token: token, Labels: r.Labels, Context: r.Context, Kubeconfig: r.Kubeconfig}, nil
}

// ResolveRemotes applies the resolution matrix from issue #953:
// --server/$BOUINE_SERVER, --remote and --selector: --server may combine
// with --remote/--selector as an additional ad-hoc target (fan-out over
// both); --remote and --selector remain mutually exclusive. Without any
// of them the file's current-remote is used, falling back to the default
// server.
// remotesFileFallback decides what a failed remotes-file load means: a
// malformed file must not be silently ignored when the user explicitly
// asked for a named remote or selector from it, but --server alone
// stays ad-hoc and keeps working.
func remotesFileFallback(out []bouineapi.Remote, err error, serverSet bool, remoteFlag, selector string) ([]bouineapi.Remote, error) {
	if serverSet && remoteFlag == "" && selector == "" {
		return out, nil
	}
	return nil, err
}

// ResolveRemotes resolves the remotes a command targets: the
// --remote/--selector selection, the ad-hoc --server remote, the
// file's current-remote, or the built-in default.
func ResolveRemotes(cmd *cobra.Command) ([]bouineapi.Remote, error) {
	serverSet := LookupFlag(cmd, FlagServer) != nil && LookupFlag(cmd, FlagServer).Changed || os.Getenv(EnvServer) != ""
	remoteFlag := FlagOrEnv(cmd, FlagRemote, "", "")
	selector := FlagOrEnv(cmd, FlagSelector, "", "")

	if remoteFlag != "" && selector != "" {
		return nil, errors.New("--remote and --selector are mutually exclusive")
	}

	var out []bouineapi.Remote
	if serverSet {
		server := FlagOrEnv(cmd, FlagServer, EnvServer, DefaultServer)
		token := FlagOrEnv(cmd, FlagToken, EnvToken, "")
		out = append(out, bouineapi.Remote{Name: "adhoc", Server: server, Token: token})
	}

	rf, err := LoadRemotesFile(RemotesFilePath(cmd))
	if err != nil {
		return remotesFileFallback(out, err, serverSet, remoteFlag, selector)
	}

	if remoteFlag != "" {
		r, err := findRemote(remoteFlag, rf)
		if err != nil {
			return nil, err
		}
		return append(out, r...), nil
	}

	if selector != "" {
		r, err := selectByLabels(selector, rf)
		if err != nil {
			return nil, err
		}
		return append(out, r...), nil
	}
	if len(out) > 0 {
		// --server alone stays ad-hoc (backwards compatible); it fans
		// out only together with an explicit --remote/--selector above.
		return out, nil
	}
	if rf.CurrentRemote != "" {
		return findRemote(rf.CurrentRemote, rf)
	}
	return []bouineapi.Remote{{Name: "default", Server: DefaultServer, Token: FlagOrEnv(cmd, FlagToken, EnvToken, "")}}, nil
}

func selectByLabels(selector string, rf *RemotesFile) ([]bouineapi.Remote, error) {
	pairs := strings.Split(selector, ",")
	var matched []bouineapi.Remote
	for _, e := range rf.Remotes {
		r := bouineapi.Remote{Name: e.Name, Server: e.Server, Labels: e.Labels, Context: e.Context}
		if r.MatchesSelector(pairs) {
			matched = append(matched, mustRemote(e))
		}
	}
	if len(matched) == 0 {
		return nil, fmt.Errorf("selector %q matched no remotes", selector)
	}
	return matched, nil
}

func findRemote(name string, rf *RemotesFile) ([]bouineapi.Remote, error) {
	if e := findRemoteEntry(name, rf); e != nil {
		return []bouineapi.Remote{mustRemote(*e)}, nil
	}
	kind := "unknown remote"
	if name == rf.CurrentRemote {
		kind = "current-remote"
	}
	return nil, fmt.Errorf("%s %q not found in %s", kind, name, rf.path)
}

// findRemoteEntry returns the raw entry for name, or nil.
func findRemoteEntry(name string, rf *RemotesFile) *RemoteEntry {
	for i := range rf.Remotes {
		if rf.Remotes[i].Name == name {
			return &rf.Remotes[i]
		}
	}
	return nil
}

// mustRemote converts an entry, returning a zero Remote on error; the
// caller surfaces the error via warnDuplicateTokens or the fan-out.
func mustRemote(e RemoteEntry) bouineapi.Remote {
	r, err := e.ToRemote()
	if err != nil {
		r = bouineapi.Remote{Name: e.Name, Server: e.Server, Labels: e.Labels, Context: e.Context, Kubeconfig: e.Kubeconfig}
	}
	return r
}

// isLoopbackHost reports whether host is a loopback literal (127.0.0.0/8
// or ::1). DNS names are intentionally out of scope for v1.
func isLoopbackHost(host string) bool {
	if host == "::1" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// checkWriteTransport refuses plaintext write calls to non-loopback
// remotes unless the remote opts in with allow-insecure.
func checkWriteTransport(server string, allowInsecure bool) error {
	scheme, rest, ok := strings.Cut(server, "://")
	if !ok {
		scheme, rest = "http", server
	}
	if scheme != "http" {
		return nil
	}
	host, _, _ := net.SplitHostPort(rest)
	if host == "" {
		host = rest
	}
	if isLoopbackHost(host) || allowInsecure {
		return nil
	}
	return fmt.Errorf("refusing plaintext write to non-loopback remote %q: use https:// or a kube:// remote, or set allow-insecure: true on the remote", server)
}

// warnDuplicateTokens warns when several remotes resolve to the same
// token value: one leaked credential would then fan out fleet-wide.
func warnDuplicateTokens(cmd *cobra.Command, remotes []bouineapi.Remote) {
	byToken := map[string][]string{}
	for _, r := range remotes {
		if r.Token != "" {
			byToken[r.Token] = append(byToken[r.Token], r.Name)
		}
	}
	for _, names := range byToken {
		if len(names) > 1 {
			_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: remotes %s share the same credential value; a single leak fans out to all of them\n", strings.Join(names, ", "))
		}
	}
}

// CredSource renders how a remote authenticates (env, file, or none).
func CredSource(r RemoteEntry) string {
	switch {
	case r.TokenEnv != "":
		return "env:" + r.TokenEnv
	case r.TokenFile != "":
		return "file:" + r.TokenFile
	}
	return "none"
}

// LabelsString renders a label set in the compact {k=v,...} form.
func LabelsString(labels map[string]string) string {
	if len(labels) == 0 {
		return "{}"
	}
	out := "{"
	first := true
	for k, v := range labels {
		if !first {
			out += ","
		}
		first = false
		out += k + "=" + v
	}
	return out + "}"
}

// Mapping returns the root mapping node of a YAML document, or nil.
func Mapping(node *yaml.Node) *yaml.Node {
	if node.Kind == yaml.DocumentNode && len(node.Content) > 0 {
		node = node.Content[0]
	}
	if node.Kind == yaml.MappingNode {
		return node
	}
	return nil
}

// SetMappingValue sets key to value in a mapping node, preserving
// order and comments by editing in place.
func SetMappingValue(m *yaml.Node, key, value string) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1].Value = value
			return
		}
	}
	m.Content = append(m.Content,
		&yaml.Node{Kind: yaml.ScalarNode, Value: key},
		&yaml.Node{Kind: yaml.ScalarNode, Value: value})
}
