package initcmd

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	"gopkg.in/yaml.v3"

	"github.com/bouine-cache/bouine/cmd/bouine/internal/cli"
)

// upsertRemoteEntry returns data with entry inserted or replacing the
// existing entry of the same name, and current-remote set. The file is
// edited through yaml.Node so comments and key order survive (same
// approach as setCurrentRemote). Empty input yields a fresh document.
func upsertRemoteEntry(data []byte, entry cli.RemoteEntry, currentRemote string) ([]byte, error) {
	var node yaml.Node
	if len(bytes.TrimSpace(data)) == 0 {
		node = yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{{Kind: yaml.MappingNode}}}
	} else if err := yaml.Unmarshal(data, &node); err != nil {
		return nil, fmt.Errorf("parse remotes file: %w", err)
	}
	root := cli.Mapping(&node)
	if root == nil {
		return nil, errors.New("remotes file root is not a mapping")
	}

	// An upsert that does not re-pin keeps the existing pins: a manual
	// --server re-run (labels, credential) must not silently drop the
	// kubeconfig context/file a discovery run pinned, or the remote
	// resolves against the default kubeconfig again (issue #967).
	if seq := mappingValue(root, "remotes"); seq != nil && seq.Kind == yaml.SequenceNode {
		entry = mergePinsOnUpsert(seq, entry)
	}

	entryData, err := yaml.Marshal(entry)
	if err != nil {
		return nil, fmt.Errorf("marshal remote entry: %w", err)
	}
	var entryNode yaml.Node
	if err := yaml.Unmarshal(entryData, &entryNode); err != nil {
		return nil, fmt.Errorf("reparse remote entry: %w", err)
	}

	seq := mappingValue(root, "remotes")
	if seq == nil {
		seq = &yaml.Node{Kind: yaml.SequenceNode}
		root.Content = append(root.Content,
			&yaml.Node{Kind: yaml.ScalarNode, Value: "remotes"}, seq)
	}
	if seq.Kind == yaml.ScalarNode && seq.Tag == "!!null" {
		*seq = yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	}
	if seq.Kind != yaml.SequenceNode {
		return nil, errors.New(`remotes file: "remotes" is not a list`)
	}
	upsertIntoSeq(seq, &entryNode, entry.Name)
	if currentRemote != "" {
		cli.SetMappingValue(root, "current-remote", currentRemote)
	}
	return yaml.Marshal(&node)
}

// upsertIntoSeq replaces the named entry in the remotes sequence, or
// appends it when absent, keeping a replaced entry's comments attached
// to the new node.
func upsertIntoSeq(seq *yaml.Node, entryNode *yaml.Node, name string) {
	for i, item := range seq.Content {
		if nameNode := mappingValue(item, "name"); nameNode != nil && nameNode.Value == name {
			newNode := entryNode.Content[0]
			newNode.HeadComment = item.HeadComment
			newNode.LineComment = item.LineComment
			newNode.FootComment = item.FootComment
			seq.Content[i] = newNode
			return
		}
	}
	seq.Content = append(seq.Content, entryNode.Content[0])
}

// mergePinsOnUpsert carries the existing entry's kubeconfig context
// and file pins into an upsert that does not set them itself.
// Repointing the server drops them: pins of another cluster would be
// wrong. Non-kube:// servers keep nothing (cli.ValidateRemotes rejects pins
// on them anyway).
func mergePinsOnUpsert(seq *yaml.Node, entry cli.RemoteEntry) cli.RemoteEntry {
	for _, item := range seq.Content {
		name := mappingValue(item, "name")
		if name == nil || name.Value != entry.Name {
			continue
		}
		var old cli.RemoteEntry
		if err := item.Decode(&old); err == nil && old.Server == entry.Server && strings.HasPrefix(entry.Server, "kube://") {
			if entry.Context == "" {
				entry.Context = old.Context
			}
			if entry.Kubeconfig == "" {
				entry.Kubeconfig = old.Kubeconfig
			}
		}
		return entry
	}
	return entry
}

// mappingValue returns the value node for key in a mapping node, or nil.
func mappingValue(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// writeRemotesAtomic persists data at path without ever leaving a
// half-written file: the payload is validated first, an exclusive flock
// serializes concurrent writers, the previous file is kept as .bak, and
// the new content goes through a 0600 temp file + fsync + rename + dir
// fsync (issue #967).
func writeRemotesAtomic(path string, data []byte, keepBackup bool) error {
	return updateRemotesFile(path, func([]byte) ([]byte, error) { return data, nil }, keepBackup)
}

// updateRemotesFile performs a locked read-modify-write of the remotes
// file: the current content is read, transformed by mutate, validated,
// backed up and atomically replaced while holding the flock, so
// concurrent writers serialize instead of losing each other's updates
// (issue #967).
func updateRemotesFile(path string, mutate func(data []byte) ([]byte, error), keepBackup bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config dir %s: %w", dir, err)
	}
	unlock, err := lockFile(path)
	if err != nil {
		return err
	}
	defer unlock()

	data, err := readRemotesRawOrEmpty(path)
	if err != nil {
		return err
	}
	data, err = mutate(data)
	if err != nil {
		return err
	}
	rf := &cli.RemotesFile{}
	if err := yaml.Unmarshal(data, rf); err != nil {
		return fmt.Errorf("validate remotes payload: %w", err)
	}
	if err := cli.ValidateRemotes(rf, path); err != nil {
		return err
	}

	if keepBackup {
		if err := backupExisting(path); err != nil {
			return err
		}
	}
	if err := writeTempRename(dir, path, data); err != nil {
		return err
	}
	return fsyncDir(dir)
}

// lockFile takes an exclusive flock on path+".lock" and returns the
// unlock func.
func lockFile(path string) (func(), error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // operator-configured remotes file path
	if err != nil {
		return nil, fmt.Errorf("open lock file: %w", err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return func() {
		_ = unix.Flock(int(lock.Fd()), unix.LOCK_UN)
		_ = lock.Close()
	}, nil
}

// backupExisting copies the current remotes file to path+".bak".
func backupExisting(path string) error {
	old, err := os.ReadFile(path) //nolint:gosec // operator-configured remotes file path
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(old) == 0) {
		return nil // nothing to back up
	}
	if err != nil {
		return fmt.Errorf("read existing remotes file for backup: %w", err)
	}
	if err := os.WriteFile(path+".bak", old, 0o600); err != nil { //nolint:gosec // operator-configured remotes file path
		return fmt.Errorf("write backup: %w", err)
	}
	return nil
}

// writeTempRename writes data to a 0600 temp file in dir, fsyncs it and
// renames it over path.
func writeTempRename(dir, path string, data []byte) error {
	tmp, err := os.CreateTemp(dir, ".remotes-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if err := os.Chmod(tmpName, 0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("fsync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("rename remotes file: %w", err)
	}
	return nil
}

// fsyncDir flushes the directory entry so the rename is durable.
func fsyncDir(dir string) error {
	d, err := os.Open(dir) //nolint:gosec // config dir derived from the operator-configured remotes file path
	if err != nil {
		return fmt.Errorf("open config dir for fsync: %w", err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("fsync config dir: %w", err)
	}
	return nil
}

// errTokenFileExists is returned by createTokenFile when path already
// exists (issue #972: never truncate silently).
var errTokenFileExists = errors.New("token file already exists")

// createTokenFile stores a bearer token in a new file at path with mode
// 0600 (the mode cli.LoadRemotesFile requires). An existing file is left
// untouched and errTokenFileExists is returned.
func createTokenFile(path, token string) error {
	return writeTokenFile(path, token)
}

// overwriteTokenFile stores a bearer token at path, replacing any
// existing file atomically (0600 temp file + fsync + rename), so a
// failed write never leaves a truncated token behind.
func overwriteTokenFile(path, token string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create token dir %s: %w", dir, err)
	}
	return writeTempRename(dir, path, []byte(token+"\n"))
}

// writeTokenFile creates a new token file at path with mode 0600 and
// writes token to it. An existing file is left untouched and
// errTokenFileExists is returned (O_EXCL, so dangling symlinks cannot be
// clobbered either). The created file is removed again when the write
// fails, so a half-written token file never blocks the next run.
func writeTokenFile(path, token string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create token dir %s: %w", dir, err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600) //nolint:gosec // operator-configured token file path
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: %s", errTokenFileExists, path)
		}
		return fmt.Errorf("create token file: %w", err)
	}
	if _, err := f.WriteString(token + "\n"); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("write token file: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("close token file: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("chmod token file: %w", err)
	}
	return nil
}
