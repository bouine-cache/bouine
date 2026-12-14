// Package testfile writes content to a named file in a fresh
// temporary directory and returns its path, for tests that need a
// config or data file on disk.
package testfile

import (
	"os"
	"path/filepath"
	"testing"
)

// Write writes content to name inside a fresh temp dir and returns
// the file path.
func Write(t testing.TB, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}
