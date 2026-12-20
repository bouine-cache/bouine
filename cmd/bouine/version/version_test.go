package version

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/pkg/api"
)

// TestPrintPeerVersions_Uniform pins the issue #971 version output:
// every peer's gossiped version is listed, no warning when uniform.
func TestPrintPeerVersions_Uniform(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	err := printPeerVersions(&b, "v1.2.3", []api.PeerInfo{
		{Name: "bouine-0", Version: "v1.2.3"},
		{Name: "bouine-1", Version: "v1.2.3"},
		{Name: "old-peer"}, // older daemon: Version not populated, skipped
	})
	require.NoError(t, err)
	out := b.String()
	assert.Contains(t, out, "  peer bouine-0: v1.2.3\n")
	assert.Contains(t, out, "  peer bouine-1: v1.2.3\n")
	assert.NotContains(t, out, "old-peer")
	assert.NotContains(t, out, "MISMATCH")
	assert.NotContains(t, out, "warning")
}

// TestPrintPeerVersions_MismatchWarns pins the rolling-upgrade signal
// (issue #971): a differing peer version is marked and warned about.
func TestPrintPeerVersions_MismatchWarns(t *testing.T) {
	t.Parallel()
	var b strings.Builder
	err := printPeerVersions(&b, "v1.2.3", []api.PeerInfo{
		{Name: "bouine-0", Version: "v1.2.3"},
		{Name: "bouine-1", Version: "v1.2.4"},
	})
	require.NoError(t, err)
	out := b.String()
	assert.Contains(t, out, "  peer bouine-1: v1.2.4  MISMATCH\n")
	assert.Contains(t, out, "warning: peer daemon versions differ")
}
