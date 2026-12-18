//go:build !linux

package agents

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckpointFSPlatformUnsupported(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	fs, err := openCheckpointFileOperations(filepath.Join(dir, "state"))
	if fs != nil || !errors.Is(err, errCheckpointUnsupported) {
		t.Fatal("unsupported platform accepted", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("unsupported open touched caller directory", err)
	}
}
