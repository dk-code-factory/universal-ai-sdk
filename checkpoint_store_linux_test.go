//go:build linux

package agents

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckpointStoreFilesystemRoundTrip(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "checkpoint.json")
	codec := checkpointTestCodec(t, checkpointReadLimits{})
	open := func() *checkpointStore {
		t.Helper()
		files, err := openCheckpointFileOperations(path)
		if err != nil {
			t.Fatal(err)
		}
		store, err := newCheckpointStore(files, codec, checkpointStoreLimits{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.close() })
		return store
	}
	s := open()
	c := checkpointTestCandidate(t)
	ctx := context.Background()
	if r, err := s.commit(ctx, c); err != nil || !r.Confirmed {
		t.Fatal(r, err)
	}
	if other, err := openCheckpointFileOperations(path); !errors.Is(err, errCheckpointBusy) {
		if other != nil {
			_ = other.close()
		}
		t.Fatal("store lost writer exclusion", err)
	}
	next := checkpointStoreNext(t, c)
	if r, err := s.commit(ctx, next); err != nil || !r.Confirmed {
		t.Fatal(r, err)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	reopened := open()
	confirmed, pending, err := reopened.snapshot(ctx)
	if err != nil || confirmed != nil || pending.artifactDigest != next.artifactDigest {
		t.Fatal("reopen changed candidate or certified durability", err)
	}
	if r, err := reopened.confirm(ctx, pending.artifactDigest); err != nil || !r.Confirmed {
		t.Fatal(r, err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("unsafe artifact permissions", err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".universal-checkpoint-tmp-") {
			t.Fatal("successful commit retained temporary", entry.Name())
		}
	}
}
