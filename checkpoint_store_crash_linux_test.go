//go:build linux

package agents

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// Decorators terminate only after the real operation succeeds. os.Exit skips
// deferred cleanup and leaves descriptor release to process termination. These
// tests exercise process crashes; they do not simulate host power loss.
type checkpointCrashFiles struct {
	checkpointFileOperations
	after   func(string)
	partial bool
}

func (f *checkpointCrashFiles) step(phase string, err error) {
	if err == nil && f.after != nil {
		f.after(phase)
	}
}
func (f *checkpointCrashFiles) createTemp() (checkpointTemporary, error) {
	temp, err := f.checkpointFileOperations.createTemp()
	f.step("create", err)
	if err != nil {
		return nil, err
	}
	return &checkpointCrashTemporary{checkpointTemporary: temp, files: f}, nil
}
func (f *checkpointCrashFiles) rename(name string) error {
	err := f.checkpointFileOperations.rename(name)
	f.step("rename", err)
	return err
}
func (f *checkpointCrashFiles) syncDirectory() error {
	err := f.checkpointFileOperations.syncDirectory()
	f.step("directory-sync", err)
	return err
}

type checkpointCrashTemporary struct {
	checkpointTemporary
	files *checkpointCrashFiles
}

func (f *checkpointCrashTemporary) Write(b []byte) (int, error) {
	if f.files.partial {
		b = b[:len(b)/2]
	}
	n, err := f.checkpointTemporary.Write(b)
	f.files.step("write", err)
	return n, err
}
func (f *checkpointCrashTemporary) Sync() error {
	err := f.checkpointTemporary.Sync()
	f.files.step("file-sync", err)
	return err
}
func (f *checkpointCrashTemporary) Close() error {
	err := f.checkpointTemporary.Close()
	f.files.step("file-close", err)
	return err
}

func checkpointCrashOpen(t *testing.T, path string) (*checkpointStore, *checkpointCrashFiles) {
	t.Helper()
	files, err := openCheckpointFileOperations(path)
	if err != nil {
		t.Fatal(err)
	}
	f := &checkpointCrashFiles{checkpointFileOperations: files}
	s, err := newCheckpointStore(f, checkpointTestCodec(t, checkpointReadLimits{}), checkpointStoreLimits{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.close(); err != nil {
			t.Error(err)
		}
	})
	return s, f
}

func checkpointCrashPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(dir, "checkpoint")
}

func checkpointCrashSeed(t *testing.T, path string) *checkpointCandidate {
	t.Helper()
	s, _ := checkpointCrashOpen(t, path)
	c := checkpointTestCandidate(t)
	if receipt, err := s.commit(context.Background(), c); err != nil || !receipt.Confirmed {
		t.Fatal("seed commit", receipt, err)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	return c
}

func checkpointCrashRun(t *testing.T, path, mode, phase string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCheckpointCrashHelper$", "-test.count=1")
	cmd.WaitDelay = time.Second
	cmd.Env = append(os.Environ(), "UNIVERSAL_CHECKPOINT_CRASH_HELPER="+mode,
		"UNIVERSAL_CHECKPOINT_CRASH_PATH="+path, "UNIVERSAL_CHECKPOINT_CRASH_PHASE="+phase)
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("subprocess exceeded local deadline: %v: %s", ctx.Err(), output)
	}
	if mode == "crash" {
		var exited *exec.ExitError
		if !errors.As(err, &exited) || exited.ExitCode() != 57 || string(output) != "crash:"+phase+"\n" {
			t.Fatalf("selected crash boundary not reached: %v: %s", err, output)
		}
	} else if err != nil {
		t.Fatalf("exclusion probe: %v: %s", err, output)
	}
}

func TestCheckpointCrashHelper(t *testing.T) {
	mode := os.Getenv("UNIVERSAL_CHECKPOINT_CRASH_HELPER")
	if mode == "" {
		t.Parallel()
		return
	}
	path := os.Getenv("UNIVERSAL_CHECKPOINT_CRASH_PATH")
	if mode == "probe-busy" {
		files, err := openCheckpointFileOperations(path)
		if files != nil {
			_ = files.close()
		}
		if files != nil || !errors.Is(err, errCheckpointBusy) {
			t.Fatal("other process acquired owned store", err)
		}
		return
	}
	s, files := checkpointCrashOpen(t, path)
	if mode == "probe-open" {
		return
	}
	if mode != "crash" {
		t.Fatal("unknown helper mode")
	}
	ctx := context.Background()
	c := checkpointTestCandidate(t)
	_, pending, err := s.snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pending != nil {
		if _, err := s.confirm(ctx, pending.artifactDigest); err != nil {
			t.Fatal(err)
		}
		c = checkpointStoreNext(t, pending)
	}
	phase := os.Getenv("UNIVERSAL_CHECKPOINT_CRASH_PHASE")
	files.partial = phase == "partial-write"
	crash := func() {
		fmt.Println("crash:" + phase)
		os.Exit(57)
	}
	files.after = func(op string) {
		if op == phase || phase == "partial-write" && op == "write" {
			crash()
		}
	}
	receipt, err := s.commit(ctx, c)
	if err != nil || !receipt.Confirmed || receipt.ArtifactDigest != c.artifactDigest {
		t.Fatal("commit failed before lost receipt", receipt, err)
	}
	if phase == "receipt-loss" {
		// The commit returned success inside the child, but its caller never
		// receives that receipt. A later read still cannot certify durability.
		crash()
	}
	t.Fatal("selected boundary was never reached")
}

func checkpointCrashAssertVisible(t *testing.T, s *checkpointStore, want *checkpointCandidate) {
	t.Helper()
	confirmed, pending, err := s.snapshot(context.Background())
	if err != nil || confirmed != nil {
		t.Fatal("reopen certified durability", err)
	}
	if want == nil {
		if pending != nil {
			t.Fatal("unpublished candidate became visible")
		}
		return
	}
	if pending == nil || pending.artifactDigest != want.artifactDigest || !bytes.Equal(pending.bytes, want.bytes) || !reflect.DeepEqual(pending.envelope.Header, want.envelope.Header) {
		t.Fatal("reopen lost exact complete candidate or lineage")
	}
	if receipt, err := s.confirm(context.Background(), strings.Repeat("0", 64)); !errors.Is(err, errCheckpointConflict) || receipt.Confirmed || receipt.ArtifactDigest != want.artifactDigest {
		t.Fatal("wrong identity changed pending confirmation", receipt, err)
	}
	if receipt, err := s.confirm(context.Background(), want.artifactDigest); err != nil || !receipt.Confirmed || receipt.ArtifactDigest != want.artifactDigest || !reflect.DeepEqual(receipt.Header, want.envelope.Header) {
		t.Fatal("exact candidate could not be confirmed", receipt, err)
	}
}

func checkpointCrashOrphans(t *testing.T, path string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	orphans := map[string]string{}
	for _, entry := range entries {
		if entry.Name() == filepath.Base(path) || entry.Name() == checkpointLockDirectory {
			continue
		}
		b, err := os.ReadFile(filepath.Join(filepath.Dir(path), entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		orphans[entry.Name()] = string(b)
	}
	return orphans
}

func TestCheckpointCrashCommitBoundaries(t *testing.T) {
	t.Parallel()
	for _, replacement := range []bool{false, true} {
		for _, phase := range []string{"create", "write", "file-sync", "file-close", "rename", "directory-sync", "partial-write", "receipt-loss"} {
			t.Run(fmt.Sprintf("replacement=%t/%s", replacement, phase), func(t *testing.T) {
				path := checkpointCrashPath(t)
				var old *checkpointCandidate
				if replacement {
					old = checkpointCrashSeed(t, path)
				}
				next := checkpointTestCandidate(t)
				if replacement {
					next = checkpointStoreNext(t, old)
				}
				checkpointCrashRun(t, path, "crash", phase)
				want := old
				if phase == "rename" || phase == "directory-sync" || phase == "receipt-loss" {
					want = next
					if len(checkpointCrashOrphans(t, path)) != 0 {
						t.Fatal("successful rename left an unpublished temporary")
					}
				} else {
					orphans := checkpointCrashOrphans(t, path)
					if len(orphans) != 1 {
						t.Fatal("crash did not leave one unpublished temporary", orphans)
					}
					b := next.bytes
					if phase == "create" {
						b = nil
					} else if phase == "partial-write" {
						b = b[:len(b)/2]
					}
					for _, actual := range orphans {
						if actual != string(b) {
							t.Fatal("crash stimulus did not produce the expected temporary bytes")
						}
					}
				}
				// A process crash releases writer exclusion. No graceful close
				// or temporary-file cleanup ran in the terminated process.
				s, _ := checkpointCrashOpen(t, path)
				checkpointCrashAssertVisible(t, s, want)
			})
		}
	}
}

func TestCheckpointCrashCrossProcessExclusion(t *testing.T) {
	t.Parallel()
	path := checkpointCrashPath(t)
	s, _ := checkpointCrashOpen(t, path)
	checkpointCrashRun(t, path, "probe-busy", "")
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	checkpointCrashRun(t, path, "probe-open", "")
	checkpointCrashRun(t, path, "crash", "write")
	checkpointCrashRun(t, path, "probe-open", "")
}

func TestCheckpointCrashCorruptionNeverFallsBackToTemporary(t *testing.T) {
	t.Parallel()
	for _, truncated := range []bool{false, true} {
		t.Run(fmt.Sprint(truncated), func(t *testing.T) {
			path := checkpointCrashPath(t)
			c := checkpointCrashSeed(t, path)
			// Leave a complete, newer unpublished temporary from a real crash.
			checkpointCrashRun(t, path, "crash", "file-close")
			corrupt := append([]byte(nil), c.bytes...)
			if truncated {
				corrupt = corrupt[:len(corrupt)/2]
			} else {
				corrupt[len(corrupt)/2] ^= 1
			}
			if err := os.WriteFile(path, corrupt, 0600); err != nil {
				t.Fatal(err)
			}
			before := checkpointCrashOrphans(t, path)
			if len(before) != 1 {
				t.Fatal("missing complete unpublished crash temporary")
			}
			files, err := openCheckpointFileOperations(path)
			if err != nil {
				t.Fatal(err)
			}
			s, err := newCheckpointStore(files, checkpointTestCodec(t, checkpointReadLimits{}), checkpointStoreLimits{})
			if s != nil {
				_ = s.close()
			}
			if s != nil || !errors.Is(err, errCheckpointCorrupt) {
				t.Fatal("corrupt visible candidate accepted or replaced with stale state", err)
			}
			if !reflect.DeepEqual(before, checkpointCrashOrphans(t, path)) {
				t.Fatal("failed reopen changed unowned crash temporary")
			}
			// Failed construction must release its writer exclusion.
			reopened, err := openCheckpointFileOperations(path)
			if err != nil {
				t.Fatal("failed constructor leaked ownership", err)
			}
			if err := reopened.close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCheckpointCrashCancellationAfterActualPublication(t *testing.T) {
	t.Parallel()
	path := checkpointCrashPath(t)
	old := checkpointCrashSeed(t, path)
	s, files := checkpointCrashOpen(t, path)
	ctx := context.Background()
	if _, err := s.confirm(ctx, old.artifactDigest); err != nil {
		t.Fatal(err)
	}
	opctx, cancel := context.WithCancel(ctx)
	defer cancel()
	files.after = func(phase string) {
		if phase == "rename" {
			cancel()
		}
	}
	next := checkpointStoreNext(t, old)
	receipt, err := s.commit(opctx, next)
	if !errors.Is(err, errCheckpointUnconfirmed) || receipt.Confirmed || receipt.ArtifactDigest != next.artifactDigest {
		t.Fatal("cancellation lost published candidate", receipt, err)
	}
	confirmed, pending, err := s.snapshot(ctx)
	if err != nil || confirmed == nil || pending == nil || confirmed.artifactDigest != old.artifactDigest || pending.artifactDigest != next.artifactDigest {
		t.Fatal("cancellation changed original or pending identity", err)
	}
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := checkpointCrashOpen(t, path)
	checkpointCrashAssertVisible(t, reopened, next)
}

func TestCheckpointCrashCloseRetainsPhysicalFilesystemOwner(t *testing.T) {
	t.Parallel()
	path := checkpointCrashPath(t)
	s, files := checkpointCrashOpen(t, path)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	files.after = func(phase string) {
		if phase == "write" {
			close(entered)
			<-release
		}
	}
	committed := make(chan struct{})
	var commitErr error
	candidate := checkpointTestCandidate(t)
	go func() {
		_, commitErr = s.commit(context.Background(), candidate)
		close(committed)
	}()
	t.Cleanup(func() {
		unblock()
		checkpointStoreWait(t, committed)
	})
	checkpointStoreWait(t, entered)
	snapshotted := make(chan struct{})
	var snapshotErr error
	go func() {
		_, _, snapshotErr = s.snapshot(context.Background())
		close(snapshotted)
	}()
	t.Cleanup(func() { unblock(); checkpointStoreWait(t, snapshotted) })
	checkpointStoreWait(t, snapshotted)
	if !errors.Is(snapshotErr, errCheckpointBusy) {
		t.Fatal("held filesystem owner admitted an unbounded waiter", snapshotErr)
	}
	closed := make(chan struct{})
	var closeErr error
	go func() { closeErr = s.close(); close(closed) }()
	t.Cleanup(func() { unblock(); checkpointStoreWait(t, closed) })
	checkpointStoreWait(t, s.closing)
	select {
	case <-closed:
		t.Fatal("close abandoned its physical filesystem owner")
	default:
	}
	checkpointCrashRun(t, path, "probe-busy", "")
	unblock()
	checkpointStoreWait(t, committed)
	checkpointStoreWait(t, closed)
	if !errors.Is(commitErr, errCheckpointClosed) || closeErr != nil {
		t.Fatal("physical owner did not settle on close", commitErr, closeErr)
	}
	checkpointCrashRun(t, path, "probe-open", "")
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 || entries[0].Name() != checkpointLockDirectory {
		t.Fatal("close left an owned temporary", entries, err)
	}
}
