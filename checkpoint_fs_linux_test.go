//go:build linux

package agents

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func checkpointFSForTest(t *testing.T) (*checkpointLinuxFiles, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "state")
	fs, err := openCheckpointFileOperations(path)
	if err != nil {
		t.Fatal(err)
	}
	f := fs.(*checkpointLinuxFiles)
	t.Cleanup(func() { _ = f.close() })
	return f, path
}
func checkpointFSWrite(t *testing.T, path, value string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(value), 0600); err != nil {
		t.Fatal(err)
	}
}
func checkpointFSBytes(t *testing.T, path, value string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil || string(b) != value {
		t.Fatal("caller file changed", err, string(b))
	}
}
func TestCheckpointFSLocksAndIndependentTargets(t *testing.T) {
	f, path := checkpointFSForTest(t)
	if other, err := openCheckpointFileOperations(path); !errors.Is(err, errCheckpointBusy) || other != nil {
		if other != nil {
			_ = other.close()
		}
		t.Fatal("lifetime lock not exclusive", err)
	}
	other, err := openCheckpointFileOperations(path + "-é")
	if err != nil {
		t.Fatal("independent target blocked", err)
	}
	if err = other.close(); err != nil {
		t.Fatal(err)
	}
	if err = f.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openCheckpointFileOperations(path)
	if err != nil {
		t.Fatal("close did not release lock", err)
	}
	if err = reopened.close(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(filepath.Dir(path), checkpointLockDirectory, f.target)); err != nil {
		t.Fatal("persistent lock sidecar removed", err)
	}
}
func TestCheckpointFSReservedTargetsPreserveLifetimeLock(t *testing.T) {
	f, path := checkpointFSForTest(t)
	temp, err := f.createTemp()
	if err != nil {
		t.Fatal(err)
	}
	defer temp.Close()
	dir := filepath.Dir(path)
	caller := filepath.Join(dir, ".universal-checkpoint-caller")
	checkpointFSWrite(t, caller, "caller-secret")
	before, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, leaf := range []string{checkpointLockDirectory, temp.name(), filepath.Base(caller), ".universal-checkpoint-unused", strings.ToUpper(checkpointLockDirectory), ".univerſal-checkpoint-unused", ".universal-checKpoint-unused", ".univer\u200dsal-checkpoint-unused"} {
		other, err := openCheckpointFileOperations(filepath.Join(dir, leaf))
		if other != nil {
			_ = other.close()
		}
		if !errors.Is(err, errCheckpointInvalid) {
			t.Fatal("reserved target accepted", leaf, err)
		}
	}
	after, err := os.ReadDir(dir)
	if err != nil || len(after) != len(before) || f.checkIdentity() != nil {
		t.Fatal("reserved target touched owner files", err)
	}
	checkpointFSBytes(t, caller, "caller-secret")
	if other, err := openCheckpointFileOperations(path); other != nil || !errors.Is(err, errCheckpointBusy) {
		if other != nil {
			_ = other.close()
		}
		t.Fatal("original lifetime lock lost", err)
	}
}
func TestCheckpointFSUnsafePathsPreserveCallerFiles(t *testing.T) {
	for _, kind := range []string{"symlink", "hardlink", "permissions", "directory", "fifo", "ancestor", "lock", "lock_fifo", "writable_directory"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			path, sentinel := filepath.Join(dir, "state"), filepath.Join(dir, "caller")
			checkpointFSWrite(t, sentinel, "caller-secret")
			var err error
			lockDir := filepath.Join(dir, checkpointLockDirectory)
			lock := filepath.Join(lockDir, "state")
			if kind == "lock" || kind == "lock_fifo" {
				if err = os.Mkdir(lockDir, 0700); err != nil {
					t.Fatal(err)
				}
			}
			switch kind {
			case "symlink":
				err = os.Symlink(sentinel, path)
			case "hardlink":
				err = os.Link(sentinel, path)
			case "permissions":
				checkpointFSWrite(t, path, "public")
				err = os.Chmod(path, 0644)
			case "directory":
				err = os.Mkdir(path, 0700)
			case "fifo":
				err = syscall.Mkfifo(path, 0600)
			case "ancestor":
				err = os.Symlink(dir, filepath.Join(dir, "link"))
				path = filepath.Join(dir, "link", "state")
			case "lock":
				err = os.Symlink(sentinel, lock)
			case "lock_fifo":
				err = syscall.Mkfifo(lock, 0600)
			case "writable_directory":
				err = os.Chmod(dir, 0777)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, _ := os.ReadDir(dir)
			fs, err := openCheckpointFileOperations(path)
			if fs != nil {
				_ = fs.close()
			}
			if !errors.Is(err, errCheckpointConflict) || strings.Contains(err.Error(), dir) {
				t.Fatal("unsafe path accepted or error exposed path", err)
			}
			after, _ := os.ReadDir(dir)
			if len(before) != len(after) {
				t.Fatal("unsafe rejection created sidecar")
			}
			checkpointFSBytes(t, sentinel, "caller-secret")
		})
	}
	for _, path := range []string{"", ".", "/", "../state", "a/../state", "a//state", "bad\x00name", strings.Repeat("x", 256)} {
		fs, err := openCheckpointFileOperations(path)
		if fs != nil || !errors.Is(err, errCheckpointInvalid) {
			t.Fatal("unsafe spelling accepted", path, err)
		}
	}
}
func TestCheckpointFSOwnedTemporaryLifecycle(t *testing.T) {
	f, path := checkpointFSForTest(t)
	temp, err := f.createTemp()
	if err != nil {
		t.Fatal(err)
	}
	info, err := temp.(*checkpointLinuxTemp).Stat()
	if err != nil || info.Mode().Perm() != 0600 || !info.Mode().IsRegular() {
		t.Fatal("unsafe temporary mode", err)
	}
	if _, err = f.createTemp(); !errors.Is(err, errCheckpointBusy) {
		t.Fatal("unbounded outstanding temporaries", err)
	}
	data := bytes.Repeat([]byte("checkpoint"), 1024)
	if err = checkpointWriteAll(temp, data); err != nil {
		t.Fatal(err)
	}
	if err = temp.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, exists, _, err := f.readTarget(1 << 20); err != nil || exists {
		t.Fatal("unpublished temporary appeared as target", err)
	}
	if err = temp.Close(); err != nil {
		t.Fatal(err)
	}
	if err = temp.Sync(); err == nil {
		t.Fatal("closed temporary sync succeeded")
	}
	if err = f.rename(temp.name()); err != nil {
		t.Fatal(err)
	}
	b, exists, id, err := f.readTarget(int64(len(data)))
	if err != nil || !exists || !bytes.Equal(b, data) {
		t.Fatal("published file lost bytes", err)
	}
	if err = f.verifyTarget(true, id); err != nil {
		t.Fatal(err)
	}
	if err = f.syncTarget(id); err != nil {
		t.Fatal(err)
	}
	if err = f.syncDirectory(); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = f.readTarget(int64(len(data) - 1)); !errors.Is(err, errCheckpointLimit) {
		t.Fatal("overbound target read", err)
	}
	for _, max := range []int64{-1, 0, 1<<30 + 1, math.MaxInt64} {
		if _, _, _, err = f.readTarget(max); !errors.Is(err, errCheckpointInvalid) {
			t.Fatal("invalid read bound accepted", max, err)
		}
	}
	for _, method := range []func(string) error{f.removeTemp, f.rename} {
		if err = method(filepath.Base(path)); !errors.Is(err, errCheckpointInvalid) {
			t.Fatal("target accepted as owned temporary", err)
		}
	}
	second, err := f.createTemp()
	if err != nil {
		t.Fatal(err)
	}
	_ = second.Close()
	if err = f.removeTemp(second.name()); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Lstat(filepath.Join(filepath.Dir(path), second.name())); !os.IsNotExist(err) {
		t.Fatal("owned cleanup failed", err)
	}
	replacement, err := f.createTemp()
	if err != nil {
		t.Fatal(err)
	}
	if err = checkpointWriteAll(replacement, []byte("replacement")); err != nil {
		t.Fatal(err)
	}
	if err = replacement.Sync(); err != nil {
		t.Fatal(err)
	}
	if err = replacement.Close(); err != nil {
		t.Fatal(err)
	}
	if err = f.rename(replacement.name()); err != nil {
		t.Fatal("regular target replacement failed", err)
	}
	checkpointFSBytes(t, path, "replacement")
	if !errors.Is(f.verifyTarget(true, id), errCheckpointConflict) {
		t.Fatal("published replacement retained old identity")
	}
}
func TestCheckpointFSForeignTemporaryAndUnsafePublication(t *testing.T) {
	f, path := checkpointFSForTest(t)
	other, err := openCheckpointFileOperations(path + "-other")
	if err != nil {
		t.Fatal(err)
	}
	defer other.close()
	foreign, err := other.createTemp()
	if err != nil {
		t.Fatal(err)
	}
	defer foreign.Close()
	if !errors.Is(f.removeTemp(foreign.name()), errCheckpointInvalid) || !errors.Is(f.rename(foreign.name()), errCheckpointInvalid) {
		t.Fatal("another owner temporary accepted")
	}
	if err = other.removeTemp(foreign.name()); err != nil {
		t.Fatal("original owner lost cleanup authority", err)
	}
	temp, err := f.createTemp()
	if err != nil {
		t.Fatal(err)
	}
	defer temp.Close()
	checkpointFSWrite(t, path+"-caller", "caller-secret")
	if err = os.Symlink(path+"-caller", path); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(f.rename(temp.name()), errCheckpointConflict) {
		t.Fatal("publication replaced an unsafe target")
	}
	checkpointFSBytes(t, path+"-caller", "caller-secret")
	if err = os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err = os.Chmod(filepath.Join(filepath.Dir(path), temp.name()), 0644); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(f.rename(temp.name()), errCheckpointConflict) {
		t.Fatal("public temporary published")
	}
	if err = f.removeTemp(temp.name()); err != nil {
		t.Fatal("owned cleanup requires private permissions", err)
	}
}
func TestCheckpointFSTemporaryProvenance(t *testing.T) {
	for _, replacement := range []string{"regular", "symlink", "missing"} {
		t.Run(replacement, func(t *testing.T) {
			f, path := checkpointFSForTest(t)
			caller := filepath.Join(filepath.Dir(path), ".universal-checkpoint-tmp-"+strings.Repeat("0", 32))
			checkpointFSWrite(t, caller, "caller-temp")
			temp, err := f.createTemp()
			if err != nil {
				t.Fatal(err)
			}
			if err = temp.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = f.temporary.anchor.Stat(); err != nil {
				t.Fatal("temporary identity not retained after writer close", err)
			}
			for _, name := range []string{filepath.Base(caller), "../" + temp.name()} {
				if !errors.Is(f.removeTemp(name), errCheckpointInvalid) || !errors.Is(f.rename(name), errCheckpointInvalid) {
					t.Fatal("foreign name accepted")
				}
			}
			owned := filepath.Join(filepath.Dir(path), temp.name())
			if err = os.Remove(owned); err != nil {
				t.Fatal(err)
			}
			switch replacement {
			case "regular":
				checkpointFSWrite(t, owned, "replacement")
			case "symlink":
				if err = os.Symlink(caller, owned); err != nil {
					t.Fatal(err)
				}
			}
			if !errors.Is(f.rename(temp.name()), errCheckpointConflict) {
				t.Fatal("changed temporary published")
			}
			err = f.removeTemp(temp.name())
			if replacement == "missing" {
				if err != nil || f.temporary != nil {
					t.Fatal("missing owned file retained capacity", err)
				}
			} else if !errors.Is(err, errCheckpointConflict) {
				t.Fatal("changed temporary removed", err)
			}
			if replacement == "regular" {
				checkpointFSBytes(t, owned, "replacement")
			}
			checkpointFSBytes(t, caller, "caller-temp")
		})
	}
}
func TestCheckpointFSIdentityChanges(t *testing.T) {
	for _, kind := range []string{"directory", "directory_permissions", "lock", "target"} {
		t.Run(kind, func(t *testing.T) {
			f, path := checkpointFSForTest(t)
			checkpointFSWrite(t, path, "original")
			_, _, id, err := f.readTarget(64)
			if err != nil {
				t.Fatal(err)
			}
			dir := filepath.Dir(path)
			switch kind {
			case "directory":
				if err = os.Rename(dir, dir+"-retired"); err == nil {
					err = os.Mkdir(dir, 0700)
				}
				t.Cleanup(func() { _ = f.close(); _ = os.Remove(dir); _ = os.Rename(dir+"-retired", dir) })
			case "directory_permissions":
				err = os.Chmod(dir, 0777)
			case "lock", "target":
				changed := path
				if kind == "lock" {
					changed = filepath.Join(dir, checkpointLockDirectory, f.target)
				}
				if err = os.Rename(changed, changed+"-retired"); err == nil {
					checkpointFSWrite(t, changed, "replacement")
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if !errors.Is(f.verifyTarget(true, id), errCheckpointConflict) || !errors.Is(f.syncTarget(id), errCheckpointConflict) {
				t.Fatal("changed identity accepted")
			}
			if kind != "target" {
				if _, err = f.createTemp(); !errors.Is(err, errCheckpointConflict) {
					t.Fatal("create followed replaced directory/lock", err)
				}
			}
		})
	}
}
func TestCheckpointFSUnsupportedFilesystem(t *testing.T) {
	for _, kind := range []uint64{0, 0x6969, 0x01021994, 0x65735546} {
		if checkpointLocalFilesystem(kind) {
			t.Fatal("unreviewed filesystem accepted", kind)
		}
	}
	dir, err := os.MkdirTemp("/dev/shm", "checkpoint-unsupported-")
	if err != nil {
		t.Skip("optional unsupported filesystem unavailable")
	}
	defer os.RemoveAll(dir)
	var stat syscall.Statfs_t
	if syscall.Statfs(dir, &stat) != nil || checkpointLocalFilesystem(uint64(stat.Type)) {
		t.Skip("optional directory has a supported filesystem")
	}
	fs, err := openCheckpointFileOperations(filepath.Join(dir, "state"))
	if fs != nil || !errors.Is(err, errCheckpointUnsupported) {
		t.Fatal("unsupported filesystem opened", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatal("unsupported open touched caller paths", err)
	}
}
func TestCheckpointFSFilesystemMagicWidth(t *testing.T) {
	var signed syscall.Statfs_t
	signed.Type = -1859950530 // Btrfs 0x9123683e represented as signed int32
	if !checkpointLocalFilesystem(uint64(signed.Type)) || !checkpointLocalFilesystem(0x9123683e) {
		t.Fatal("reviewed Btrfs rejected after statfs width conversion")
	}
}

func TestCheckpointFSConsumesWriterLockAndClosesDescriptors(t *testing.T) {
	for _, action := range []string{"retained", "published", "removed"} {
		t.Run(action, func(t *testing.T) {
			f, _ := checkpointFSForTest(t)
			other, err := openCheckpointWriterLock(f.directory, f.target)
			if other != nil {
				_ = other.close()
			}
			if !errors.Is(err, errCheckpointBusy) {
				t.Fatal("filesystem bypassed shared writer lock", err)
			}
			temp, err := f.createTemp()
			if err != nil {
				t.Fatal(err)
			}
			anchor := f.temporary.anchor
			if action == "published" {
				err = f.rename(temp.name())
			} else if action == "removed" {
				err = f.removeTemp(temp.name())
			}
			if err != nil || f.close() != nil || f.close() != nil {
				t.Fatal("release or repeated close failed", err)
			}
			if temp.(*checkpointLinuxTemp).Fd() != ^uintptr(0) || anchor.Fd() != ^uintptr(0) {
				t.Fatal("release retained temporary descriptors")
			}
		})
	}
}
