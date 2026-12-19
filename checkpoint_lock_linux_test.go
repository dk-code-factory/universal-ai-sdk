//go:build linux

package agents

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func checkpointLockTestDirectory(t *testing.T) (*os.File, string) {
	t.Helper()
	path := t.TempDir()
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f, path
}
func checkpointLockTestOpen(t *testing.T, dir *os.File, name string) checkpointWriterLock {
	t.Helper()
	l, err := openCheckpointWriterLock(dir, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.close() })
	return l
}
func checkpointLockTestError(t *testing.T, dir *os.File, name string, kind error) {
	t.Helper()
	l, err := openCheckpointWriterLock(dir, name)
	if l != nil {
		l.close()
		t.Fatal("unexpected lock")
	}
	if !errors.Is(err, kind) {
		t.Fatalf("want %v, got %v", kind, err)
	}
	if strings.Contains(err.Error(), dir.Name()) || strings.Contains(err.Error(), name) && len(name) > 10 {
		t.Fatalf("path leaked: %v", err)
	}
}
func TestCheckpointLockLifetime(t *testing.T) {
	t.Parallel()
	dir, path := checkpointLockTestDirectory(t)
	first := checkpointLockTestOpen(t, dir, "state")
	if _, err := os.Lstat(filepath.Join(path, "state")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created data target: %v", err)
	}
	checkpointLockTestError(t, dir, "state", errCheckpointBusy)
	second := checkpointLockTestOpen(t, dir, "other")
	if err := second.check(); err != nil {
		t.Fatal(err)
	}
	// Publication replaces only data; lifetime exclusion remains on the same
	// persistent lock inode through publication, disappearance and reopen.
	if err := os.WriteFile(filepath.Join(path, "incoming"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(path, "incoming"), filepath.Join(path, "state")); err != nil {
		t.Fatal(err)
	}
	checkpointLockTestError(t, dir, "state", errCheckpointBusy)
	if err := os.Remove(filepath.Join(path, "state")); err != nil {
		t.Fatal(err)
	}
	checkpointLockTestError(t, dir, "state", errCheckpointBusy)
	if err := first.close(); err != nil {
		t.Fatal(err)
	}
	if err := first.close(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(first.check(), errCheckpointClosed) {
		t.Fatal("closed lock still usable")
	}
	reopened := checkpointLockTestOpen(t, dir, "state")
	if err := reopened.check(); err != nil {
		t.Fatal(err)
	}
	if _, err := dir.Stat(); err != nil {
		t.Fatalf("caller descriptor closed: %v", err)
	}
}
func TestCheckpointLockCloseReleasesSharedDescription(t *testing.T) {
	t.Parallel()

	dir, _ := checkpointLockTestDirectory(t)
	first := checkpointLockTestOpen(t, dir, "state").(*checkpointLinuxWriterLock)
	// Retain the same open-file description that fork inherits before exec.
	// Duplicate atomically with CLOEXEC so parallel subprocesses cannot leak it.
	fd, _, errno := syscall.Syscall(syscall.SYS_FCNTL, first.file.Fd(), syscall.F_DUPFD_CLOEXEC, 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	inherited := os.NewFile(fd, "inherited-lock")
	t.Cleanup(func() { inherited.Close() })
	checkpointLockTestError(t, dir, "state", errCheckpointBusy)
	if err := first.close(); err != nil {
		t.Fatal(err)
	}
	// Close ends SDK exclusion even while the shared description remains alive.
	reopened := checkpointLockTestOpen(t, dir, "state")
	if err := inherited.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.close(); err != nil {
		t.Fatal(err)
	}
	// Draining the old description or repeating Close cannot release its successor.
	checkpointLockTestError(t, dir, "state", errCheckpointBusy)
	if err := reopened.check(); err != nil {
		t.Fatal(err)
	}
	if err := reopened.close(); err != nil {
		t.Fatal(err)
	}
	_ = checkpointLockTestOpen(t, dir, "state")
}

func TestCheckpointLockEquivalentLookup(t *testing.T) {
	t.Parallel()
	for _, pair := range [][2]string{{"state", "STATE"}, {"é", "e\u0301"}, {"Straße", "STRASSE"}} {
		t.Run(pair[1], func(t *testing.T) {
			dir, path := checkpointLockTestDirectory(t)
			// A finite fake kernel lookup relation, not production normalization.
			// The same alias relation applies in parent and storage directories.
			lookup := func(d *os.File, n string, f int, m uint32) (*os.File, error) {
				if n == pair[1] {
					n = pair[0]
				}
				return checkpointLockOpen(d, n, f, m)
			}
			first, err := openCheckpointWriterLockLookup(dir, pair[0], lookup)
			if err != nil {
				t.Fatal(err)
			}
			defer first.close()
			other, err := openCheckpointWriterLockLookup(dir, pair[1], lookup)
			if other != nil {
				other.close()
				t.Fatal("alias admitted")
			}
			if !errors.Is(err, errCheckpointBusy) {
				t.Fatal(err)
			}
			if _, err = os.Stat(filepath.Join(path, pair[0])); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("data target created")
			}
			if err = first.close(); err != nil {
				t.Fatal(err)
			}
			other, err = openCheckpointWriterLockLookup(dir, pair[1], lookup)
			if err != nil {
				t.Fatal(err)
			}
			if err = other.close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestCheckpointLockConcurrentConstructors(t *testing.T) {
	t.Parallel()
	for _, same := range []bool{true, false} {
		t.Run(fmt.Sprint(same), func(t *testing.T) {
			dir, _ := checkpointLockTestDirectory(t)
			const n = 16
			start, cancel := make(chan struct{}), make(chan struct{})
			defer close(cancel)
			type result struct {
				lock checkpointWriterLock
				err  error
			}
			results := make(chan result)
			for i := 0; i < n; i++ {
				go func(i int) {
					<-start
					name := "state"
					if !same {
						name = fmt.Sprint(i)
					}
					l, e := openCheckpointWriterLock(dir, name)
					select {
					case results <- result{l, e}:
					case <-cancel:
						if l != nil {
							l.close()
						}
					}
				}(i)
			}
			close(start)
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			winners := 0
			for i := 0; i < n; i++ {
				select {
				case r := <-results:
					if r.lock != nil {
						defer func(l checkpointWriterLock) {
							if e := l.close(); e != nil {
								t.Error(e)
							}
						}(r.lock)
					}
					if r.err == nil {
						winners++
					} else if !same || !errors.Is(r.err, errCheckpointBusy) {
						t.Errorf("constructor: %v", r.err)
					}
				case <-deadline.C:
					t.Fatal("concurrent constructors exceeded local deadline")
				}
			}
			want := n
			if same {
				want = 1
			}
			if winners != want {
				t.Errorf("winners %d, want %d", winners, want)
			}
		})
	}
}
func TestCheckpointLockRejectsUnsafeEntries(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"target_symlink", "target_fifo", "target_permissions", "namespace_symlink", "namespace_permissions", "lock_symlink", "lock_fifo", "lock_hardlink", "lock_permissions", "lock_caller_data", "lock_directory"} {
		t.Run(kind, func(t *testing.T) {
			dir, path := checkpointLockTestDirectory(t)
			outside := filepath.Join(path, "caller")
			if err := os.WriteFile(outside, []byte("preserve me"), 0600); err != nil {
				t.Fatal(err)
			}
			ns := filepath.Join(path, checkpointLockDirectory)
			if strings.HasPrefix(kind, "lock_") {
				if err := os.Mkdir(ns, 0700); err != nil {
					t.Fatal(err)
				}
			}
			entry := filepath.Join(path, "state")
			if strings.HasPrefix(kind, "namespace_") {
				entry = ns
			}
			if strings.HasPrefix(kind, "lock_") {
				entry = filepath.Join(ns, "state")
			}
			var err error
			switch {
			case strings.HasSuffix(kind, "symlink"):
				err = os.Symlink(outside, entry)
			case strings.HasSuffix(kind, "fifo"):
				err = syscall.Mkfifo(entry, 0600)
			case kind == "lock_hardlink":
				err = os.Link(outside, entry)
			case kind == "namespace_permissions":
				err = os.Mkdir(entry, 0755)
			case kind == "lock_directory":
				err = os.Mkdir(entry, 0700)
			default:
				mode := os.FileMode(0600)
				if strings.HasSuffix(kind, "permissions") {
					mode = 0644
				}
				err = os.WriteFile(entry, []byte("caller data"), mode)
			}
			if err != nil {
				t.Fatal(err)
			}
			checkpointLockTestError(t, dir, "state", errCheckpointConflict)
			b, err := os.ReadFile(outside)
			if err != nil || string(b) != "preserve me" {
				t.Fatalf("caller file changed: %q %v", b, err)
			}
			if kind == "lock_caller_data" {
				b, err = os.ReadFile(entry)
				if err != nil || string(b) != "caller data" {
					t.Fatalf("collision changed: %q %v", b, err)
				}
			}
		})
	}
}
func TestCheckpointLockFreshNamespaceCannotBeData(t *testing.T) {
	t.Parallel()
	for _, name := range []string{checkpointLockDirectory, ".UNIVERSAL-CHECKPOINT-LOCKS"} {
		t.Run(name, func(t *testing.T) {
			dir, path := checkpointLockTestDirectory(t)
			lookup := func(d *os.File, n string, f int, m uint32) (*os.File, error) {
				if n == name {
					n = checkpointLockDirectory
				}
				return checkpointLockOpen(d, n, f, m)
			}
			l, err := openCheckpointWriterLockLookup(dir, name, lookup)
			if l != nil {
				l.close()
				t.Fatal("fresh namespace admitted as data")
			}
			if !errors.Is(err, errCheckpointConflict) {
				t.Fatal(err)
			}
			entries, err := os.ReadDir(filepath.Join(path, checkpointLockDirectory))
			if err != nil || len(entries) != 0 {
				t.Fatalf("namespace received a data lock: %v %v", entries, err)
			}
			ordinary := checkpointLockTestOpen(t, dir, "state")
			if err = ordinary.check(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestCheckpointLockNamespaceCannotBeData(t *testing.T) {
	t.Parallel()
	dir, path := checkpointLockTestDirectory(t)
	l := checkpointLockTestOpen(t, dir, "state")
	checkpointLockTestError(t, dir, checkpointLockDirectory, errCheckpointConflict)
	ns, err := os.Open(filepath.Join(path, checkpointLockDirectory))
	if err != nil {
		t.Fatal(err)
	}
	defer ns.Close()
	checkpointLockTestError(t, ns, "state", errCheckpointInvalid)
	// A case/Unicode alias of the namespace is still excluded by identity.
	alias := ".UNIVERSAL-CHECKPOINT-LOCKS"
	lookup := func(d *os.File, n string, f int, m uint32) (*os.File, error) {
		if n == alias {
			n = checkpointLockDirectory
		}
		return checkpointLockOpen(d, n, f, m)
	}
	bad, err := openCheckpointWriterLockLookup(dir, alias, lookup)
	if bad != nil {
		bad.close()
		t.Fatal("namespace alias admitted")
	}
	if !errors.Is(err, errCheckpointConflict) {
		t.Fatal(err)
	}
	if err = l.check(); err != nil {
		t.Fatal(err)
	}
}
func TestCheckpointLockReplacementAndPermissions(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"file", "namespace", "file_permissions", "namespace_permissions", "parent_permissions", "header"} {
		t.Run(kind, func(t *testing.T) {
			dir, path := checkpointLockTestDirectory(t)
			l := checkpointLockTestOpen(t, dir, "state")
			ns := filepath.Join(path, checkpointLockDirectory)
			file := filepath.Join(ns, "state")
			var err error
			switch kind {
			case "file":
				err = os.Rename(file, file+".old")
				if err == nil {
					err = os.WriteFile(file, []byte("replacement"), 0600)
				}
			case "namespace":
				err = os.Rename(ns, ns+".old")
				if err == nil {
					err = os.Mkdir(ns, 0700)
				}
			case "file_permissions":
				err = os.Chmod(file, 0644)
			case "namespace_permissions":
				err = os.Chmod(ns, 0755)
			case "parent_permissions":
				err = os.Chmod(path, 0777)
			case "header":
				err = os.WriteFile(file, []byte("replacement"), 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			if !errors.Is(l.check(), errCheckpointConflict) {
				t.Fatal("changed identity accepted")
			}
			if !errors.Is(l.close(), errCheckpointConflict) {
				t.Fatal("close hid changed identity")
			}
			if kind == "file" {
				b, e := os.ReadFile(file)
				if e != nil || string(b) != "replacement" {
					t.Fatalf("replacement removed: %q %v", b, e)
				}
			}
		})
	}
}
func TestCheckpointLockLookupPolicy(t *testing.T) {
	t.Parallel()
	dir, _ := checkpointLockTestDirectory(t)
	other, err := os.Open(dir.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for _, bits := range []uint32{0, checkpointLockCasefold} {
		flags := func(*os.File) (uint32, error) { return bits, nil }
		if err = checkpointLockPolicy(dir, other, flags); err != nil {
			t.Fatal(err)
		}
	}
	mismatch := func(f *os.File) (uint32, error) {
		if f == dir {
			return checkpointLockCasefold, nil
		}
		return 0, nil
	}
	if !errors.Is(checkpointLockPolicy(dir, other, mismatch), errCheckpointConflict) {
		t.Fatal("lookup mismatch accepted")
	}
	unsupported := func(*os.File) (uint32, error) { return 0, checkpointFailure(errCheckpointUnsupported, "test", nil) }
	if !errors.Is(checkpointLockPolicy(dir, other, unsupported), errCheckpointUnsupported) {
		t.Fatal("unknown lookup policy accepted")
	}
}
func TestCheckpointLockRealCasefold(t *testing.T) {
	t.Parallel()
	dir, path := checkpointLockTestDirectory(t)
	// Only this empty disposable directory is changed. No mount, loop device,
	// privileges or host filesystem settings are required or modified.
	output, err := exec.Command("chattr", "+F", path).CombinedOutput()
	if err != nil {
		t.Skipf("casefold unavailable on temporary filesystem: %v: %s", err, output)
	}
	flags, err := checkpointLockFlags(dir)
	if err != nil || flags&checkpointLockCasefold == 0 {
		t.Fatalf("casefold flag: %x %v", flags, err)
	}
	for _, pair := range [][2]string{{"state", "STATE"}, {"é", "e\u0301"}, {"Straße", "STRASSE"}} {
		l := checkpointLockTestOpen(t, dir, pair[0])
		checkpointLockTestError(t, dir, pair[1], errCheckpointBusy)
		if err = l.close(); err != nil {
			t.Fatal(err)
		}
	}
}
func TestCheckpointLockInvalidAndCallerDescriptor(t *testing.T) {
	t.Parallel()
	dir, _ := checkpointLockTestDirectory(t)
	for _, name := range []string{"", ".", "..", "a/b", "a\x00b", strings.Repeat("a", 256)} {
		checkpointLockTestError(t, dir, name, errCheckpointInvalid)
	}
	l := checkpointLockTestOpen(t, dir, strings.Repeat("a", 255))
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	if err := l.check(); err != nil {
		t.Fatal(err)
	}
	if err := l.close(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckpointLockConstructorIdentityAndCleanup(t *testing.T) {
	t.Parallel()
	for _, namespace := range []bool{true, false} {
		t.Run(fmt.Sprint(namespace), func(t *testing.T) {
			dir, path := checkpointLockTestDirectory(t)
			original := checkpointLockTestOpen(t, dir, "state")
			if err := original.close(); err != nil {
				t.Fatal(err)
			}
			ns := filepath.Join(path, checkpointLockDirectory)
			leaf := ns
			if !namespace {
				leaf = filepath.Join(ns, "state")
			}
			var opened []*os.File
			replaced := false
			lookup := func(d *os.File, n string, f int, m uint32) (*os.File, error) {
				trigger := namespace && n == checkpointLockDirectory && f&syscall.O_DIRECTORY != 0 || !namespace && n == "state" && f == syscall.O_RDWR
				if trigger && !replaced {
					replaced = true
					if err := os.Rename(leaf, leaf+".old"); err != nil {
						t.Fatal(err)
					}
					var err error
					if namespace {
						err = os.Mkdir(leaf, 0700)
					} else {
						err = os.WriteFile(leaf, []byte("caller replacement"), 0600)
					}
					if err != nil {
						t.Fatal(err)
					}
				}
				file, err := checkpointLockOpen(d, n, f, m)
				if file != nil {
					opened = append(opened, file)
				}
				return file, err
			}
			l, err := openCheckpointWriterLockLookup(dir, "state", lookup)
			if l != nil {
				l.close()
				t.Fatal("replacement accepted")
			}
			if !errors.Is(err, errCheckpointConflict) || !replaced {
				t.Fatalf("replacement=%v err=%v", replaced, err)
			}
			for _, f := range opened {
				if f.Fd() != ^uintptr(0) {
					t.Fatal("constructor leaked descriptor")
				}
			}
			if namespace {
				entries, e := os.ReadDir(leaf)
				if e != nil || len(entries) != 0 {
					t.Fatalf("replacement directory changed: %v %v", entries, e)
				}
			} else {
				b, e := os.ReadFile(leaf)
				if e != nil || string(b) != "caller replacement" {
					t.Fatalf("replacement changed: %q %v", b, e)
				}
			}
		})
	}
}
func TestCheckpointLockRejectsUnownedParent(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("unowned root fixture requires non-root user")
	}
	root, err := os.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	checkpointLockTestError(t, root, "state", errCheckpointConflict)
}
func TestCheckpointLockRejectsUnsupportedFilesystem(t *testing.T) {
	t.Parallel()
	path, err := os.MkdirTemp("/dev/shm", "checkpoint-lock-")
	if err != nil {
		t.Skip(err)
	}
	defer os.RemoveAll(path)
	dir, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	var fs syscall.Statfs_t
	if err = syscall.Fstatfs(int(dir.Fd()), &fs); err != nil {
		t.Fatal(err)
	}
	if uint32(fs.Type) != 0x01021994 {
		t.Skip("fixture is not tmpfs")
	}
	checkpointLockTestError(t, dir, "state", errCheckpointUnsupported)
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != 0 {
		t.Fatalf("unsupported constructor changed directory: %v %v", entries, err)
	}
}
