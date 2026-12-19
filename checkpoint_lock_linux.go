//go:build linux

package agents

import (
	"errors"
	"io"
	"os"
	"runtime"
	"strings"
	"syscall"
	"unsafe"
)

const checkpointLockHeader = "universal-ai-sdk checkpoint writer lock v1\n"
const checkpointLockCasefold = 0x40000000 // Linux FS_CASEFOLD_FL

type checkpointLockID struct{ device, inode uint64 }
type checkpointLockLookup func(*os.File, string, int, uint32) (*os.File, error)
type checkpointLinuxWriterLock struct {
	parent, directory, file       *os.File
	parentID, directoryID, fileID checkpointLockID
	name                          string
	lookup                        checkpointLockLookup
	closed, locked                bool
	closeErr                      error
}

func checkpointLockOpen(dir *os.File, name string, flags int, mode uint32) (*os.File, error) {
	fd, err := syscall.Openat(int(dir.Fd()), name, flags|syscall.O_NOFOLLOW|syscall.O_CLOEXEC|syscall.O_NONBLOCK, mode)
	runtime.KeepAlive(dir)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "checkpoint-lock"), nil
}
func checkpointLockStat(f *os.File, directory, private bool) (checkpointLockID, error) {
	info, err := f.Stat()
	if err != nil {
		return checkpointLockID{}, checkpointFailure(errCheckpointIO, "writer_lock_stat", nil)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) || info.Mode()&os.ModeSymlink != 0 || info.IsDir() != directory ||
		!directory && (!info.Mode().IsRegular() || st.Nlink != 1) ||
		directory && info.Mode().Perm()&0022 != 0 ||
		private && (directory && info.Mode().Perm() != 0700 || !directory && info.Mode().Perm() != 0600) {
		return checkpointLockID{}, checkpointFailure(errCheckpointConflict, "writer_lock_ownership", nil)
	}
	var fs syscall.Statfs_t
	fsErr := syscall.Fstatfs(int(f.Fd()), &fs)
	runtime.KeepAlive(f)
	if fsErr != nil || !checkpointLocalFilesystem(uint64(fs.Type)) {
		return checkpointLockID{}, checkpointFailure(errCheckpointUnsupported, "file_filesystem", nil)
	}
	return checkpointLockID{uint64(st.Dev), st.Ino}, nil
}
func checkpointLockFlags(f *os.File) (uint32, error) {
	// FS_IOC_GETFLAGS encodes sizeof(long), but returns an int. MIPS and
	// PowerPC use a 3-bit direction field instead of the generic 2-bit field.
	request := uintptr(2<<30) | unsafe.Sizeof(uintptr(0))<<16 | 'f'<<8 | 1
	switch runtime.GOARCH {
	case "mips", "mipsle", "mips64", "mips64le", "ppc64", "ppc64le":
		request = uintptr(2<<29) | unsafe.Sizeof(uintptr(0))<<16 | 'f'<<8 | 1
	}
	var flags uint32
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), request, uintptr(unsafe.Pointer(&flags)))
	runtime.KeepAlive(f)
	if errno != 0 {
		return 0, checkpointFailure(errCheckpointUnsupported, "writer_lock_lookup_flags", nil)
	}
	return flags, nil
}
func checkpointLocalFilesystem(kind uint64) bool {
	// Linux filesystem magic values are 32 bits, even when signed long is wider.
	switch uint32(kind) {
	case 0xef53, 0x58465342, 0x9123683e, 0x794c7630: // ext, XFS, Btrfs, overlay
		return true
	}
	return false
}
func checkpointLockPolicy(parent, directory *os.File, flags func(*os.File) (uint32, error)) error {
	var a, b syscall.Statfs_t
	if syscall.Fstatfs(int(parent.Fd()), &a) != nil || syscall.Fstatfs(int(directory.Fd()), &b) != nil {
		return checkpointFailure(errCheckpointUnsupported, "writer_lock_filesystem", nil)
	}
	if !checkpointLocalFilesystem(uint64(a.Type)) {
		return checkpointFailure(errCheckpointUnsupported, "writer_lock_filesystem", nil)
	}
	p, e := flags(parent)
	q, f := flags(directory)
	if e != nil {
		return e
	}
	if f != nil {
		return f
	}
	// ext4 inherits casefold on mkdir and shares encoding/strict mode across
	// its superblock. XFS ASCII-ci is filesystem-wide; Btrfs is bytewise.
	// Overlay enforces consistent casefold layers and forwards file flags.
	// Check existing directories too; never silently repair lookup policy.
	if a.Type != b.Type || a.Fsid != b.Fsid || p&checkpointLockCasefold != q&checkpointLockCasefold {
		return checkpointFailure(errCheckpointConflict, "writer_lock_lookup_policy", nil)
	}
	return nil
}
func (l *checkpointLinuxWriterLock) metadata(dir *os.File, name string, directory, private bool) (*os.File, checkpointLockID, error) {
	const pathOnly = 010000000 // O_PATH: inspect without opening FIFOs/devices
	f, err := l.lookup(dir, name, pathOnly, 0)
	if err != nil {
		return nil, checkpointLockID{}, err
	}
	id, err := checkpointLockStat(f, directory, private)
	if err != nil {
		_ = f.Close()
		return nil, id, err
	}
	return f, id, nil
}
func (l *checkpointLinuxWriterLock) sameEntry(dir *os.File, name string, expected checkpointLockID, directory, private bool) error {
	f, id, err := l.metadata(dir, name, directory, private)
	if f != nil {
		_ = f.Close()
	}
	if err != nil || id != expected {
		return checkpointFailure(errCheckpointConflict, "writer_lock_identity", nil)
	}
	return nil
}
func (l *checkpointLinuxWriterLock) targetSafe() error {
	f, _, err := l.metadata(l.parent, l.name, false, true)
	if f != nil {
		_ = f.Close()
	}
	if errors.Is(err, syscall.ENOENT) {
		return nil
	}
	if err == nil {
		return nil
	}
	return checkpointBoundaryFailure(err, errCheckpointConflict, "writer_lock_target")
}

// Original target leaves enter the sibling directory unchanged. Its verified
// lookup policy supplies alias equivalence even while the data target is absent.
func openCheckpointWriterLock(directory *os.File, target string) (checkpointWriterLock, error) {
	return openCheckpointWriterLockLookup(directory, target, checkpointLockOpen)
}
func openCheckpointWriterLockLookup(directory *os.File, target string, lookup checkpointLockLookup) (checkpointWriterLock, error) {
	if directory == nil || target == "" || target == "." || target == ".." || len(target) > 255 || strings.ContainsAny(target, "/\x00") {
		return nil, checkpointFailure(errCheckpointInvalid, "writer_lock_target", nil)
	}
	l := &checkpointLinuxWriterLock{name: target, lookup: lookup}
	success := false
	defer func() {
		if !success {
			l.release()
		}
	}()
	var err error
	// A new open description is essential: dup would share directory flock
	// state with the caller or another constructor.
	l.parent, err = lookup(directory, ".", syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, checkpointFailure(errCheckpointConflict, "writer_lock_parent", nil)
	}
	l.parentID, err = checkpointLockStat(l.parent, true, false)
	if err != nil {
		return nil, err
	}
	// The internal directory cannot itself be a data parent, even when the
	// caller reaches it through a case/Unicode alias or a renamed ancestor.
	up, err := lookup(l.parent, "..", syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, checkpointFailure(errCheckpointConflict, "writer_lock_parent", nil)
	}
	reserved, id, probeErr := l.metadata(up, checkpointLockDirectory, true, false)
	if reserved != nil {
		_ = reserved.Close()
	}
	_ = up.Close()
	if probeErr == nil && id == l.parentID {
		return nil, checkpointFailure(errCheckpointInvalid, "writer_lock_namespace", nil)
	}
	if err = checkpointLockPolicy(l.parent, l.parent, checkpointLockFlags); err != nil {
		return nil, err
	}
	if err = l.targetSafe(); err != nil {
		return nil, err
	}
	err = syscall.Mkdirat(int(l.parent.Fd()), checkpointLockDirectory, 0700)
	if err != nil && !errors.Is(err, syscall.EEXIST) {
		return nil, checkpointFailure(errCheckpointIO, "writer_lock_directory_create", nil)
	}
	meta, id, err := l.metadata(l.parent, checkpointLockDirectory, true, true)
	if err != nil {
		return nil, checkpointBoundaryFailure(err, errCheckpointConflict, "writer_lock_directory")
	}
	defer meta.Close()
	l.directory, err = lookup(l.parent, checkpointLockDirectory, syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, checkpointFailure(errCheckpointConflict, "writer_lock_directory", nil)
	}
	l.directoryID, err = checkpointLockStat(l.directory, true, true)
	if err != nil || id != l.directoryID || l.directoryID.device != l.parentID.device {
		return nil, checkpointFailure(errCheckpointConflict, "writer_lock_directory_identity", nil)
	}
	if err = checkpointLockPolicy(l.parent, l.directory, checkpointLockFlags); err != nil {
		return nil, err
	}
	// Only construction is serialized across targets. This also keeps another
	// constructor from seeing a partially initialized ownership header.
	if syscall.Flock(int(l.directory.Fd()), syscall.LOCK_EX) != nil {
		return nil, checkpointFailure(errCheckpointUnsupported, "writer_lock_directory_lock", nil)
	}
	guardHeld := true
	defer func() {
		if guardHeld {
			_ = syscall.Flock(int(l.directory.Fd()), syscall.LOCK_UN)
		}
	}()
	if err = l.checkDirectories(); err != nil {
		return nil, err
	}
	// Creating storage can turn an absent target alias into the namespace.
	if err = l.targetSafe(); err != nil {
		return nil, err
	}
	l.file, err = lookup(l.directory, target, syscall.O_CREAT|syscall.O_EXCL|syscall.O_RDWR, 0600)
	if errors.Is(err, syscall.EEXIST) {
		meta, id, e := l.metadata(l.directory, target, false, true)
		if e != nil {
			return nil, checkpointBoundaryFailure(e, errCheckpointConflict, "writer_lock_open")
		}
		defer meta.Close()
		l.file, err = lookup(l.directory, target, syscall.O_RDWR, 0)
		if err == nil {
			l.fileID, err = checkpointLockStat(l.file, false, true)
			if err == nil && l.fileID != id {
				err = checkpointFailure(errCheckpointConflict, "writer_lock_identity", nil)
			}
		}
	} else if err == nil {
		err = l.file.Chmod(0600) // only a freshly created inode belongs to us
		if err == nil {
			_, err = l.file.WriteString(checkpointLockHeader)
		}
		if err == nil {
			l.fileID, err = checkpointLockStat(l.file, false, true)
		}
	}
	if err != nil {
		return nil, checkpointBoundaryFailure(err, errCheckpointConflict, "writer_lock_open")
	}
	if err = l.header(); err != nil {
		return nil, err
	}
	err = syscall.Flock(int(l.file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return nil, checkpointFailure(errCheckpointBusy, "writer_lock", nil)
	}
	if err != nil {
		return nil, checkpointFailure(errCheckpointUnsupported, "writer_lock", nil)
	}
	l.locked = true
	if err = l.check(); err != nil {
		return nil, err
	}
	if syscall.Flock(int(l.directory.Fd()), syscall.LOCK_UN) != nil {
		return nil, checkpointFailure(errCheckpointIO, "writer_lock_directory_unlock", nil)
	}
	guardHeld = false
	success = true
	return l, nil
}
func (l *checkpointLinuxWriterLock) header() error {
	b := make([]byte, len(checkpointLockHeader)+1)
	n, err := l.file.ReadAt(b, 0)
	if n != len(checkpointLockHeader) || err != io.EOF || string(b[:n]) != checkpointLockHeader {
		return checkpointFailure(errCheckpointConflict, "writer_lock_header", nil)
	}
	return nil
}
func (l *checkpointLinuxWriterLock) checkDirectories() error {
	id, err := checkpointLockStat(l.parent, true, false)
	if err != nil || id != l.parentID {
		return checkpointFailure(errCheckpointConflict, "writer_lock_parent_identity", nil)
	}
	id, err = checkpointLockStat(l.directory, true, true)
	if err != nil || id != l.directoryID {
		return checkpointFailure(errCheckpointConflict, "writer_lock_directory_identity", nil)
	}
	if err = l.sameEntry(l.parent, checkpointLockDirectory, l.directoryID, true, true); err != nil {
		return err
	}
	return checkpointLockPolicy(l.parent, l.directory, checkpointLockFlags)
}
func (l *checkpointLinuxWriterLock) check() error {
	if l.closed {
		return checkpointFailure(errCheckpointClosed, "writer_lock", nil)
	}
	if err := l.checkDirectories(); err != nil {
		return err
	}
	id, err := checkpointLockStat(l.file, false, true)
	if err != nil || id != l.fileID {
		return checkpointFailure(errCheckpointConflict, "writer_lock_identity", nil)
	}
	if err = l.sameEntry(l.directory, l.name, l.fileID, false, true); err != nil {
		return err
	}
	return l.header()
}
func (l *checkpointLinuxWriterLock) release() error {
	var failed bool
	// A fork can retain this open-file description until exec. End our lock
	// ownership explicitly rather than waiting for every inherited copy to close.
	if l.locked {
		failed = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN) != nil
		l.locked = false
	}
	for _, f := range []*os.File{l.file, l.directory, l.parent} {
		if f != nil && f.Close() != nil {
			failed = true
		}
	}
	if failed {
		return checkpointFailure(errCheckpointIO, "writer_lock_close", nil)
	}
	return nil
}
func (l *checkpointLinuxWriterLock) close() error {
	if !l.closed {
		l.closeErr = l.check()
		if err := l.release(); l.closeErr == nil {
			l.closeErr = err
		}
		l.closed = true
	}
	return l.closeErr
}
