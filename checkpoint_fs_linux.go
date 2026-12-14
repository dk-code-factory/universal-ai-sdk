//go:build linux

package agents

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Operations are serialized by their owner. Advisory lifetime locks coordinate
// SDK writers; they cannot exclude a hostile process replacing directory entries
// between checks and syscalls. No operation claims checkpoint durability itself.
type checkpointLinuxFiles struct {
	directory, lock        *os.File
	path, target, lockName string
	directoryID, lockID    checkpointFileIdentity
	temporary              *checkpointLinuxTemp // at most one owned, unpublished file
}
type checkpointLinuxTemp struct {
	*os.File
	leaf   string
	id     checkpointFileIdentity
	anchor *os.File // pins the inode even after the writable descriptor closes
}

func (t *checkpointLinuxTemp) name() string { return t.leaf }
func checkpointIdentity(info os.FileInfo) (checkpointFileIdentity, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return checkpointFileIdentity{}, false
	}
	return checkpointFileIdentity{device: uint64(stat.Dev), inode: stat.Ino}, true
}
func checkpointPrivateRegular(file *os.File) (checkpointFileIdentity, error) {
	info, err := file.Stat()
	if err != nil {
		return checkpointFileIdentity{}, checkpointFailure(errCheckpointIO, "file_stat", nil)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
		return checkpointFileIdentity{}, checkpointFailure(errCheckpointConflict, "file_ownership_or_type", nil)
	}
	id, _ := checkpointIdentity(info)
	return id, nil
}
func checkpointOpenDirectory(path string) (*os.File, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, checkpointFailure(errCheckpointInvalid, "directory_path", nil)
	}
	fd, err := syscall.Open("/", syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, checkpointFailure(errCheckpointIO, "directory_open", nil)
	}
	for _, part := range strings.Split(strings.TrimPrefix(path, "/"), "/") {
		if part == "" {
			continue
		}
		next, e := syscall.Openat(fd, part, syscall.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
		_ = syscall.Close(fd)
		if e != nil {
			return nil, checkpointFailure(errCheckpointConflict, "directory_identity", nil)
		}
		fd = next
	}
	return os.NewFile(uintptr(fd), "checkpoint-directory"), nil
}

// O_PATH (Linux asm-generic/fcntl.h) opens metadata without opening a device or
// FIFO for I/O. The frozen syscall package omits its constant on some arches.
func checkpointPathMetadata(dir *os.File, name string) (*os.File, bool, checkpointFileIdentity, error) {
	const pathOnly = 010000000
	fd, err := syscall.Openat(int(dir.Fd()), name, pathOnly|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if errors.Is(err, syscall.ENOENT) {
		return nil, false, checkpointFileIdentity{}, nil
	}
	if err != nil {
		kind := errCheckpointConflict
		if errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOSYS) {
			kind = errCheckpointUnsupported
		}
		return nil, false, checkpointFileIdentity{}, checkpointFailure(kind, "file_metadata", nil)
	}
	file := os.NewFile(uintptr(fd), "checkpoint-metadata")
	id, err := checkpointIdentityFromFile(file)
	if err != nil {
		_ = file.Close()
		return nil, true, id, err
	}
	return file, true, id, nil
}
func checkpointMetadata(dir *os.File, name string) (*os.File, bool, checkpointFileIdentity, error) {
	file, exists, id, err := checkpointPathMetadata(dir, name)
	if err != nil || !exists {
		return nil, exists, id, err
	}
	if _, err = checkpointPrivateRegular(file); err != nil {
		_ = file.Close()
		return nil, true, id, err
	}
	return file, true, id, nil
}
func checkpointOpenRegular(dir *os.File, name string, flags int) (*os.File, bool, checkpointFileIdentity, error) {
	meta, exists, id, err := checkpointMetadata(dir, name)
	if err != nil || !exists {
		return nil, exists, id, err
	}
	defer meta.Close()
	fd, err := syscall.Openat(int(dir.Fd()), name, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, true, id, checkpointFailure(errCheckpointConflict, "target_open", nil)
	}
	file := os.NewFile(uintptr(fd), "checkpoint-file")
	current, err := checkpointPrivateRegular(file)
	if err != nil || current != id {
		_ = file.Close()
		return nil, true, id, checkpointFailure(errCheckpointConflict, "target_identity", nil)
	}
	return file, true, id, nil
}
func checkpointLocalFilesystem(kind uint64) bool {
	// Linux filesystem magic values are 32 bits, even when signed long is wider.
	switch uint32(kind) {
	case 0xef53, 0x58465342, 0x9123683e, 0x794c7630: // ext, XFS, Btrfs, overlay
		return true
	}
	return false
}
func openCheckpointFileOperations(path string) (checkpointFileOperations, error) {
	if path == "" || filepath.Clean(path) != path || strings.ContainsRune(path, 0) {
		return nil, checkpointFailure(errCheckpointInvalid, "target_path", nil)
	}
	for _, part := range strings.Split(path, string(filepath.Separator)) {
		if part == "." || part == ".." {
			return nil, checkpointFailure(errCheckpointInvalid, "target_path", nil)
		}
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, checkpointFailure(errCheckpointInvalid, "target_path", nil)
	}
	target := filepath.Base(absolute)
	if target == string(filepath.Separator) || len(target) > 255 {
		return nil, checkpointFailure(errCheckpointInvalid, "target_name", nil)
	}
	// Reserve a wider ASCII skeleton, including casefold and ignorable aliases.
	namespace := strings.Map(func(r rune) rune {
		if r == 'ſ' {
			return 's'
		}
		if r > 127 {
			return -1
		}
		return r
	}, strings.ToLower(target))
	if strings.HasPrefix(namespace, ".universal-checkpoint-") {
		return nil, checkpointFailure(errCheckpointInvalid, "target_name", nil)
	}
	parent := filepath.Dir(absolute)
	dir, err := checkpointOpenDirectory(parent)
	if err != nil {
		return nil, err
	}
	failed := true
	defer func() {
		if failed {
			_ = dir.Close()
		}
	}()
	info, err := dir.Stat()
	if err != nil {
		return nil, checkpointFailure(errCheckpointIO, "directory_stat", nil)
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return nil, checkpointFailure(errCheckpointConflict, "directory_ownership_or_permissions", nil)
	}
	var fs syscall.Statfs_t
	if syscall.Fstatfs(int(dir.Fd()), &fs) != nil || !checkpointLocalFilesystem(uint64(fs.Type)) {
		return nil, checkpointFailure(errCheckpointUnsupported, "filesystem", nil)
	}
	if err = dir.Sync(); err != nil {
		return nil, checkpointFailure(errCheckpointUnsupported, "directory_sync", nil)
	}
	// Reject unsafe caller paths before creating a sidecar. Repeat after locking.
	meta, _, _, err := checkpointMetadata(dir, target)
	if meta != nil {
		_ = meta.Close()
	}
	if err != nil {
		return nil, err
	}
	lockName := ".universal-checkpoint-" + checkpointDigest([]byte(target))[:32] + ".lock"
	fd, err := syscall.Openat(int(dir.Fd()), lockName, syscall.O_CREAT|syscall.O_EXCL|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	var lock *os.File
	if errors.Is(err, syscall.EEXIST) {
		lock, _, _, err = checkpointOpenRegular(dir, lockName, syscall.O_RDWR)
	} else if err == nil {
		lock = os.NewFile(uintptr(fd), "checkpoint-lock")
		err = lock.Chmod(0600) // only a newly created file is ours to chmod
	}
	if err != nil || lock == nil {
		if lock != nil {
			_ = lock.Close()
		}
		return nil, checkpointBoundaryFailure(err, errCheckpointConflict, "writer_lock_open")
	}
	lockID, err := checkpointPrivateRegular(lock)
	if err == nil {
		err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	}
	if err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, checkpointFailure(errCheckpointBusy, "writer_lock", nil)
		}
		return nil, checkpointBoundaryFailure(err, errCheckpointUnsupported, "writer_lock")
	}
	dirID, _ := checkpointIdentity(info)
	f := &checkpointLinuxFiles{directory: dir, lock: lock, path: parent, target: target, lockName: lockName, directoryID: dirID, lockID: lockID}
	if err = f.checkIdentity(); err == nil {
		meta, _, _, err = checkpointMetadata(dir, target)
		if meta != nil {
			_ = meta.Close()
		}
	}
	if err != nil {
		_ = f.close()
		return nil, err
	}
	failed = false
	return f, nil
}
func (f *checkpointLinuxFiles) openRegular(name string) (*os.File, bool, checkpointFileIdentity, error) {
	return checkpointOpenRegular(f.directory, name, syscall.O_RDONLY)
}
func (f *checkpointLinuxFiles) readTarget(max int64) ([]byte, bool, checkpointFileIdentity, error) {
	if max <= 0 || max > 1<<30 {
		return nil, false, checkpointFileIdentity{}, checkpointFailure(errCheckpointInvalid, "target_bytes", nil)
	}
	if err := f.checkIdentity(); err != nil {
		return nil, false, checkpointFileIdentity{}, err
	}
	file, exists, id, err := f.openRegular(f.target)
	if err != nil || !exists {
		return nil, exists, id, err
	}
	b, readErr := io.ReadAll(io.LimitReader(file, max+1))
	closeErr := file.Close()
	if readErr != nil || closeErr != nil {
		return nil, true, id, checkpointFailure(errCheckpointIO, "target_read_or_close", nil)
	}
	if int64(len(b)) > max {
		return nil, true, id, checkpointFailure(errCheckpointLimit, "target_bytes", nil)
	}
	return b, true, id, nil
}
func (f *checkpointLinuxFiles) createTemp() (checkpointTemporary, error) {
	if err := f.checkIdentity(); err != nil {
		return nil, err
	}
	if f.temporary != nil {
		return nil, checkpointFailure(errCheckpointBusy, "temporary_owned", nil)
	}
	suffix, err := checkpointRandomSuffix()
	if err != nil {
		return nil, err
	}
	name := ".universal-checkpoint-tmp-" + suffix
	fd, err := syscall.Openat(int(f.directory.Fd()), name, syscall.O_CREAT|syscall.O_EXCL|syscall.O_WRONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0600)
	if err != nil {
		return nil, checkpointFailure(errCheckpointIO, "temporary_open", nil)
	}
	file := os.NewFile(uintptr(fd), "checkpoint-temporary")
	id, statErr := checkpointIdentityFromFile(file)
	f.temporary = &checkpointLinuxTemp{File: file, leaf: name, id: id}
	if err = file.Chmod(0600); err == nil {
		_, err = checkpointPrivateRegular(file)
	}
	if statErr == nil && err == nil {
		anchor, exists, current, anchorErr := checkpointPathMetadata(f.directory, name)
		if anchorErr != nil || !exists || current != id {
			if anchor != nil {
				_ = anchor.Close()
			}
			err = checkpointFailure(errCheckpointConflict, "temporary_identity", nil)
		} else {
			f.temporary.anchor = anchor
		}
	}
	if statErr != nil || err != nil {
		// Failed cleanup retains the slot: uncertainty never authorizes another
		// file or removal of a replacement. Metadata does not require mode0600.
		_ = f.removeTemp(name)
		_ = file.Close()
		return nil, checkpointFailure(errCheckpointIO, "temporary_permissions", nil)
	}
	return f.temporary, nil
}
func checkpointIdentityFromFile(file *os.File) (checkpointFileIdentity, error) {
	info, err := file.Stat()
	if err == nil {
		if id, ok := checkpointIdentity(info); ok {
			return id, nil
		}
	}
	return checkpointFileIdentity{}, checkpointFailure(errCheckpointIO, "file_identity", nil)
}
func (f *checkpointLinuxFiles) verifyTarget(exists bool, id checkpointFileIdentity) error {
	if err := f.checkIdentity(); err != nil {
		return err
	}
	file, present, current, err := checkpointMetadata(f.directory, f.target)
	if file != nil {
		_ = file.Close()
	}
	if err != nil {
		return err
	}
	if present != exists || present && current != id {
		return checkpointFailure(errCheckpointConflict, "target_identity", nil)
	}
	return nil
}
func (f *checkpointLinuxFiles) ownedTemp(name string) (bool, error) {
	if f.temporary == nil || name != f.temporary.leaf {
		return false, checkpointFailure(errCheckpointInvalid, "temporary_owner", nil)
	}
	file, exists, id, err := checkpointPathMetadata(f.directory, name)
	if file != nil {
		_ = file.Close()
	}
	if err == nil && exists && id != f.temporary.id {
		err = checkpointFailure(errCheckpointConflict, "temporary_identity", nil)
	}
	return exists, err
}
func (f *checkpointLinuxFiles) releaseTemp() {
	if f.temporary != nil && f.temporary.anchor != nil {
		_ = f.temporary.anchor.Close()
	}
	f.temporary = nil
}
func (f *checkpointLinuxFiles) rename(name string) error {
	if err := f.checkIdentity(); err != nil {
		return err
	}
	exists, err := f.ownedTemp(name)
	if err != nil {
		return err
	}
	if !exists {
		return checkpointFailure(errCheckpointConflict, "temporary_missing", nil)
	}
	for _, leaf := range []string{name, f.target} {
		meta, _, _, err := checkpointMetadata(f.directory, leaf)
		if meta != nil {
			_ = meta.Close()
		}
		if err != nil {
			return err
		}
	}
	if err = syscall.Renameat(int(f.directory.Fd()), name, int(f.directory.Fd()), f.target); err != nil {
		return checkpointFailure(errCheckpointIO, "target_rename", nil)
	}
	f.releaseTemp()
	return nil
}
func (f *checkpointLinuxFiles) syncTarget(id checkpointFileIdentity) error {
	if err := f.checkIdentity(); err != nil {
		return err
	}
	file, exists, current, err := f.openRegular(f.target)
	if err != nil {
		return err
	}
	if !exists {
		return checkpointFailure(errCheckpointConflict, "target_missing", nil)
	}
	if current != id {
		_ = file.Close()
		return checkpointFailure(errCheckpointConflict, "target_identity", nil)
	}
	err = file.Sync()
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return checkpointFailure(errCheckpointIO, "target_sync", nil)
	}
	return nil
}
func (f *checkpointLinuxFiles) syncDirectory() error {
	if err := f.checkIdentity(); err != nil {
		return err
	}
	if err := f.directory.Sync(); err != nil {
		return checkpointFailure(errCheckpointIO, "directory_sync", nil)
	}
	return nil
}
func (f *checkpointLinuxFiles) removeTemp(name string) error {
	if err := f.checkIdentity(); err != nil {
		return err
	}
	exists, err := f.ownedTemp(name)
	if err != nil {
		return err
	}
	if exists && syscall.Unlinkat(int(f.directory.Fd()), name) != nil {
		return checkpointFailure(errCheckpointIO, "temporary_remove", nil)
	}
	f.releaseTemp()
	return nil
}
func (f *checkpointLinuxFiles) checkIdentity() error {
	dir, err := checkpointOpenDirectory(f.path)
	if err != nil {
		return err
	}
	info, statErr := dir.Stat()
	closeErr := dir.Close()
	if statErr != nil || closeErr != nil {
		return checkpointFailure(errCheckpointIO, "directory_identity", nil)
	}
	id, ok := checkpointIdentity(info)
	stat, valid := info.Sys().(*syscall.Stat_t)
	if !ok || id != f.directoryID || !valid || stat.Uid != uint32(os.Geteuid()) || info.Mode().Perm()&0022 != 0 {
		return checkpointFailure(errCheckpointConflict, "directory_identity", nil)
	}
	file, exists, id, err := checkpointMetadata(f.directory, f.lockName)
	if file != nil {
		_ = file.Close()
	}
	if err != nil {
		return err
	}
	if !exists || id != f.lockID {
		return checkpointFailure(errCheckpointConflict, "writer_lock_identity", nil)
	}
	return nil
}
func (f *checkpointLinuxFiles) close() error {
	f.releaseTemp()
	unlockErr := syscall.Flock(int(f.lock.Fd()), syscall.LOCK_UN)
	lockErr := f.lock.Close()
	directoryErr := f.directory.Close()
	if unlockErr != nil || lockErr != nil || directoryErr != nil {
		return checkpointFailure(errCheckpointIO, "store_close", nil)
	}
	return nil
}
