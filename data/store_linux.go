//go:build linux

package data

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type linuxLock struct {
	file      *os.File
	path      string
	directory string
	identity  os.FileInfo
}

func openFileLock(directory string) (fileLocker, error) {
	if e := os.MkdirAll(directory, 0700); e != nil {
		return nil, e
	}
	info, e := os.Lstat(directory)
	if e != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0022 != 0 {
		return nil, ErrInvalidConfig
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); !ok || stat.Uid != uint32(os.Geteuid()) {
		return nil, ErrInvalidConfig
	}
	current := "/"
	for _, component := range strings.Split(strings.TrimPrefix(directory, "/"), "/") {
		current = filepath.Join(current, component)
		metadata, e := os.Lstat(current)
		if e != nil || !metadata.IsDir() || metadata.Mode()&os.ModeSymlink != 0 {
			return nil, ErrInvalidConfig
		}
	}
	var fs syscall.Statfs_t
	if syscall.Statfs(directory, &fs) != nil {
		return nil, ErrInvalidConfig
	}
	if !supportedFilesystem(uint32(fs.Type)) {
		return nil, ErrInvalidConfig
	}

	if e = os.MkdirAll(filepath.Join(directory, "objects"), 0700); e != nil {
		return nil, e
	}
	objects, e := os.Lstat(filepath.Join(directory, "objects"))
	if e != nil || !objects.IsDir() || objects.Mode().Perm()&0077 != 0 {
		return nil, ErrInvalidConfig
	}
	fd, e := syscall.Open(filepath.Join(directory, "store.lock"), syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if e != nil {
		return nil, ErrInvalidConfig
	}
	f := os.NewFile(uintptr(fd), "data-store-lock")
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() {
		_ = f.Close()
		return nil, ErrInvalidConfig
	}
	stat, ok := st.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 || st.Mode().Perm() != 0600 {
		_ = f.Close()
		return nil, ErrInvalidConfig
	}
	return &linuxLock{file: f, path: filepath.Join(directory, "store.lock"), directory: directory, identity: info}, nil
}
func (l *linuxLock) acquire(ctx context.Context, write bool) error {
	directory, e := os.Lstat(l.directory)
	if e != nil || !os.SameFile(directory, l.identity) {
		return ErrConflict
	}
	original, e := l.file.Stat()
	if e != nil {
		return ErrClosed
	}
	current, e := os.Lstat(l.path)
	if e != nil || !os.SameFile(original, current) {
		return ErrConflict
	}
	op := syscall.LOCK_SH
	if write {
		op = syscall.LOCK_EX
	}
	for {
		e := syscall.Flock(int(l.file.Fd()), op|syscall.LOCK_NB)
		if e == nil {
			current, err := os.Lstat(l.path)
			directory, dirErr := os.Lstat(l.directory)
			if err != nil || dirErr != nil || !os.SameFile(original, current) || !os.SameFile(directory, l.identity) {
				_ = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
				return ErrConflict
			}
			return nil
		}
		if !errors.Is(e, syscall.EWOULDBLOCK) && !errors.Is(e, syscall.EAGAIN) {
			return e
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}
func (l *linuxLock) release() error { return syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN) }
func (l *linuxLock) close() error   { return l.file.Close() }

func supportedFilesystem(kind uint32) bool {
	switch kind {
	case 0xef53, 0x58465342, 0x9123683e, 0x794c7630:
		return true
	}
	return false
}
