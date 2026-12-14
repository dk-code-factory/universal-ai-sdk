//go:build unix

package agents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

func setupLock(ctx context.Context, directory string) (func(), error) {
	// Lock outside the runtime so an unrelated directory remains untouched.
	if err := os.MkdirAll(filepath.Dir(directory), 0700); err != nil {
		return nil, err
	}
	canonical, err := filepath.EvalSymlinks(directory)
	if errors.Is(err, os.ErrNotExist) {
		parent, e := filepath.EvalSymlinks(filepath.Dir(directory))
		if e != nil {
			return nil, e
		}
		canonical, err = filepath.Join(parent, filepath.Base(directory)), nil
	}
	if err != nil {
		return nil, err
	}
	directory, err = filepath.Abs(canonical)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256([]byte(directory))
	path := filepath.Join(filepath.Dir(directory), ".universal-"+hex.EncodeToString(digest[:8])+".lock")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			f.Close()
			return nil, err
		}
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); _ = f.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}
