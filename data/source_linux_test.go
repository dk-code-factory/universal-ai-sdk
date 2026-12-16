//go:build linux

package data

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestFileSourceRejectsFIFOWithoutWriter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if fd, err := syscall.Open(path, syscall.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			_ = syscall.Close(fd)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := FileSource(FileSourceOptions{Path: path}).Capture(ctx, CaptureRequest{})
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("FIFO capture blocked before regular-file validation")
	}
}
func TestSigned32BitFilesystemMagic(t *testing.T) {
	var signed int32 = -1859950530 // Btrfs magic 0x9123683e stored in a 32-bit statfs field.
	if !supportedFilesystem(uint32(signed)) {
		t.Fatal("Btrfs filesystem rejected")
	}
	if supportedFilesystem(0) {
		t.Fatal("unknown filesystem accepted")
	}
}
