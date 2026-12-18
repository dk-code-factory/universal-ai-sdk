//go:build unix

package data

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestFileSourceRejectsFIFOWithoutWriter(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "fifo")
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if fd, err := unix.Open(path, unix.O_WRONLY|unix.O_NONBLOCK, 0); err == nil {
			_ = unix.Close(fd)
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
func TestSourceFileUsesNonblockingDescriptor(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "regular")
	const content = "source content"
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := openSourceFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	conn, err := file.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var flags int
	var flagErr error
	if err := conn.Control(func(fd uintptr) { flags, flagErr = unix.FcntlInt(fd, unix.F_GETFL, 0) }); err != nil {
		t.Fatal(err)
	}
	if flagErr != nil {
		t.Fatal(flagErr)
	}
	if flags&unix.O_NONBLOCK == 0 {
		t.Fatal("source descriptor is blocking; a replaced FIFO can block before validation")
	}
	data, err := io.ReadAll(file)
	if err != nil || string(data) != content {
		t.Fatal("regular-file content changed", string(data), err)
	}
}
