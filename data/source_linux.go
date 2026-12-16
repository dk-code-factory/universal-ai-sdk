//go:build linux

package data

import (
	"os"
	"syscall"
)

// Nonblocking open lets Capture reject special files before reading them.
func openSourceFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
