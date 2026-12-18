package agents

import (
	"os"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"
)

// A private, pollable terminal descriptor lets Login stop a blocked input relay
// without closing the caller's terminal.
func loginTerminalInput(file *os.File) (*os.File, error) {
	if _, err := unix.IoctlGetTermios(int(file.Fd()), unix.TCGETS); err != nil {
		return nil, nil
	}
	return os.OpenFile("/proc/self/fd/"+strconv.Itoa(int(file.Fd())), os.O_RDONLY|syscall.O_NOCTTY|syscall.O_NONBLOCK, 0)
}
