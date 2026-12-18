//go:build linux

package agents

import (
	"fmt"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

type sessionLogDirectory struct{ file *os.File }

func openSessionLogDirectory(root, relative string) (*sessionLogDirectory, error) {
	if err := prepareSessionLogRoot(root); err != nil {
		return nil, err
	}
	fd, err := unix.Open("/", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	for _, part := range strings.Split(strings.TrimPrefix(root, "/"), "/") {
		if part == "" {
			continue
		}
		next, e := unix.Openat(fd, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		unix.Close(fd)
		if e != nil {
			return nil, e
		}
		fd = next
	}
	if relative != "." {
		for _, part := range strings.Split(relative, "/") {
			if err = unix.Mkdirat(fd, part, 0700); err != nil && err != unix.EEXIST {
				unix.Close(fd)
				return nil, err
			}
			next, e := unix.Openat(fd, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			unix.Close(fd)
			if e != nil {
				return nil, e
			}
			fd = next
			var st unix.Stat_t
			if err = unix.Fstat(fd, &st); err != nil || st.Mode&0077 != 0 {
				unix.Close(fd)
				return nil, fmt.Errorf("unsafe session log subdirectory")
			}
		}
	}
	return &sessionLogDirectory{os.NewFile(uintptr(fd), "session-log-directory")}, nil
}
func (d *sessionLogDirectory) create(name string) (*os.File, error) {
	fd, err := unix.Openat(int(d.file.Fd()), name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}
func (d *sessionLogDirectory) temp() (*os.File, string, error) {
	name := ".session-log-" + newID()
	file, err := d.create(name)
	return file, name, err
}
func (d *sessionLogDirectory) remove(name string) error {
	return unix.Unlinkat(int(d.file.Fd()), name, 0)
}
func (d *sessionLogDirectory) rename(from, to string) error {
	return unix.Renameat(int(d.file.Fd()), from, int(d.file.Fd()), to)
}
func (d *sessionLogDirectory) sync() error  { return d.file.Sync() }
func (d *sessionLogDirectory) close() error { return d.file.Close() }
