//go:build !linux

package agents

import (
	"os"
	"path/filepath"
	"strings"
)

// On other platforms check directory entries before each operation. As with
// workspace storage, concurrent mutation by unrelated processes is unsupported.
type sessionLogDirectory struct{ path string }

func openSessionLogDirectory(root, relative string) (*sessionLogDirectory, error) {
	if err := prepareSessionLogRoot(root); err != nil {
		return nil, err
	}
	path := root
	if relative != "." {
		for _, part := range strings.Split(relative, "/") {
			path = filepath.Join(path, part)
			if err := os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
				return nil, err
			}
			if err := checkSessionLogDirectory(path, true); err != nil {
				return nil, err
			}
		}
	}
	return &sessionLogDirectory{path}, nil
}
func (d *sessionLogDirectory) check() error { return prepareSessionLogAncestors(d.path) }
func (d *sessionLogDirectory) create(name string) (*os.File, error) {
	if err := d.check(); err != nil {
		return nil, err
	}
	return os.OpenFile(filepath.Join(d.path, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
}
func (d *sessionLogDirectory) temp() (*os.File, string, error) {
	name := ".session-log-" + newID()
	f, e := d.create(name)
	return f, name, e
}
func (d *sessionLogDirectory) remove(name string) error {
	if err := d.check(); err != nil {
		return err
	}
	return os.Remove(filepath.Join(d.path, name))
}
func (d *sessionLogDirectory) rename(from, to string) error {
	if err := d.check(); err != nil {
		return err
	}
	return os.Rename(filepath.Join(d.path, from), filepath.Join(d.path, to))
}
func (d *sessionLogDirectory) sync() error  { return nil }
func (d *sessionLogDirectory) close() error { return nil }
