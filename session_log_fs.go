package agents

import (
	"fmt"
	"os"
	"path/filepath"
)

// Check every existing ancestor before creating anything, including ancestors
// supplied in Root. The root and all directories we create are private.
func prepareSessionLogRoot(root string) error {
	parent := filepath.Dir(root)
	if parent != root {
		if err := prepareSessionLogAncestors(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(root, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	return checkSessionLogDirectory(root, true)
}
func prepareSessionLogAncestors(path string) error {
	parent := filepath.Dir(path)
	if parent != path {
		if err := prepareSessionLogAncestors(parent); err != nil {
			return err
		}
	}
	if err := os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	return checkSessionLogDirectory(path, false)
}
func checkSessionLogDirectory(path string, private bool) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || private && info.Mode().Perm()&0077 != 0 {
		return fmt.Errorf("unsafe session log directory")
	}
	return nil
}
