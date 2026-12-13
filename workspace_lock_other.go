//go:build !unix

package agents

import (
	"errors"
	"os"
)

func tryWorkspaceLock(*os.File) (bool, error) {
	return false, errors.New("local workspace management requires Unix file locks; supply a custom WorkspaceManager")
}
