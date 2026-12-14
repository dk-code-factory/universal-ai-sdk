//go:build !linux

package agents

import "os"

func openCheckpointWriterLock(directory *os.File, target string) (checkpointWriterLock, error) {
	return nil, checkpointFailure(errCheckpointUnsupported, "writer_lock_platform", nil)
}
