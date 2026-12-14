//go:build !linux

package agents

import (
	"errors"
	"testing"
)

func TestCheckpointLockUnsupported(t *testing.T) {
	l, err := openCheckpointWriterLock(nil, "state")
	if l != nil || !errors.Is(err, errCheckpointUnsupported) {
		t.Fatalf("%v %v", l, err)
	}
}
