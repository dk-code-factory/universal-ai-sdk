package agents

import (
	"context"
	"os"
	"os/exec"
	"regexp"
	"testing"
	"time"
)

// isolatedTestProcess schedules the parent in parallel and runs assertions in a
// child with no other tests, for measurements of process-wide runtime state.
func isolatedTestProcess(t *testing.T) bool {
	t.Helper()
	if os.Getenv("UNIVERSAL_ISOLATED_TEST") == t.Name() {
		return false
	}
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1")
	cmd.Env = append(os.Environ(), "UNIVERSAL_ISOLATED_TEST="+t.Name())
	cmd.WaitDelay = time.Second
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("isolated test: %v\n%s", err, output)
	}
	return true
}
