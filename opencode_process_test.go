//go:build linux

package agents

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestOpenCodeAuthProbeOwnsStandaloneDescendants(t *testing.T) {
	t.Parallel()
	for _, inheritedPipe := range []bool{false, true} {
		t.Run(fmt.Sprint(inheritedPipe), func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			pidFile, executable := filepath.Join(root, "pid"), filepath.Join(root, "probe")
			redirect := ">/dev/null 2>&1"
			if inheritedPipe {
				redirect = ""
			}
			// A standalone server can outlive its CLI, optionally keeping the
			// CLI's stdout pipe open. The probe owns both processes.
			body := "#!/bin/sh\nsleep 60 " + redirect + " &\nprintf '%s' \"$!\" > \"$PROBE_PID\"\nprintf '%s' '[{\"connections\":[{\"type\":\"credential\"}]}]'\n"
			writeFixtureExecutable(t, executable, []byte(body), 0700)
			var pid int
			t.Cleanup(func() {
				if pid == 0 {
					data, _ := os.ReadFile(pidFile)
					pid, _ = strconv.Atoi(string(data))
				}
				if pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- openCodeAuthStatus(ctx, executable, append(os.Environ(), "PROBE_PID="+pidFile)) }()
			select {
			case err := <-done:
				if inheritedPipe && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal("inherited pipe did not preserve deadline", err)
				}
				if !inheritedPipe && err != nil {
					t.Fatal("valid authentication probe failed", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("probe blocked on a standalone descendant")
			}
			data, err := os.ReadFile(pidFile)
			if err != nil {
				t.Fatal(err)
			}
			pid, err = strconv.Atoi(string(data))
			if err != nil || pid <= 0 {
				t.Fatal("missing standalone process identity", err)
			}
			deadline := time.Now().Add(time.Second)
			for {
				data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
				if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				fields := strings.Fields(string(data))
				if len(fields) > 2 && (fields[2] == "Z" || fields[2] == "X") {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("standalone descendant survived probe")
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}
