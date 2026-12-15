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

func TestCloseTerminatesDescendantsAfterParentExit(t *testing.T) {
	t.Parallel()

	pidFile := filepath.Join(t.TempDir(), "pid")
	script := filepath.Join(t.TempDir(), "parent.sh")
	// The child ignores TERM and inherits stdout. Killing only the parent would
	// leave both the descendant and the protocol reader alive indefinitely.
	body := fmt.Sprintf("#!/bin/sh\ntrap 'exit 0' TERM\nsh -c 'trap \"\" TERM; echo $$ > %s; while :; do sleep 20; done' &\nwait\n", pidFile)
	writeFixtureExecutable(t, script, []byte(body), 0700)
	conn, err := openConnection(script, nil, os.Environ(), "", true, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	deadline := time.Now().Add(time.Second)
	var pid int
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(pidFile)
		pid, _ = strconv.Atoi(strings.TrimSpace(string(data)))
		if pid > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("descendant never started")
	}
	start := time.Now()
	conn.close()
	if time.Since(start) > 2*time.Second {
		t.Fatal("close exceeded process grace")
	}
	// SIGKILL delivery is asynchronous. Under parallel load the descendant can
	// still be runnable when close returns, before the kernel reports its exit.
	deadline = time.Now().Add(time.Second)
	for {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		parts := strings.Fields(string(data))
		if len(parts) > 2 && (parts[2] == "Z" || parts[2] == "X") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("descendant survived close", string(data))
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-conn.done:
	case <-time.After(time.Second):
		t.Fatal("descendant retained protocol pipe")
	}
}

func TestMessageCancellationUnblocksBlockedProtocolWrite(t *testing.T) {
	t.Parallel()

	script := filepath.Join(t.TempDir(), "unresponsive.sh")
	writeFixtureExecutable(t, script, []byte("#!/bin/sh\ntrap '' TERM\nwhile :; do sleep 20; done\n"), 0700)
	conn, err := openConnection(script, nil, os.Environ(), "", true, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	stop := context.AfterFunc(ctx, conn.close)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- conn.call(ctx, "too-large-to-fit-in-pipe", map[string]any{"data": strings.Repeat("x", 1<<20)}, nil)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("unresponsive peer succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled write never unblocked")
	}
}

func TestSetupLockCancellation(t *testing.T) {
	t.Parallel()

	directory := filepath.Join(t.TempDir(), "runtime")
	unlock, err := setupLock(context.Background(), directory)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := setupLock(ctx, directory); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
}

func TestNativeCallbackBacklogIsBounded(t *testing.T) {
	t.Parallel()
	script := filepath.Join(t.TempDir(), "callbacks.sh")
	body := fmt.Sprintf("#!/bin/sh\ni=1\nwhile [ $i -le %d ]; do\nprintf '{\"jsonrpc\":\"2.0\",\"id\":%%s,\"method\":\"callback\",\"params\":{}}\\n' \"$i\"\ni=$((i+1))\ndone\nsleep 30\n", nativeCallbackLimit+1)
	writeFixtureExecutable(t, script, []byte(body), 0700)
	conn, err := openConnection(script, nil, os.Environ(), "", true, 0, func(ctx context.Context, _ wireFrame) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	select {
	case <-conn.done:
		if !errors.Is(conn.failure(), ErrBackpressure) {
			t.Fatal(conn.failure())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callback flood was not rejected")
	}
}

func TestSetupLockSerializesSymlinkAliases(t *testing.T) {
	t.Parallel()
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprint(existing), func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			real := filepath.Join(root, "real")
			if err := os.Mkdir(real, 0700); err != nil {
				t.Fatal(err)
			}
			alias := filepath.Join(root, "alias")
			if err := os.Symlink(real, alias); err != nil {
				t.Fatal(err)
			}
			directory := filepath.Join(real, "runtime")
			if existing {
				if err := os.Mkdir(directory, 0700); err != nil {
					t.Fatal(err)
				}
			}
			unlock, err := setupLock(context.Background(), directory)
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			other, err := setupLock(ctx, filepath.Join(alias, "runtime"))
			if other != nil {
				other()
			}
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("symlink alias acquired a second installer lock", err)
			}
		})
	}
}

func TestMalformedNativeFramesFailWithoutExposingPayload(t *testing.T) {
	t.Parallel()

	for i, frame := range []string{`{}`, `{"id":true,"result":{}}`, `{"id":1,"result":{},"error":{"code":-1,"message":"secret-credential"}}`, `not-json secret-credential`} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()

			script := filepath.Join(t.TempDir(), "invalid.sh")
			body := "#!/bin/sh\nprintf '%s\\n' '" + frame + "'\nsleep 30\n"
			writeFixtureExecutable(t, script, []byte(body), 0700)
			conn, err := openConnection(script, nil, os.Environ(), "", true, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.close()
			select {
			case <-conn.done:
				if strings.Contains(conn.failure().Error(), "secret-credential") {
					t.Fatal("leaked malformed payload")
				}
			case <-time.After(time.Second):
				t.Fatal("malformed native frame did not fail connection")
			}
		})
	}
}
