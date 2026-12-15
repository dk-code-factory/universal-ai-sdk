//go:build unix

package agents

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type workspaceManagerFunc func(context.Context, WorkspaceRequest) (ManagedWorkspace, error)

func TestManagedWorkspaceGitCancellationTerminatesCheckoutHook(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source := workspaceTempDir(t)
	workspaceGit(t, ctx, source, "init", "-q")
	workspaceGit(t, ctx, source, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "--allow-empty", "-qm", "base")
	pids := filepath.Join(t.TempDir(), "hook-pids")
	body := fmt.Sprintf("#!/bin/sh\necho $$ > '%s'\nsleep 30 &\necho $! >> '%s'\nwait\n", pids, pids)
	if err := os.WriteFile(filepath.Join(source, ".git", "hooks", "post-checkout"), []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	defer func() {
		data, _ := os.ReadFile(pids)
		for _, raw := range strings.Fields(string(data)) {
			if pid, err := strconv.Atoi(raw); err == nil {
				_ = syscall.Kill(pid, syscall.SIGKILL)
			}
		}
	}()
	done := make(chan error, 1)
	go func() {
		_, err := managedWorkspaceGit(ctx, source, "worktree", "add", "--detach", filepath.Join(t.TempDir(), "tree"))
		done <- err
	}()
	collabEventually(t, func() bool {
		data, _ := os.ReadFile(pids)
		return len(strings.Fields(string(data))) == 2
	})
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled checkout succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancellation left checkout hook holding command output")
	}
	// A bounded command wait alone can leave these processes alive. Assert
	// termination before deferred cleanup, which deliberately kills survivors.
	data, err := os.ReadFile(pids)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range strings.Fields(string(data)) {
		pid, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatal(err)
		}
		collabEventually(t, func() bool {
			if runtime.GOOS != "linux" {
				return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
			}
			stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
			if errors.Is(err, os.ErrNotExist) {
				return true
			}
			parts := strings.Fields(string(stat))
			return len(parts) > 2 && (parts[2] == "Z" || parts[2] == "X")
		})
	}
}

func (f workspaceManagerFunc) Create(ctx context.Context, r WorkspaceRequest) (ManagedWorkspace, error) {
	return f(ctx, r)
}

type managedWorkspaceFixture struct {
	dir     string
	cleanup func(context.Context) error
}

func (w *managedWorkspaceFixture) Directory() string                 { return w.dir }
func (w *managedWorkspaceFixture) Cleanup(ctx context.Context) error { return w.cleanup(ctx) }

func managedTeam(t *testing.T, b Backend, manager WorkspaceManager, directory string, expectedCloseErrors ...error) (*Orchestrator, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	o, err := New(Options{Backend: b, WorkspaceManager: manager, Agents: map[string]AgentConfig{"a": {Provider: Codex, Directory: directory}}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, func() error {
		err := o.Close()
		for _, expected := range expectedCloseErrors {
			if errors.Is(err, expected) {
				return nil
			}
		}
		return err
	})
	return o, ctx
}

func assertWorkspaceExists(t *testing.T, dir string, want bool) {
	t.Helper()
	_, err := os.Stat(dir)
	if want && err != nil || !want && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("workspace %s exists=%t: %v", dir, want, err)
	}
}

func managedClose(t *testing.T, ctx context.Context, close func() error) error {
	t.Helper()
	_, err := contentTestCall(t, ctx, func() (bool, error) { return true, close() })
	return err
}

type cancelDuringRemovalContext struct {
	context.Context
	dir    string
	count  int
	cancel context.CancelFunc
}

func (c cancelDuringRemovalContext) Err() error {
	entries, err := os.ReadDir(c.dir)
	if err == nil && len(entries) < c.count {
		c.cancel()
	}
	return c.Context.Err()
}

func TestManagedWorkspaceCleanupCancellationDuringDeletion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, err := (&LocalWorkspaceManager{Root: workspaceTempDir(t)}).Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	local := w.(*localWorkspace)
	defer local.lease.Close()
	for _, name := range []string{"first", "second", "third"} {
		if err := os.WriteFile(filepath.Join(w.Directory(), name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cleanupCtx, stop := context.WithCancel(ctx)
	defer stop()
	during := cancelDuringRemovalContext{Context: cleanupCtx, dir: w.Directory(), count: 3, cancel: stop}
	if err := managedClose(t, ctx, func() error { return w.Cleanup(during) }); !errors.Is(err, context.Canceled) {
		t.Fatal("deletion ignored cancellation", err)
	}
	remaining, err := os.ReadDir(w.Directory())
	if err != nil || len(remaining) == 0 || len(remaining) == 3 {
		t.Fatal("did not stop after deletion started", remaining, err)
	}
	assertWorkspaceExists(t, filepath.Join(local.container, "record.json"), true)
	assertWorkspaceExists(t, filepath.Join(local.container, "lease"), true)
	if err := managedClose(t, ctx, func() error { return w.Cleanup(ctx) }); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, local.container, false)
}

func TestManagedWorkspaceDefaultAndIndependentInstances(t *testing.T) {
	t.Parallel()
	o, ctx := managedTeam(t, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Agent.Directory}, nil
	}), nil, "")
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(b)
	if a.Directory() == b.Directory() || !filepath.IsAbs(a.Directory()) {
		t.Fatal("instances did not receive separate absolute directories")
	}
	assertWorkspaceExists(t, a.Directory(), true)
	h, err := a.Message(ctx, "directory")
	if err != nil {
		t.Fatal(err)
	}
	r, err := h.Wait(ctx)
	if err != nil || r.Text != a.Directory() {
		t.Fatalf("backend directory: %+v %v", r, err)
	}
	if _, err := contentTestCall(t, ctx, func() (bool, error) { return true, a.Close() }); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, a.Directory(), false)
	assertWorkspaceExists(t, b.Directory(), true)
	if _, err := contentTestCall(t, ctx, func() (bool, error) { return true, o.Close() }); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, b.Directory(), false)
}

func TestManagedWorkspaceDefaultWithSymlinkedTempDirectory(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	physical := workspaceTempDir(t)
	link := filepath.Join(workspaceTempDir(t), "temporary-alias")
	if err := os.Symlink(physical, link); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManagedWorkspaceTempRootHelper$")
	cmd.Env = mergeEnv(os.Environ(), []string{"TMPDIR=" + link, "SDK_WORKSPACE_TEMP_HELPER=1"})
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("symlinked temporary root: %s: %v", output, err)
	}
}

func TestManagedWorkspaceTempRootHelper(t *testing.T) {
	if os.Getenv("SDK_WORKSPACE_TEMP_HELPER") != "1" {
		// The active subprocess owns process-wide state or its harness protocol.
		t.Parallel()

		return
	}
	o, ctx := managedTeam(t, &lifecycleBackend{}, nil, "")
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	physical, err := filepath.EvalSymlinks(a.Directory())
	if err != nil || physical != a.Directory() {
		t.Fatal("default workspace was not canonicalized", physical, err)
	}
	if err := managedClose(t, ctx, a.Close); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, physical, false)
}

func TestManagedWorkspaceDeepCleanupWithLowDescriptorLimit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManagedWorkspaceLowDescriptorHelper$")
	cmd.Env = mergeEnv(os.Environ(), []string{"SDK_WORKSPACE_LOW_FD_ROOT=" + workspaceTempDir(t)})
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("deep cleanup: %s: %v", output, err)
	}
}

func TestManagedWorkspaceLowDescriptorHelper(t *testing.T) {
	root := os.Getenv("SDK_WORKSPACE_LOW_FD_ROOT")
	if root == "" {
		// The active subprocess owns process-wide state or its harness protocol.
		t.Parallel()

		return
	}
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	if limit.Max < 128 {
		t.Skip("descriptor limit is already below the fixture requirement")
	}
	limit.Cur = 128
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, err := (&LocalWorkspaceManager{Root: root}).Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.(*localWorkspace).lease.Close()
	deep := w.Directory()
	for depth := 0; depth < 256; depth++ {
		deep = filepath.Join(deep, "d")
		if err := os.Mkdir(deep, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := managedClose(t, ctx, func() error { return w.Cleanup(ctx) }); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, w.Directory(), false)
}

func TestManagedWorkspaceRecoveryReportsLeaseOpenErrors(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	manager := &LocalWorkspaceManager{Root: workspaceTempDir(t)}
	w, err := manager.Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	local := w.(*localWorkspace)
	if err := local.lease.Close(); err != nil {
		t.Fatal(err)
	}
	leasePath := filepath.Join(local.container, "lease")
	if err := os.Remove(leasePath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(leasePath, 0700); err != nil {
		t.Fatal(err)
	}
	created, recoveryErr := manager.Create(ctx, WorkspaceRequest{})
	if created != nil {
		if err := managedClose(t, ctx, func() error { return created.Cleanup(ctx) }); err != nil {
			t.Error("unexpected allocation cleanup:", err)
		}
	}
	if recoveryErr == nil || created != nil {
		t.Fatal("recognized recovery error was hidden", recoveryErr)
	}
	assertWorkspaceExists(t, w.Directory(), true)
	// Repair the lease; the next creation can recover the abandoned allocation.
	if err := os.Remove(leasePath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(leasePath, nil, 0600); err != nil {
		t.Fatal(err)
	}
	next, err := manager.Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Cleanup(ctx)
	assertWorkspaceExists(t, w.Directory(), false)
}

func TestManagedWorkspaceCustomManagerAndExplicitOverride(t *testing.T) {
	t.Parallel()
	var creates, cleanups atomic.Int32
	dir := workspaceTempDir(t)
	manager := workspaceManagerFunc(func(ctx context.Context, r WorkspaceRequest) (ManagedWorkspace, error) {
		creates.Add(1)
		if r.AgentID == "" || r.RunID == "" || r.Agent != "a" || r.Provider != Codex {
			t.Error("missing manager attribution", r)
		}
		return &managedWorkspaceFixture{dir: dir, cleanup: func(ctx context.Context) error {
			cleanups.Add(1)
			return ctx.Err()
		}}, ctx.Err()
	})
	b := &lifecycleBackend{start: func(_ context.Context, r Request) error {
		if r.Agent.Directory != dir {
			t.Error("manager directory not passed to backend")
		}
		return nil
	}}
	o, ctx := managedTeam(t, b, manager, "")
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := managedClose(t, ctx, a.Close); err != nil {
		t.Fatal(err)
	}
	if err := managedClose(t, ctx, a.Close); err != nil {
		t.Fatal(err)
	}
	if creates.Load() != 1 || cleanups.Load() != 1 {
		t.Fatal("manager lifecycle not exactly once")
	}
	explicit, ctx := managedTeam(t, b, manager, dir)
	a, err = explicit.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := managedClose(t, ctx, a.Close); err != nil {
		t.Fatal(err)
	}
	if creates.Load() != 1 || cleanups.Load() != 1 {
		t.Fatal("explicit directory acquired manager ownership")
	}
	assertWorkspaceExists(t, dir, true)
}

func TestManagedWorkspaceCleanupFollowsBackendAndRunningWork(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	dir := ""
	b := &lifecycleBackend{backendFunc: func(ctx context.Context, r Request, _ func(Event)) (Response, error) {
		close(started)
		<-ctx.Done()
		assertWorkspaceExists(t, r.Agent.Directory, true)
		return Response{}, ctx.Err()
	}, start: func(_ context.Context, r Request) error { dir = r.Agent.Directory; return nil },
		close: func(context.Context, string) error {
			assertWorkspaceExists(t, dir, true)
			return os.WriteFile(filepath.Join(dir, "last-output"), []byte("done"), 0600)
		}}
	o, ctx := managedTeam(t, b, &LocalWorkspaceManager{Root: workspaceTempDir(t)}, "")
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.Message(ctx, "work"); err != nil {
		t.Fatal(err)
	}
	contentTestReady(t, ctx, started)
	if _, err := contentTestCall(t, ctx, func() (bool, error) { return true, a.Close() }); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, dir, false)
}

func TestManagedWorkspaceFailureCleanupAndErrorPropagation(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"create", "start", "invalid-directory", "nil-handle"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			failure := errors.New("startup failure")
			var creates, cleanups, starts atomic.Int32
			dir := workspaceTempDir(t)
			manager := workspaceManagerFunc(func(context.Context, WorkspaceRequest) (ManagedWorkspace, error) {
				creates.Add(1)
				w := &managedWorkspaceFixture{dir: dir, cleanup: func(cleanup context.Context) error {
					cleanups.Add(1)
					if cleanup.Err() != nil {
						t.Error("cleanup inherited startup cancellation")
					}
					return nil
				}}
				switch phase {
				case "create":
					cancel()
					return w, failure
				case "invalid-directory":
					w.dir = "relative"
				case "nil-handle":
					return nil, nil
				}
				return w, nil
			})
			b := &lifecycleBackend{start: func(context.Context, Request) error { starts.Add(1); return failure }}
			o, _ := managedTeam(t, b, manager, "")
			if _, err := o.Start(ctx, "a"); err == nil {
				t.Fatal("startup succeeded")
			}
			wantCleanups := int32(1)
			if phase == "nil-handle" {
				wantCleanups = 0
			}
			if creates.Load() != 1 || cleanups.Load() != wantCleanups {
				t.Fatal("partial allocation not cleaned")
			}
			if (starts.Load() == 1) != (phase == "start") {
				t.Fatal("backend started before valid allocation")
			}
		})
	}
}

func TestManagedWorkspaceTeamCloseCancelsAllocation(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	var cleaned atomic.Bool
	manager := workspaceManagerFunc(func(ctx context.Context, _ WorkspaceRequest) (ManagedWorkspace, error) {
		close(entered)
		<-ctx.Done()
		return &managedWorkspaceFixture{cleanup: func(ctx context.Context) error { cleaned.Store(true); return ctx.Err() }}, ctx.Err()
	})
	o, ctx := managedTeam(t, &lifecycleBackend{}, manager, "")
	result := make(chan error, 1)
	go func() { _, err := o.Start(ctx, "a"); result <- err }()
	contentTestReady(t, ctx, entered)
	if _, err := contentTestCall(t, ctx, func() (bool, error) { return true, o.Close() }); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !cleaned.Load() {
		t.Fatal("cancelled allocation not cleaned")
	}
}

func TestManagedWorkspaceFailedBackendClosePreservesFiles(t *testing.T) {
	t.Parallel()
	failure := errors.New("backend still running")
	o, ctx := managedTeam(t, &lifecycleBackend{close: func(context.Context, string) error { return failure }}, &LocalWorkspaceManager{Root: workspaceTempDir(t)}, "", failure)
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := managedClose(t, ctx, a.Close); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, a.Directory(), true)
	if err := managedClose(t, ctx, o.Close); !errors.Is(err, failure) {
		t.Fatal("team lost backend close error", err)
	}
	// This fixture owns no processes; release its preserved handle explicitly.
	if err := a.c.workspace.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestManagedWorkspaceCleanupFailureReachesTeamClose(t *testing.T) {
	t.Parallel()
	failure := errors.New("cleanup failed")
	manager := workspaceManagerFunc(func(context.Context, WorkspaceRequest) (ManagedWorkspace, error) {
		return &managedWorkspaceFixture{dir: workspaceTempDir(t), cleanup: func(context.Context) error { return failure }}, nil
	})
	o, ctx := managedTeam(t, &lifecycleBackend{}, manager, "", failure)
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := managedClose(t, ctx, a.Close); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if err := managedClose(t, ctx, o.Close); !errors.Is(err, failure) {
		t.Fatal("team lost workspace cleanup error", err)
	}
}

func TestManagedWorkspaceGitWorktreeAndPreserve(t *testing.T) {
	t.Parallel()

	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required for the worktree fixture")
	}
	for _, preserve := range []bool{false, true} {
		t.Run(map[bool]string{false: "remove", true: "preserve"}[preserve], func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			source := workspaceTempDir(t)
			workspaceGit(t, ctx, source, "init", "-q")
			workspaceGit(t, ctx, source, "config", "user.email", "fixture@example.invalid")
			workspaceGit(t, ctx, source, "config", "user.name", "Fixture")
			if err := os.WriteFile(filepath.Join(source, "tracked"), []byte("base"), 0600); err != nil {
				t.Fatal(err)
			}
			workspaceGit(t, ctx, source, "add", ".")
			workspaceGit(t, ctx, source, "commit", "-qm", "base")
			base := workspaceGit(t, ctx, source, "rev-parse", "HEAD")
			manager := &LocalWorkspaceManager{Root: workspaceTempDir(t), SourceDirectory: source, Preserve: preserve}
			o, ctx := managedTeam(t, &lifecycleBackend{}, manager, "")
			a, err := o.Start(ctx, "a")
			if err != nil {
				t.Fatal(err)
			}
			dir := a.Directory()
			if got := workspaceGit(t, ctx, dir, "rev-parse", "HEAD"); got != base {
				t.Fatal("wrong source commit", got)
			}
			if err := os.WriteFile(filepath.Join(dir, "tracked"), []byte("agent"), 0600); err != nil {
				t.Fatal(err)
			}
			workspaceGit(t, ctx, dir, "add", ".")
			workspaceGit(t, ctx, dir, "commit", "-qm", "agent output")
			if err := os.WriteFile(filepath.Join(dir, "untracked"), []byte("output"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := managedClose(t, ctx, a.Close); err != nil {
				t.Fatal(err)
			}
			assertWorkspaceExists(t, dir, preserve)
			if got := workspaceGit(t, ctx, source, "rev-parse", "HEAD"); got != base {
				t.Fatal("changed source HEAD")
			}
			listed := workspaceGit(t, ctx, source, "worktree", "list", "--porcelain")
			if strings.Contains(listed, dir) != preserve {
				t.Fatal("incorrect Git worktree registration", listed)
			}
			if preserve {
				// Another manager must also respect the persisted preservation policy.
				w, err := (&LocalWorkspaceManager{Root: manager.Root}).Create(ctx, WorkspaceRequest{})
				if err != nil {
					t.Fatal(err)
				}
				defer w.Cleanup(ctx)
				assertWorkspaceExists(t, dir, true)
				workspaceGit(t, ctx, source, "worktree", "remove", "--force", dir)
			}
		})
	}
}

func TestManagedWorkspaceForkGetsIndependentDirectory(t *testing.T) {
	t.Parallel()
	b := newForkTestBackend()
	o, ctx := managedTeam(t, b, &LocalWorkspaceManager{Root: workspaceTempDir(t)}, "")
	a, err := o.Start(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	child, _, err := o.Fork(ctx, a, allowFork(a))
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.KeepAlive(child)
	if child.Directory() == a.Directory() {
		t.Fatal("managed fork reused source workspace")
	}
	if err := managedClose(t, ctx, a.Close); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, child.Directory(), true)
}

func TestManagedWorkspaceWrappersReuseUntilTeamClose(t *testing.T) {
	t.Parallel()
	o, ctx := managedTeam(t, backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
		return Response{Text: r.Agent.Directory}, nil
	}), &LocalWorkspaceManager{Root: workspaceTempDir(t)}, "")
	first, err := contentTestRun(t, ctx, o, "a", "first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := contentTestRun(t, ctx, o, "a", "second")
	if err != nil {
		t.Fatal(err)
	}
	if first.AgentID != second.AgentID || first.Text != second.Text {
		t.Fatal("wrapper allocated per message instead of per instance")
	}
	assertWorkspaceExists(t, first.Text, true)
	if _, err := contentTestCall(t, ctx, func() (bool, error) { return true, o.Close() }); err != nil {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, first.Text, false)
}

func TestManagedWorkspaceInvalidGitSourceDoesNotAllocate(t *testing.T) {
	t.Parallel()
	root := workspaceTempDir(t)
	manager := &LocalWorkspaceManager{Root: root, SourceDirectory: workspaceTempDir(t)}
	o, ctx := managedTeam(t, &lifecycleBackend{}, manager, "")
	if _, err := o.Start(ctx, "a"); err == nil {
		t.Fatal("non-Git source accepted")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatal("invalid source left allocation", entries, err)
	}
}

func TestManagedWorkspaceRecoveryAndLiveLease(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root := workspaceTempDir(t)
	m := &LocalWorkspaceManager{Root: root}
	live, err := m.Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer live.Cleanup(ctx)
	// The helper exits without Cleanup, releasing its lease as an app crash does.
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManagedWorkspaceCrashHelper$")
	cmd.Env = append(os.Environ(), "SDK_WORKSPACE_CRASH_ROOT="+root)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash helper: %s: %v", output, err)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 2 {
		t.Fatal("missing abandoned allocation", entries, err)
	}
	// Unrecognized folders and symlinks are never recovery candidates.
	foreign := filepath.Join(root, "sdk-agent-foreign")
	if err := os.Mkdir(foreign, 0700); err != nil {
		t.Fatal(err)
	}
	w, err := (&LocalWorkspaceManager{Root: root}).Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Cleanup(ctx)
	assertWorkspaceExists(t, live.Directory(), true)
	assertWorkspaceExists(t, foreign, true)
	entries, err = os.ReadDir(root)
	if err != nil || len(entries) != 3 {
		t.Fatal("abandoned allocation not recovered", entries, err)
	}
}

func TestManagedWorkspaceCrashHelper(t *testing.T) {
	root := os.Getenv("SDK_WORKSPACE_CRASH_ROOT")
	if root == "" {
		// The active subprocess owns process-wide state or its harness protocol.
		t.Parallel()

		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	w, err := (&LocalWorkspaceManager{Root: root}).Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w.Directory(), "output"), []byte("abandoned"), 0600); err != nil {
		t.Fatal(err)
	}
	runtime.KeepAlive(w)
	os.Exit(0)
}

func TestManagedWorkspaceInheritedLeaseProtectsSurvivingHarness(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	manager := &LocalWorkspaceManager{Root: workspaceTempDir(t)}
	w, err := manager.Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	local := w.(*localWorkspace)
	defer local.lease.Close()
	conn, err := openConnection(os.Args[0], []string{"-test.run=^TestManagedWorkspaceLeaseHarness$"},
		append(os.Environ(), "SDK_WORKSPACE_LEASE_HARNESS=1"), w.Directory(), false, 0, nil, local.lease)
	if err != nil {
		t.Fatal(err)
	}
	contentTestCleanup(t, cancel, func() error { conn.close(); return nil })
	select {
	case <-conn.events:
	case <-ctx.Done():
		t.Fatal("harness did not become ready", ctx.Err())
	}
	// Simulate the host dropping its descriptor while its native process survives.
	if err := local.lease.Close(); err != nil {
		t.Fatal(err)
	}
	live, err := manager.Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer live.Cleanup(ctx)
	assertWorkspaceExists(t, w.Directory(), true)
	if err := managedClose(t, ctx, func() error { conn.close(); return nil }); err != nil {
		t.Fatal(err)
	}
	next, err := manager.Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer next.Cleanup(ctx)
	assertWorkspaceExists(t, w.Directory(), false)
}

func TestManagedWorkspaceLeaseHarness(t *testing.T) {
	if os.Getenv("SDK_WORKSPACE_LEASE_HARNESS") != "1" {
		// The active subprocess owns process-wide state or its harness protocol.
		t.Parallel()

		return
	}
	lease := os.NewFile(3, "workspace-lease")
	if _, err := lease.Stat(); err != nil {
		t.Fatal(err)
	}
	fmt.Println(`{"type":"lease_ready"}`)
	_, _ = io.Copy(io.Discard, os.Stdin)
	runtime.KeepAlive(lease)
	os.Exit(0)
}

func TestManagedWorkspaceRejectsReplacedContainerAndSymlinkRoot(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	root := workspaceTempDir(t)
	w, err := (&LocalWorkspaceManager{Root: root}).Create(ctx, WorkspaceRequest{})
	if err != nil {
		t.Fatal(err)
	}
	local := w.(*localWorkspace)
	defer local.lease.Close()
	if err := os.Rename(local.container, local.container+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(local.container, 0700); err != nil {
		t.Fatal(err)
	}
	if err := w.Cleanup(ctx); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, local.container, true)
	link := filepath.Join(workspaceTempDir(t), "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	if _, err := (&LocalWorkspaceManager{Root: filepath.Join(link, "child")}).Create(ctx, WorkspaceRequest{}); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	assertWorkspaceExists(t, filepath.Join(root, "child"), false)
}

func TestManagedWorkspaceRejectsSymlinkBeforeParentTraversal(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	base, target := workspaceTempDir(t), workspaceTempDir(t)
	nested := filepath.Join(target, "nested")
	if err := os.Mkdir(nested, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(nested, link); err != nil {
		t.Fatal(err)
	}
	// Construct without filepath.Join, which would erase the parent traversal.
	raw := link + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "allocation"
	w, err := (&LocalWorkspaceManager{Root: raw}).Create(ctx, WorkspaceRequest{})
	if w != nil {
		if cleanupErr := managedClose(t, ctx, func() error { return w.Cleanup(ctx) }); cleanupErr != nil {
			t.Error(cleanupErr)
		}
	}
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal("symlink before parent traversal was accepted", err)
	}
	assertWorkspaceExists(t, filepath.Join(base, "allocation"), false)
	assertWorkspaceExists(t, filepath.Join(target, "allocation"), false)
}
