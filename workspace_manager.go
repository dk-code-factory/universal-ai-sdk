package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// WorkspaceRequest identifies one agent instance, including wrapper and fork
// instances. Names are labels, not filesystem paths. Managers may be shared by
// orchestrators and must support concurrent Create calls.
type WorkspaceRequest struct {
	ForkLineage
	RunID, AgentID, Agent string
	Provider              Provider
}

// WorkspaceManager allocates working directories before backend initialization.
// Return a nonnil handle even on error when partial resources need cleanup.
// Honor ctx, and do not start agent/model work. The SDK calls Cleanup on startup
// failure or after successful backend shutdown; it never cleans explicit
// AgentConfig.Directory overrides. Custom managers own their recovery policy.
type WorkspaceManager interface {
	Create(context.Context, WorkspaceRequest) (ManagedWorkspace, error)
}

// ManagedWorkspace owns one allocation. Directory must return a stable, existing,
// absolute directory without symlink components on successful creation. Cleanup
// must honor ctx, be idempotent, and remove only resources this handle owns.
// Cleanup may discard agent output: persist wanted results before closing agents.
type ManagedWorkspace interface {
	Directory() string
	Cleanup(context.Context) error
}

// LocalWorkspaceManager allocates a private folder for each agent instance.
// Configure it before use; it can be shared by concurrent orchestrators.
type LocalWorkspaceManager struct {
	// Root defaults to a per-user directory under os.TempDir. Missing directories
	// are created. Existing roots must be plain directories without symlinks.
	Root string
	// SourceDirectory, when set, creates a detached Git worktree at source HEAD
	// instead of an empty folder. The source must be an existing absolute checkout.
	SourceDirectory string
	// Preserve keeps allocations, including during abandoned-workspace recovery.
	// The default removes all owned files, including uncommitted agent changes.
	Preserve bool
}

const managedWorkspaceMarker = "universal-ai-sdk-agent-workspace-v1"

type localWorkspaceRecord struct {
	Marker, ID, Source string
	Request            WorkspaceRequest
	Preserve           bool
}

type localWorkspace struct {
	gate                    chan struct{}
	root, container, dir    string
	rootInfo, containerInfo os.FileInfo
	lease                   *os.File
	record                  localWorkspaceRecord
	cleaned                 bool
}

func (m *LocalWorkspaceManager) Create(ctx context.Context, request WorkspaceRequest) (ManagedWorkspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	source := ""
	if m.SourceDirectory != "" {
		var err error
		source, _, err = workspaceDirectory(m.SourceDirectory)
		if err != nil {
			return nil, err
		}
		if _, err = managedWorkspaceGit(ctx, source, "rev-parse", "--verify", "HEAD"); err != nil {
			return nil, err
		}
	}
	root := m.Root
	if root == "" {
		// System temporary paths may contain trusted aliases (for example /var
		// or a symlinked TMPDIR). Explicit caller paths retain strict validation.
		temporary, err := filepath.EvalSymlinks(os.TempDir())
		if err != nil {
			return nil, err
		}
		root = filepath.Join(temporary, fmt.Sprintf("universal-ai-sdk-workspaces-%d", os.Getuid()))
	}
	root, err := localWorkspaceRoot(root)
	if err != nil {
		return nil, err
	}
	if err = makeWorkspaceRoot(root); err != nil {
		return nil, err
	}
	root, rootInfo, err := workspaceDirectory(root)
	if err != nil {
		return nil, err
	}
	if err = recoverLocalWorkspaces(ctx, root, rootInfo); err != nil {
		return nil, err
	}
	container, err := os.MkdirTemp(root, "sdk-agent-")
	if err != nil {
		return nil, err
	}
	w := &localWorkspace{gate: make(chan struct{}, 1), root: root, rootInfo: rootInfo, container: container,
		dir: filepath.Join(container, "work"), record: localWorkspaceRecord{Marker: managedWorkspaceMarker,
			ID: filepath.Base(container), Source: source, Request: request, Preserve: m.Preserve}}
	w.containerInfo, err = os.Lstat(container)
	if err != nil {
		return w, err
	}
	w.lease, err = os.OpenFile(filepath.Join(container, "lease"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return w, err
	}
	locked, err := tryWorkspaceLock(w.lease)
	if err != nil || !locked {
		return w, errors.Join(err, typed(ErrOwnershipConflict, "cannot lock new workspace"))
	}
	data, err := json.Marshal(w.record)
	if err == nil {
		// Publish the recovery record only after holding the lifetime lease. A
		// concurrent manager never treats an initializing allocation as abandoned.
		err = os.WriteFile(filepath.Join(container, "record.tmp"), data, 0600)
	}
	if err == nil {
		err = os.Rename(filepath.Join(container, "record.tmp"), filepath.Join(container, "record.json"))
	}
	if err != nil {
		return w, err
	}
	if source == "" {
		err = os.Mkdir(w.dir, 0700)
	} else {
		_, err = managedWorkspaceGit(ctx, source, "worktree", "add", "--detach", w.dir, "HEAD")
	}
	if err == nil {
		err = ctx.Err()
	}
	return w, err
}

// Check the original spelling before normalization can erase symlink/.. pairs.
// Missing components are allowed because this manager creates its own root.
func localWorkspaceRoot(path string) (string, error) {
	if !filepath.IsAbs(path) {
		cwd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		path = cwd + string(os.PathSeparator) + path
	}
	volume := filepath.VolumeName(path)
	walked := volume + string(os.PathSeparator)
	for _, component := range strings.Split(filepath.ToSlash(path[len(volume):]), "/") {
		switch component {
		case "", ".":
			continue
		case "..":
			walked = filepath.Dir(walked)
			continue
		}
		walked = filepath.Join(walked, component)
		info, err := os.Lstat(walked)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", typed(ErrOwnershipConflict, "workspace root must contain only plain directories")
		}
	}
	return filepath.Clean(path), nil
}

// Validate the existing ancestor before creating children, so rejected symlink
// roots do not cause creation through the symlink as a side effect.
func makeWorkspaceRoot(path string) error {
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		if err = makeWorkspaceRoot(filepath.Dir(path)); err != nil {
			return err
		}
		if err = os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	_, _, err := workspaceDirectory(path)
	return err
}

func (w *localWorkspace) Directory() string { return w.dir }

func (w *localWorkspace) Cleanup(ctx context.Context) error {
	select {
	case w.gate <- struct{}{}:
		defer func() { <-w.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if w.cleaned {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !w.record.Preserve {
		if err := w.remove(ctx); err != nil {
			return err
		}
	}
	w.cleaned = true
	if w.lease != nil {
		// Close rather than LOCK_UN: inherited native descriptors must continue
		// holding the same lease if a host exits before its harness does.
		return w.lease.Close()
	}
	return nil
}

func (w *localWorkspace) remove(ctx context.Context) error {
	root, info, err := workspaceDirectory(w.root)
	if err != nil || root != w.root || !os.SameFile(w.rootInfo, info) {
		return typed(ErrOwnershipConflict, "managed workspace root was replaced")
	}
	container, info, err := workspaceDirectory(w.container)
	if err != nil || container != w.container || !os.SameFile(w.containerInfo, info) {
		return typed(ErrOwnershipConflict, "managed workspace container was replaced")
	}
	if w.record.Source != "" {
		// A failed/cancelled add may have registered a worktree before reporting
		// an error. Query Git instead of assuming creation was all-or-nothing.
		output, err := managedWorkspaceGit(ctx, w.record.Source, "worktree", "list", "--porcelain", "-z")
		if err != nil {
			return err
		}
		for _, field := range strings.Split(string(output), "\x00") {
			if field == "worktree "+w.dir {
				if _, err = managedWorkspaceGit(ctx, w.record.Source, "worktree", "remove", "--force", w.dir); err != nil {
					return err
				}
				break
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Keep ownership metadata and the lease until all workspace content is gone,
	// so cancellation or a crash during a large deletion remains recoverable.
	entries, err := os.ReadDir(w.container)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() == "record.json" || entry.Name() == "lease" {
			continue
		}
		if err := removeWorkspaceTree(ctx, filepath.Join(w.container, entry.Name())); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, name := range []string{"record.json", "lease"} {
		if err := os.Remove(filepath.Join(w.container, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return os.Remove(w.container)
}

// Observe cancellation between filesystem operations and bound each directory
// batch. Individual filesystem calls still depend on the underlying OS/storage.
func removeWorkspaceTree(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.Remove(path)
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		directory, err := os.Open(path)
		if err != nil {
			return err
		}
		entries, readErr := directory.ReadDir(64)
		// Close before descending: descriptor usage must not grow with depth.
		closeErr := directory.Close()
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		if len(entries) == 0 {
			break
		}
		for _, entry := range entries {
			if err := removeWorkspaceTree(ctx, filepath.Join(path, entry.Name())); err != nil {
				return err
			}
		}
		// Reopen at the beginning of the now-smaller directory for the next
		// batch, without retaining any ancestor descriptors during recursion.
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Remove(path)
}

func managedWorkspaceGit(ctx context.Context, source string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", source}, args...)...)
	configureProcess(cmd)
	cmd.Cancel = func() error { killProcess(cmd); return nil }
	cmd.WaitDelay = time.Second
	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("managed workspace git %s: %w", args[0], err)
	}
	return output, nil
}

func recoverLocalWorkspaces(ctx context.Context, root string, rootInfo os.FileInfo) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "sdk-agent-") {
			continue
		}
		container := filepath.Join(root, entry.Name())
		data, err := os.ReadFile(filepath.Join(container, "record.json"))
		if err != nil {
			continue // Unrecognized folders remain caller-owned.
		}
		var record localWorkspaceRecord
		if json.Unmarshal(data, &record) != nil || record.Marker != managedWorkspaceMarker || record.ID != entry.Name() || record.Preserve {
			continue
		}
		lease, err := os.OpenFile(filepath.Join(container, "lease"), os.O_RDWR, 0)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				// Successful concurrent cleanup removes the record before the lease.
				if _, recordErr := os.Lstat(filepath.Join(container, "record.json")); errors.Is(recordErr, os.ErrNotExist) {
					continue
				}
			}
			return fmt.Errorf("recover workspace %s lease: %w", record.ID, err)
		}
		locked, err := tryWorkspaceLock(lease)
		if err != nil || !locked {
			lease.Close()
			if err != nil {
				return err
			}
			continue
		}
		info, err := os.Lstat(container)
		if err == nil {
			w := &localWorkspace{gate: make(chan struct{}, 1), root: root, rootInfo: rootInfo,
				container: container, containerInfo: info, dir: filepath.Join(container, "work"), lease: lease, record: record}
			err = w.Cleanup(ctx)
		}
		// Close also on failure; a later startup can explicitly retry recovery.
		lease.Close()
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("recover workspace %s: %w", record.ID, err)
		}
	}
	return nil
}
