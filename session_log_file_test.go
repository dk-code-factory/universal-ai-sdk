package agents

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeSessionLogClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeSessionLogTimer
}
type fakeSessionLogTimer struct {
	clock   *fakeSessionLogClock
	due     time.Time
	fn      func()
	stopped bool
}

func (c *fakeSessionLogClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeSessionLogClock) AfterFunc(d time.Duration, fn func()) logTimer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeSessionLogTimer{clock: c, due: c.now.Add(d), fn: fn}
	c.timers = append(c.timers, t)
	return t
}
func (t *fakeSessionLogTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	old := t.stopped
	t.stopped = true
	return !old
}
func (c *fakeSessionLogClock) advance(d time.Duration) {
	target := c.Now().Add(d)
	for {
		c.mu.Lock()
		var next *fakeSessionLogTimer
		for _, timer := range c.timers {
			if !timer.stopped && !timer.due.After(target) && (next == nil || timer.due.Before(next.due)) {
				next = timer
			}
		}
		if next == nil {
			c.now = target
			c.mu.Unlock()
			return
		}
		next.stopped = true
		c.now = next.due
		c.mu.Unlock()
		next.fn()
	}
}
func testSessionLogManager(t *testing.T, options FileSessionLogOptions) (*FileSessionLogManager, *fakeSessionLogClock) {
	t.Helper()
	if options.Root == "" {
		options.Root = filepath.Join(t.TempDir(), "logs")
	}
	m, err := NewFileSessionLogManager(options)
	if err != nil {
		t.Fatal(err)
	}
	clock := &fakeSessionLogClock{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
	m.clock = clock
	return m, clock
}
func sessionLogTestMetadata(id string) SessionLogMetadata {
	return SessionLogMetadata{RunID: "run", AgentID: id, Agent: "agent", Provider: OpenCode, Model: "provider/model", Directory: "/work", CreatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
}
func openTestSessionLog(t *testing.T, m *FileSessionLogManager, id string, exporter NativeSessionExporter) *fileSessionLog {
	t.Helper()
	log, err := m.Open(context.Background(), SessionLogRequest{Metadata: sessionLogTestMetadata(id), NativeExporter: exporter})
	if err != nil {
		t.Fatal(err)
	}
	s := log.(*fileSessionLog)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}
func readSessionRecords(t *testing.T, path string) []SessionLogRecord {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 4096), 4<<20)
	var records []SessionLogRecord
	for scanner.Scan() {
		var record SessionLogRecord
		if err = json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if err = scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return records
}
func mustLogRecord(t *testing.T, s SessionLog, text string) {
	t.Helper()
	data, _ := json.Marshal(text)
	if err := s.Record(SessionLogRecord{Type: "test", Data: data}); err != nil {
		t.Fatal(err)
	}
}

func TestSessionLogDiscard(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	var exports atomic.Int32
	log, err := (DiscardSessionLogManager{}).Open(context.Background(), SessionLogRequest{NativeExporter: func(context.Context, io.Writer) error { exports.Add(1); return errors.New("should not run") }})
	if err != nil {
		t.Fatal(err)
	}
	mustLogRecord(t, log, "content")
	log.NativeHistoryDirty()
	if err = log.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = log.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(root)
	if exports.Load() != 0 || len(entries) != 0 || log.Err() != nil {
		t.Fatal("discard performed work")
	}
}

func TestSessionLogCoalescingAndIdle(t *testing.T) {
	t.Parallel()
	m, clock := testSessionLogManager(t, FileSessionLogOptions{})
	s := openTestSessionLog(t, m, "one", nil)
	path := filepath.Join(m.options.Root, "run/agent/one.sdk.jsonl")
	for i := 0; i < 5; i++ {
		clock.advance(10 * time.Second)
		mustLogRecord(t, s, fmt.Sprint(i))
	}
	if info, _ := os.Stat(path); info.Size() != 0 {
		t.Fatal("flushed before first deadline")
	}
	clock.advance(10 * time.Second)
	records := readSessionRecords(t, path)
	if len(records) != 6 {
		t.Fatal("continuous traffic postponed first flush", len(records))
	}
	for i, r := range records {
		if r.Version != 1 || r.Sequence != uint64(i+1) {
			t.Fatal("invalid envelope", r)
		}
	}
	info, _ := os.Stat(path)
	clock.advance(10 * time.Minute)
	after, _ := os.Stat(path)
	if info.ModTime() != after.ModTime() || s.timer != nil {
		t.Fatal("idle session scheduled writes")
	}
	mustLogRecord(t, s, "sync")
	if err := s.Sync(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(readSessionRecords(t, path)) != 7 {
		t.Fatal("explicit sync did not flush")
	}
	mustLogRecord(t, s, "close")
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(readSessionRecords(t, path)) != 8 || m.bytes != 0 || len(m.sessions) != 0 {
		t.Fatal("close did not release buffers/handles")
	}
}

func TestSessionLogAggregatePressureAndOversize(t *testing.T) {
	t.Parallel()
	m, _ := testSessionLogManager(t, FileSessionLogOptions{BufferLimit: 900})
	a := openTestSessionLog(t, m, "a", nil)
	b := openTestSessionLog(t, m, "b", nil)
	mustLogRecord(t, a, strings.Repeat("x", 350))
	mustLogRecord(t, b, strings.Repeat("y", 350))
	if m.bytes > 900 {
		t.Fatal("aggregate limit exceeded", m.bytes)
	}
	path := filepath.Join(m.options.Root, "run/agent/a.sdk.jsonl")
	if info, _ := os.Stat(path); info.Size() == 0 {
		t.Fatal("pressure did not flush another session")
	}
	mustLogRecord(t, a, strings.Repeat("z", 2000))
	records := readSessionRecords(t, path)
	if records[len(records)-1].Sequence != 3 || len(a.buffer) != 0 || m.bytes != 0 {
		t.Fatal("oversized record was buffered or reordered", len(records), m.bytes)
	}
}

func TestSessionLogNativeGenerationAndFinalExport(t *testing.T) {
	t.Parallel()
	m, clock := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogNative}})
	started, release := make(chan struct{}), make(chan struct{})
	var exports atomic.Int32
	s := openTestSessionLog(t, m, "one", func(ctx context.Context, w io.Writer) error {
		n := exports.Add(1)
		if n == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		_, err := fmt.Fprintf(w, `{"generation":%d}`, n)
		return err
	})
	s.NativeHistoryDirty()
	s.NativeHistoryDirty()
	done := make(chan struct{})
	go func() { clock.advance(time.Minute); close(done) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("export never started")
	}
	s.NativeHistoryDirty()
	s.NativeHistoryDirty()
	close(release)
	<-done
	if exports.Load() != 1 || s.generation == s.exported {
		t.Fatal("in-flight changes lost")
	}
	clock.advance(59 * time.Second)
	if exports.Load() != 1 {
		t.Fatal("export postponed/coalesced incorrectly")
	}
	clock.advance(time.Second)
	if exports.Load() != 2 {
		t.Fatal("pending generation not exported")
	}
	clock.advance(5 * time.Minute)
	if exports.Load() != 2 {
		t.Fatal("idle native export")
	}
	s.NativeHistoryDirty()
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if exports.Load() != 3 {
		t.Fatal("final close did not export")
	}
	path := filepath.Join(m.options.Root, "run/agent/one.native.json")
	data, _ := os.ReadFile(path)
	if string(data) != `{"generation":3}` {
		t.Fatal("archive was not replaced", string(data))
	}
	entries, _ := os.ReadDir(filepath.Dir(path))
	if len(entries) != 1 {
		t.Fatal("temporary archive leaked", entries)
	}
}

func TestSessionLogNativeFailurePreservesArchive(t *testing.T) {
	t.Parallel()
	for _, policy := range []SessionLogErrorPolicy{SessionLogReturnError, SessionLogReportAndContinue} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			var calls, reports atomic.Int32
			m, clock := testSessionLogManager(t, FileSessionLogOptions{ErrorPolicy: policy, SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogSDK | SessionLogNative}, OnError: func(_ SessionLogMetadata, err error) {
				if strings.Contains(err.Error(), "secret-export-error") {
					t.Error("export error leaked")
				}
				reports.Add(1)
			}})
			s := openTestSessionLog(t, m, "one", func(_ context.Context, w io.Writer) error {
				n := calls.Add(1)
				if n == 1 {
					_, e := io.WriteString(w, `{"valid":true}`)
					return e
				}
				io.WriteString(w, `{"broken":`)
				return errors.New("secret-export-error")
			})
			s.NativeHistoryDirty()
			if err := s.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(m.options.Root, "run/agent/one.native.json")
			s.NativeHistoryDirty()
			clock.advance(time.Minute)
			if (s.Err() != nil) != (policy == SessionLogReturnError) || reports.Load() != 1 {
				t.Fatal("wrong policy", s.Err(), reports.Load())
			}
			data, _ := os.ReadFile(path)
			if string(data) != `{"valid":true}` {
				t.Fatal("previous archive damaged", string(data))
			}
			s.NativeHistoryDirty()
			_ = s.Record(SessionLogRecord{Type: "ignored"})
			clock.advance(10 * time.Minute)
			if calls.Load() != 2 || reports.Load() != 1 || m.bytes != 0 {
				t.Fatal("failed sink kept accumulating")
			}
			err := s.Close(context.Background())
			if (err != nil) != (policy == SessionLogReturnError) {
				t.Fatal("close policy", err)
			}
			entries, _ := os.ReadDir(filepath.Dir(path))
			if len(entries) != 2 {
				t.Fatal("temporary archive leaked")
			}
		})
	}
}

func TestSessionLogPathsSelectionAndPermissions(t *testing.T) {
	t.Parallel()
	m, _ := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogSDK | SessionLogNative, Pattern: "{provider}/{model}/{run_id}/{agent}.{agent_id}.{format}"}})
	meta := sessionLogTestMetadata("one")
	meta.Agent = "../escape/a_b%"
	meta.Model = "provider/model"
	log, err := m.Open(context.Background(), SessionLogRequest{Metadata: meta, NativeExporter: func(context.Context, io.Writer) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	if err = log.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	var files int
	filepath.Walk(m.options.Root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm()&0077 != 0 {
			t.Error("public permissions", path, info.Mode())
		}
		if !info.IsDir() {
			files++
		}
		return nil
	})
	if files != 2 {
		t.Fatal("missing selected formats", files)
	}
	if _, err = m.Open(context.Background(), SessionLogRequest{Metadata: meta, NativeExporter: func(context.Context, io.Writer) error { return nil }}); !errors.Is(err, ErrSessionLog) {
		t.Fatal("collision overwrote session", err)
	}
	if sessionLogComponent("a/b") == sessionLogComponent("a_b") || sessionLogComponent("a/b") == sessionLogComponent("a%2Fb") {
		t.Fatal("component escaping collided")
	}
}

func TestSessionLogUnsafePathsAndUnsupported(t *testing.T) {
	t.Parallel()
	for _, pattern := range []string{"../out", "/absolute", "a/../../out", "a//b", "a/./b", "{unknown}", "a\\b"} {
		t.Run(pattern, func(t *testing.T) {
			if _, err := NewFileSessionLogManager(FileSessionLogOptions{Root: t.TempDir(), SessionLogFileOptions: SessionLogFileOptions{Pattern: pattern}}); err == nil {
				t.Fatal("unsafe pattern accepted")
			}
		})
	}
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	for _, options := range []FileSessionLogOptions{{Root: filepath.Join(root, "link", "logs")}, {Root: root, SessionLogFileOptions: SessionLogFileOptions{Pattern: "link/log.sdk.jsonl"}}} {
		m, err := NewFileSessionLogManager(options)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = m.Open(context.Background(), SessionLogRequest{Metadata: sessionLogTestMetadata("a")}); err == nil {
			t.Fatal("symlink traversal accepted")
		}
	}
	entries, _ := os.ReadDir(outside)
	if len(entries) != 0 {
		t.Fatal("wrote outside root")
	}
	m, _ := testSessionLogManager(t, FileSessionLogOptions{SessionLogFileOptions: SessionLogFileOptions{Formats: SessionLogNative}})
	if _, err := m.Open(context.Background(), SessionLogRequest{}); !errors.Is(err, ErrUnsupportedFeature) {
		t.Fatal("missing native export not explicit", err)
	}
}

func TestSessionLogSDKWriteFailureAndOpenPolicies(t *testing.T) {
	t.Parallel()
	for _, policy := range []SessionLogErrorPolicy{SessionLogReturnError, SessionLogReportAndContinue} {
		t.Run(fmt.Sprint(policy), func(t *testing.T) {
			var reports atomic.Int32
			m, clock := testSessionLogManager(t, FileSessionLogOptions{ErrorPolicy: policy, OnError: func(SessionLogMetadata, error) { reports.Add(1) }})
			s := openTestSessionLog(t, m, "one", nil)
			_ = s.sdk.Close()
			clock.advance(time.Minute)
			if reports.Load() != 1 || (s.Err() != nil) != (policy == SessionLogReturnError) || m.bytes != 0 {
				t.Fatal("write failure not latched", s.Err(), reports.Load())
			}
			mustFail := policy == SessionLogReturnError
			if err := s.Record(SessionLogRecord{Type: "after failure"}); (err != nil) != mustFail {
				t.Fatal(err)
			}
			err := s.Close(context.Background())
			if (err != nil) != mustFail || reports.Load() != 1 {
				t.Fatal("close changed failure policy", err)
			}
			m2, _ := testSessionLogManager(t, FileSessionLogOptions{ErrorPolicy: policy, Root: filepath.Join(t.TempDir(), "not-directory")})
			if err = os.WriteFile(m2.options.Root, []byte("keep"), 0600); err != nil {
				t.Fatal(err)
			}
			log, err := m2.Open(context.Background(), SessionLogRequest{})
			if (err != nil) != mustFail {
				t.Fatal("open policy", err)
			}
			if !mustFail {
				if _, ok := log.(discardSessionLog); !ok {
					t.Fatal("failed open is not discard")
				}
			}
		})
	}
}

func TestSessionLogSelectedOptionsAreValidated(t *testing.T) {
	t.Parallel()
	for _, options := range []SessionLogFileOptions{{Formats: SessionLogFormats(128)}, {Pattern: "../escape"}, {Formats: SessionLogSDK | SessionLogNative, Pattern: "collision"}} {
		m, _ := testSessionLogManager(t, FileSessionLogOptions{Select: func(SessionLogMetadata) (*SessionLogFileOptions, error) { return &options, nil }})
		_, err := m.Open(context.Background(), SessionLogRequest{NativeExporter: func(context.Context, io.Writer) error { return nil }})
		if !errors.Is(err, ErrSessionLog) {
			t.Fatal("selected invalid options accepted", options, err)
		}
		entries, _ := os.ReadDir(m.options.Root)
		if len(entries) != 0 {
			t.Fatal("failed opening left reserved files", entries)
		}
	}
}
