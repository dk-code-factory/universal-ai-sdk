package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type SessionLogFormats uint8

const (
	SessionLogSDK SessionLogFormats = 1 << iota
	SessionLogNative
)

type SessionLogErrorPolicy uint8

const (
	SessionLogReturnError SessionLogErrorPolicy = iota
	SessionLogReportAndContinue
)

type SessionLogFileOptions struct {
	// Zero selects SDK JSONL. Native requires a reviewed backend exporter.
	Formats SessionLogFormats
	// Empty uses {run_id}/{agent}/{agent_id}.{format}.
	Pattern string
}

type FileSessionLogOptions struct {
	Root string
	SessionLogFileOptions
	// Select is called outside manager locks. Nil options discard this session.
	// The callback must be concurrency-safe. Its returned options replace defaults.
	Select        func(SessionLogMetadata) (*SessionLogFileOptions, error)
	FlushInterval time.Duration // Zero means one minute.
	BufferLimit   int           // Aggregate SDK bytes across all sessions; zero means 1 MiB.
	ErrorPolicy   SessionLogErrorPolicy
	// OnError runs outside locks, once per failed sink. Keep it quick and do not
	// synchronously close the failing handle from this callback.
	OnError func(SessionLogMetadata, error)
}

type logTimer interface{ Stop() bool }
type logClock interface {
	Now() time.Time
	AfterFunc(time.Duration, func()) logTimer
}
type realLogClock struct{}

func (realLogClock) Now() time.Time                               { return time.Now() }
func (realLogClock) AfterFunc(d time.Duration, f func()) logTimer { return time.AfterFunc(d, f) }

// FileSessionLogManager writes private files, reserving names exclusively. It
// retains no closed handles and needs no Close. Configuration is copied at New.
type FileSessionLogManager struct {
	options  FileSessionLogOptions
	clock    logClock
	mu       sync.Mutex
	sessions map[*fileSessionLog]struct{}
	bytes    int
}

type fileSessionLog struct {
	manager                        *FileSessionLogManager
	metadata                       SessionLogMetadata
	exporter                       NativeSessionExporter
	sdk                            *os.File
	nativeDir                      *sessionLogDirectory
	nativeName                     string
	buffer                         []byte
	sdkDirty                       bool
	sequence, generation, exported uint64
	timer                          *sessionLogTimer
	failure                        error
	closing, closed                bool
	syncMu                         sync.Mutex
	closeOnce                      sync.Once
	closeErr                       error
}
type sessionLogTimer struct{ timer logTimer }
type sessionLogFailure struct {
	metadata SessionLogMetadata
	err      error
}

func NewFileSessionLogManager(options FileSessionLogOptions) (*FileSessionLogManager, error) {
	if options.Root == "" {
		return nil, fmt.Errorf("%w: root directory is required", ErrSessionLog)
	}
	if options.FlushInterval < 0 || options.BufferLimit < 0 || options.ErrorPolicy > SessionLogReportAndContinue {
		return nil, fmt.Errorf("%w: invalid file options", ErrSessionLog)
	}
	root, err := filepath.Abs(options.Root)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid root", ErrSessionLog)
	}
	options.Root = root
	if options.FlushInterval == 0 {
		options.FlushInterval = time.Minute
	}
	if options.BufferLimit == 0 {
		options.BufferLimit = 1 << 20
	}
	if _, err := sessionLogPath(options.SessionLogFileOptions, SessionLogMetadata{}, "sdk.jsonl"); err != nil {
		return nil, err
	}
	return &FileSessionLogManager{options: options, clock: realLogClock{}, sessions: make(map[*fileSessionLog]struct{})}, nil
}

// Encode each unsafe byte rather than replacing it: distinct labels such as
// a/b, a_b and a%2Fb must remain distinct. Empty labels have a reserved spelling.
func sessionLogComponent(s string) string {
	if s == "" {
		return "%empty"
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}
func sessionLogPath(options SessionLogFileOptions, meta SessionLogMetadata, format string) (string, error) {
	if options.Formats & ^(SessionLogSDK|SessionLogNative) != 0 {
		return "", fmt.Errorf("%w: invalid formats", ErrSessionLog)
	}
	pattern := options.Pattern
	if pattern == "" {
		pattern = "{run_id}/{agent}/{agent_id}.{format}"
	}
	path := strings.NewReplacer("{run_id}", sessionLogComponent(meta.RunID), "{agent_id}", sessionLogComponent(meta.AgentID), "{agent}", sessionLogComponent(meta.Agent), "{provider}", sessionLogComponent(string(meta.Provider)), "{model}", sessionLogComponent(meta.Model), "{format}", format).Replace(pattern)
	if filepath.IsAbs(path) || strings.ContainsAny(path, "{}\\\x00") {
		return "", fmt.Errorf("%w: invalid filename pattern", ErrSessionLog)
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("%w: unsafe filename pattern", ErrSessionLog)
		}
	}
	return path, nil
}

func (m *FileSessionLogManager) Open(ctx context.Context, request SessionLogRequest) (SessionLog, error) {
	options := m.options.SessionLogFileOptions
	var err error
	if m.options.Select != nil {
		var selected *SessionLogFileOptions
		selected, err = m.options.Select(request.Metadata)
		if err == nil && selected == nil {
			return discardSessionLog{}, nil
		}
		if selected != nil {
			options = *selected
		}
	}
	s := &fileSessionLog{manager: m, metadata: request.Metadata, exporter: request.NativeExporter}
	if err == nil {
		err = ctx.Err()
	}
	if options.Formats == 0 {
		options.Formats = SessionLogSDK
	}
	if err == nil {
		_, err = sessionLogPath(options, request.Metadata, "sdk.jsonl")
	}
	if err == nil && options.Formats&SessionLogNative != 0 && s.exporter == nil {
		err = typed(ErrUnsupportedFeature, "native session export is unsupported by this backend")
	}
	// Reserve all selected paths before exposing the handle. O_EXCL prevents
	// collisions across managers and processes, including after a prior close.
	var created []struct {
		dir  *sessionLogDirectory
		name string
	}
	if err == nil {
		for _, format := range []struct {
			flag SessionLogFormats
			name string
		}{{SessionLogSDK, "sdk.jsonl"}, {SessionLogNative, "native.json"}} {
			if options.Formats&format.flag == 0 {
				continue
			}
			var relative string
			relative, err = sessionLogPath(options, request.Metadata, format.name)
			if err != nil {
				break
			}
			var dir *sessionLogDirectory
			dir, err = openSessionLogDirectory(m.options.Root, filepath.Dir(relative))
			if err != nil {
				break
			}
			name := filepath.Base(relative)
			var file *os.File
			file, err = dir.create(name)
			if err != nil {
				dir.close()
				break
			}
			created = append(created, struct {
				dir  *sessionLogDirectory
				name string
			}{dir, name})
			if format.flag == SessionLogSDK {
				s.sdk = file
			} else {
				s.nativeDir, s.nativeName = dir, name
				err = file.Close()
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		if s.sdk != nil {
			_ = s.sdk.Close()
		}
		for _, entry := range created {
			_ = entry.dir.remove(entry.name)
			entry.dir.close()
		}
		wrapped := fmt.Errorf("%w: open: %w", ErrSessionLog, err)
		m.report([]sessionLogFailure{{request.Metadata, wrapped}})
		if m.options.ErrorPolicy == SessionLogReportAndContinue {
			return discardSessionLog{}, nil
		}
		return nil, wrapped
	}
	for _, entry := range created {
		if entry.dir != s.nativeDir {
			entry.dir.close()
		}
	}
	m.mu.Lock()
	m.sessions[s] = struct{}{}
	m.mu.Unlock()
	data, _ := json.Marshal(request.Metadata)
	if err = s.Record(SessionLogRecord{Type: "session", Data: data}); err != nil {
		_ = s.Close(ctx)
		return nil, err
	}
	return s, nil
}

func (m *FileSessionLogManager) report(failures []sessionLogFailure) {
	if m.options.OnError != nil {
		for _, f := range failures {
			m.options.OnError(f.metadata, f.err)
		}
	}
}

// Caller holds manager.mu. No callback is called while holding this lock.
func (s *fileSessionLog) failLocked(err error, failures *[]sessionLogFailure) {
	if err == nil || s.failure != nil {
		return
	}
	s.failure = fmt.Errorf("%w: %w", ErrSessionLog, err)
	s.manager.bytes -= len(s.buffer)
	s.buffer = nil
	if s.timer != nil {
		s.timer.timer.Stop()
		s.timer = nil
	}
	*failures = append(*failures, sessionLogFailure{s.metadata, s.failure})
}
func (s *fileSessionLog) errLocked() error {
	if s.manager.options.ErrorPolicy == SessionLogReportAndContinue {
		return nil
	}
	return s.failure
}
func (s *fileSessionLog) scheduleLocked() {
	if s.timer != nil || s.closing || s.failure != nil || (!s.sdkDirty && s.generation == s.exported) {
		return
	}
	pending := &sessionLogTimer{}
	s.timer = pending
	pending.timer = s.manager.clock.AfterFunc(s.manager.options.FlushInterval, func() {
		s.manager.mu.Lock()
		active := s.timer == pending && !s.closing
		if active {
			s.timer = nil
		}
		s.manager.mu.Unlock()
		if active {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = s.Sync(ctx)
		}
	})
}
func (s *fileSessionLog) flushSDKLocked(failures *[]sessionLogFailure) {
	if s.failure != nil || s.sdk == nil || !s.sdkDirty {
		return
	}
	if len(s.buffer) > 0 {
		err := checkpointWriteAll(s.sdk, s.buffer)
		s.manager.bytes -= len(s.buffer)
		s.buffer = nil
		if err != nil {
			s.failLocked(err, failures)
			return
		}
	}
	if err := s.sdk.Sync(); err != nil {
		s.failLocked(err, failures)
		return
	}
	s.sdkDirty = false
	if s.generation == s.exported && s.timer != nil {
		s.timer.timer.Stop()
		s.timer = nil
	}
}
func (s *fileSessionLog) Record(record SessionLogRecord) error {
	m := s.manager
	var failures []sessionLogFailure
	m.mu.Lock()
	if s.closed || s.closing || s.failure != nil {
		err := s.errLocked()
		m.mu.Unlock()
		return err
	}
	if s.sdk == nil {
		m.mu.Unlock()
		return nil
	}
	s.sequence++
	record.Version = 1
	record.Sequence = s.sequence
	record.Time = m.clock.Now().UTC()
	data, err := json.Marshal(record)
	if err != nil {
		s.failLocked(errors.New("invalid SDK log record"), &failures)
	} else {
		data = append(data, '\n')
		if len(data) > m.options.BufferLimit-m.bytes {
			for sink := range m.sessions {
				sink.flushSDKLocked(&failures)
			}
		}
		if s.failure == nil {
			s.sdkDirty = true
			if len(data) > m.options.BufferLimit {
				if err = checkpointWriteAll(s.sdk, data); err == nil {
					err = s.sdk.Sync()
				}
				if err != nil {
					s.failLocked(err, &failures)
				} else {
					s.sdkDirty = false
				}
			} else {
				s.buffer = append(s.buffer, data...)
				m.bytes += len(data)
			}
			s.scheduleLocked()
		}
	}
	err = s.errLocked()
	m.mu.Unlock()
	m.report(failures)
	return err
}
func (s *fileSessionLog) NativeHistoryDirty() {
	m := s.manager
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.nativeDir == nil || s.closing || s.failure != nil {
		return
	}
	s.generation++
	s.scheduleLocked()
}
func (s *fileSessionLog) Err() error {
	s.manager.mu.Lock()
	defer s.manager.mu.Unlock()
	return s.errLocked()
}
func (s *fileSessionLog) Sync(ctx context.Context) error { return s.sync(ctx, false) }
func (s *fileSessionLog) sync(ctx context.Context, closing bool) error {
	s.syncMu.Lock()
	m := s.manager
	var failures []sessionLogFailure
	m.mu.Lock()
	if s.closed || s.closing && !closing {
		err := s.errLocked()
		m.mu.Unlock()
		s.syncMu.Unlock()
		return err
	}
	if s.timer != nil {
		s.timer.timer.Stop()
		s.timer = nil
	}
	s.flushSDKLocked(&failures)
	generation := s.generation
	export := s.failure == nil && s.nativeDir != nil && generation != s.exported
	m.mu.Unlock()
	var err error
	if export {
		err = s.export(ctx)
		// Exporters' error strings may contain protocol details or credentials.
		if err != nil {
			err = errors.New("native session export failed")
		}
	}
	m.mu.Lock()
	if err != nil {
		s.failLocked(err, &failures)
	} else if export {
		s.exported = generation
	}
	s.scheduleLocked()
	err = s.errLocked()
	m.mu.Unlock()
	s.syncMu.Unlock()
	m.report(failures)
	return err
}
func (s *fileSessionLog) export(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, name, err := s.nativeDir.temp()
	if err != nil {
		return err
	}
	defer s.nativeDir.remove(name)
	if err = s.exporter(ctx, file); err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return err
	}
	if err = s.nativeDir.rename(name, s.nativeName); err != nil {
		return err
	}
	return s.nativeDir.sync()
}
func (s *fileSessionLog) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		m := s.manager
		m.mu.Lock()
		s.closing = true
		if s.timer != nil {
			s.timer.timer.Stop()
			s.timer = nil
		}
		m.mu.Unlock()
		_ = s.sync(ctx, true)
		var failures []sessionLogFailure
		m.mu.Lock()
		if s.sdk != nil {
			s.failLocked(s.sdk.Close(), &failures)
		}
		if s.nativeDir != nil {
			s.failLocked(s.nativeDir.close(), &failures)
		}
		s.closed = true
		delete(m.sessions, s)
		s.closeErr = s.errLocked()
		m.mu.Unlock()
		m.report(failures)
	})
	return s.closeErr
}
