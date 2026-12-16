package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"time"
)

type FileSourceOptions struct {
	Path      string
	MediaType string
}
type GitFileSourceOptions struct {
	Directory string
	Path      string
	Ref       string
}
type HTTPSourceOptions struct {
	URL       string
	Client    *http.Client
	Headers   http.Header
	MediaType string
}
type fileSource struct{ options FileSourceOptions }

func FileSource(o FileSourceOptions) Source { return fileSource{o} }
func (s fileSource) watchTargets(context.Context) ([]string, []string, error) {
	return []string{s.options.Path}, nil, nil
}
func (s fileSource) Capture(ctx context.Context, r CaptureRequest) (SourceRevision, error) {
	if r.Selector.Revision != "" {
		return SourceRevision{}, ErrInvalidConfig
	}
	if !filepath.IsAbs(s.options.Path) || filepath.Clean(s.options.Path) != s.options.Path || r.Selector.Ref != "" {
		return SourceRevision{}, ErrInvalidConfig
	}
	if e := ctx.Err(); e != nil {
		return SourceRevision{}, e
	}
	uri := (&url.URL{Scheme: "file", Path: s.options.Path}).String()
	revision := SourceRevision{Identity: uri, URI: uri, MediaType: s.options.MediaType}
	f, e := openSourceFile(s.options.Path)
	if os.IsNotExist(e) {
		revision.Absent = true
		return completeCapture(revision), nil
	}
	if e != nil {
		if errors.Is(e, ErrInvalidConfig) {
			return revision, ErrInvalidConfig
		}
		return revision, fmt.Errorf("data: file capture failed")
	}
	defer f.Close()
	info, e := f.Stat()
	if e != nil || !info.Mode().IsRegular() {
		return revision, ErrInvalidConfig
	}
	revision.Content, e = readSource(f, r.MaxBytes)
	if e != nil {
		return revision, e
	}
	return completeCapture(revision), ctx.Err()
}

type gitSource struct{ options GitFileSourceOptions }

func GitFileSource(o GitFileSourceOptions) Source { return gitSource{o} }
func (s gitSource) watchTargets(ctx context.Context) ([]string, []string, error) {
	if !filepath.IsAbs(s.options.Directory) {
		return nil, nil, ErrInvalidConfig
	}
	files := []string{filepath.Join(s.options.Directory, s.options.Path)}
	var trees []string
	for _, name := range []string{"HEAD", "packed-refs", "refs"} {
		b, err := gitOutput(ctx, s.options.Directory, 4096, "rev-parse", "--git-path", name)
		if err != nil {
			return nil, nil, fmt.Errorf("data: git watch metadata unavailable")
		}
		p := strings.TrimSuffix(string(b), "\n")
		if p == "" {
			return nil, nil, ErrInvalidConfig
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(s.options.Directory, p)
		}
		if name == "refs" {
			trees = append(trees, filepath.Clean(p))
		} else {
			files = append(files, filepath.Clean(p))
		}
	}
	return files, trees, nil
}
func (s gitSource) Capture(ctx context.Context, r CaptureRequest) (SourceRevision, error) {
	o := s.options
	if r.Selector.Revision != "" {
		return SourceRevision{}, ErrInvalidConfig
	}
	if !filepath.IsAbs(o.Directory) || o.Path == "" || path.IsAbs(o.Path) || path.Clean(o.Path) != o.Path || o.Path == ".." || strings.HasPrefix(o.Path, "../") || strings.ContainsAny(o.Path, "\\\x00") {
		return SourceRevision{}, ErrInvalidConfig
	}
	ref := r.Selector.Ref
	if ref == "" {
		ref = o.Ref
	}
	if ref == "" {
		ref = "HEAD"
	}
	if strings.HasPrefix(ref, "-") || strings.ContainsRune(ref, 0) {
		return SourceRevision{}, ErrInvalidConfig
	}
	b, e := gitOutput(ctx, o.Directory, 4096, "rev-parse", "--verify", ref+"^{commit}")
	if e != nil {
		return SourceRevision{}, fmt.Errorf("data: git revision unavailable")
	}
	commit := strings.TrimSpace(string(b))
	uri := (&url.URL{Scheme: "git+file", Path: filepath.Join(o.Directory, o.Path)}).String()
	revision := SourceRevision{Identity: uri, URI: uri, MediaType: "text/plain", Origin: map[string]string{"git_commit": commit}}
	b, e = gitOutput(ctx, o.Directory, 4096, "ls-tree", "-z", commit, "--", o.Path)
	if e != nil {
		return revision, fmt.Errorf("data: git tree unavailable")
	}
	if len(b) == 0 {
		revision.Absent = true
		return completeCapture(revision), nil
	}
	revision.Content, e = gitOutput(ctx, o.Directory, sourceLimit(r.MaxBytes), "show", commit+":"+o.Path)
	if e != nil {
		return revision, e
	}
	return completeCapture(revision), nil
}
func gitOutput(ctx context.Context, dir string, max int, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	var out limitedBuffer
	out.max = max
	cmd.Stdout = &out
	cmd.Stderr = io.Discard
	e := cmd.Run()
	if out.exceeded {
		return nil, ErrLimit
	}
	if e != nil {
		return nil, e
	}
	return out.Bytes(), nil
}

type limitedBuffer struct {
	bytes.Buffer
	max      int
	exceeded bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	if b.Len()+len(p) > b.max {
		b.exceeded = true
		return 0, ErrLimit
	}
	return b.Buffer.Write(p)
}

type httpSource struct{ options HTTPSourceOptions }

func HTTPSource(o HTTPSourceOptions) Source { o.Headers = o.Headers.Clone(); return httpSource{o} }
func (s httpSource) Capture(ctx context.Context, r CaptureRequest) (SourceRevision, error) {
	o := s.options
	if o.Client == nil || r.Selector.Ref != "" || r.Selector.Revision != "" {
		return SourceRevision{}, ErrInvalidConfig
	}
	u, e := url.Parse(o.URL)
	if e != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return SourceRevision{}, ErrInvalidConfig
	}
	identity := "http:" + digest(o.URL)
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	revision := SourceRevision{Identity: identity, URI: u.String(), MediaType: o.MediaType}
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, o.URL, nil)
	if e != nil {
		return revision, ErrInvalidConfig
	}
	req.Header = o.Headers.Clone()
	response, e := o.Client.Do(req)
	if e != nil {
		return revision, fmt.Errorf("data: HTTP capture failed")
	}
	defer response.Body.Close()
	if response.StatusCode == 404 || response.StatusCode == 410 {
		revision.Absent = true
		return completeCapture(revision), nil
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return revision, fmt.Errorf("data: HTTP capture status %d", response.StatusCode)
	}
	if revision.MediaType == "" {
		revision.MediaType = response.Header.Get("Content-Type")
	}
	revision.Content, e = readSource(response.Body, r.MaxBytes)
	if e != nil {
		return revision, e
	}
	return completeCapture(revision), nil
}
func sourceLimit(max int) int {
	if max <= 0 {
		return defaultLimits().MaxSourceBytes
	}
	return max
}
func readSource(r io.Reader, max int) ([]byte, error) {
	max = sourceLimit(max)
	b, e := readBounded(r, int64(max))
	if errors.Is(e, ErrLimit) {
		return nil, ErrLimit
	}
	if e != nil {
		return nil, fmt.Errorf("data: source read failed")
	}
	if len(b) > max {
		return nil, ErrLimit
	}
	return b, nil
}
func completeCapture(r SourceRevision) SourceRevision {
	hash := sha256.Sum256(r.Content)
	r.Digest = hex.EncodeToString(hash[:])
	r.CapturedAt = time.Now().UTC()
	r.ID = SourceRevisionID(digest([]any{r.Identity, r.Digest, r.MediaType, r.URI, r.Absent, r.Origin, r.Upstream}))
	return r
}

type dependencyStackKey struct{}
type capturePinsKey struct{}
type pipelineSource[K, T any] struct {
	instance *Instance[K, T]
	options  AcquireOptions
}

func PipelineSource[K, T any](instance *Instance[K, T], options AcquireOptions) Source {
	options.Sources = copyJSON(options.Sources)
	return pipelineSource[K, T]{instance, options}
}
func (s pipelineSource[K, T]) Capture(ctx context.Context, r CaptureRequest) (SourceRevision, error) {
	if s.instance == nil || r.Selector.Ref != "" || r.Selector.Revision != "" {
		return SourceRevision{}, ErrInvalidConfig
	}
	view, e := s.instance.Acquire(ctx, s.options)
	if e != nil {
		return SourceRevision{}, e
	}
	if pins, ok := ctx.Value(capturePinsKey{}).(*[]func()); ok {
		*pins = append(*pins, func() { _ = view.Close() })
	} else {
		defer view.Close()
	}
	records, e := view.wireRecords(ctx)
	if e != nil {
		return SourceRevision{}, e
	}
	info := view.Snapshot()
	b, e := json.Marshal(struct {
		Contract string                    `json:"contract"`
		Schema   map[string]any            `json:"schema"`
		Snapshot SnapshotInfo              `json:"snapshot"`
		Records  []Record[json.RawMessage] `json:"records"`
	}{s.instance.pipeline.spec.Contract.ID(), s.instance.pipeline.spec.Contract.Schema(), info, records})
	if e != nil || len(b) > sourceLimit(r.MaxBytes) {
		return SourceRevision{}, ErrLimit
	}
	uri := "pipeline:" + addressKey(s.instance.address)
	origin := map[string]string{"pipeline_selection": selectionKey(s.options.Sources)}
	if explicitSelection(s.options.Sources) {
		origin["pipeline_selection_explicit"] = "true"
	}
	revision := SourceRevision{Identity: uri, URI: uri, Content: b, MediaType: "application/json", Upstream: &info, Origin: origin}
	return completeCapture(revision), nil
}
