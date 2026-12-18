package data

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestActiveWorkersRenewWithinTransactionLimit(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{MaxTransactionBytes: 16 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	c, err := New(Options{Store: store, Namespace: "renewal"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	release := make(chan struct{})
	defer close(release)
	entered := make(chan struct{}, 2)
	p, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: GuardFunc[string, testValue](func(ctx context.Context, r ReviewRequest[string, testValue]) (ReviewDecision, error) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
			return ReviewDecision{}, ctx.Err()
		}
		return ReviewDecision{Kind: Reject}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ids := []ProposalID{}
	for n := 0; n < 2; n++ {
		i, err := p.For(fmt.Sprint(n))
		if err != nil {
			t.Fatal(err)
		}
		change := put("record", "value", 0)
		change.Record.Context = strings.Repeat("x", 8<<10)
		receipt, err := i.Submit(ctx, Proposal[testValue]{RequestKey: "work", Changes: []Change[testValue]{change}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, receipt.ID)
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("worker did not enter guard", ctx.Err())
		}
	}
	before := map[ProposalID]time.Time{}
	if err = store.read(ctx, func(st *storeState) error {
		for _, id := range ids {
			p := st.Proposals[id]
			if p.State.Status != Reviewing {
				t.Fatal("worker not reviewing", p.State.Status)
			}
			before[id] = p.Lease
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c.renew()
	if err = store.read(ctx, func(st *storeState) error {
		for _, id := range ids {
			p := st.Proposals[id]
			if p.State.Status != Reviewing || !p.Lease.After(before[id]) {
				t.Errorf("active worker lease not renewed within individual admission limit: %s status=%s before=%s after=%s", id, p.State.Status, before[id], p.Lease)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type renewalObservedLocker struct {
	fileLocker
	entered chan struct{}
	once    sync.Once
}

func (l *renewalObservedLocker) acquire(ctx context.Context, write bool) error {
	if write {
		l.once.Do(func() { close(l.entered) })
	}
	return l.fileLocker.acquire(ctx, write)
}
func TestRenewalDoesNotReviveExpiredPinAfterFileLockWait(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("local file store requires Linux")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := filepath.Join(t.TempDir(), "store")
	store, err := OpenFileStore(ctx, directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	c, err := New(Options{Store: store, Namespace: "renewal-expiry"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	policy := defaultRetention()
	policy.Pins.LeaseDuration = 2 * time.Second
	policy.Pins.RenewEvery = time.Second
	p, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Retention: &policy})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	i, err := p.For("key")
	if err != nil {
		t.Fatal(err)
	}
	view, err := i.Acquire(ctx, AcquireOptions{Freshness: CachedOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	other, err := OpenFileStore(ctx, directory, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	var expiry time.Time
	if err = store.read(ctx, func(st *storeState) error { expiry = st.Pins[view.pin].Expires; return nil }); err != nil {
		t.Fatal(err)
	}
	observed := &renewalObservedLocker{fileLocker: store.lock, entered: make(chan struct{})}
	store.mu.Lock()
	store.lock = observed
	store.mu.Unlock()
	if err = other.lock.acquire(ctx, false); err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			other.lock.release()
		}
	}()
	// Start renewal while the pin is live, then keep the actual file lock held
	// through expiry. A near-expiry scheduling window is not part of the check.
	if !time.Now().Before(expiry) {
		t.Fatal("fixture missed live lease before renewal")
	}
	done := make(chan struct{})
	go func() { defer close(done); c.renew() }()
	defer func() {
		if held {
			other.lock.release()
			held = false
		}
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("renewal worker did not stop")
		}
	}()
	select {
	case <-observed.entered:
	case <-ctx.Done():
		t.Fatal("renewal did not reach locked file", ctx.Err())
	}
	timer := time.NewTimer(time.Until(expiry) + 10*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("lease did not expire", ctx.Err())
	}
	other.lock.release()
	held = false
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("renewal did not finish", ctx.Err())
	}
	if err = store.read(ctx, func(st *storeState) error {
		if got := st.Pins[view.pin].Expires; !got.Equal(expiry) {
			t.Errorf("expired pin expiry changed after lock wait: before=%s after=%s", expiry, got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = view.List(ctx, Query{}); !errors.Is(err, ErrStale) {
		t.Fatalf("expired pin regained ownership after lock wait: %v", err)
	}
}

func TestLivePinRenewalCapacitySurvivesCachedRequests(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := NewMemoryStore(StoreOptions{MaxTransactionBytes: 8 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	c, err := New(Options{Store: store, Namespace: "pin-capacity"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	input := retentionReviewInput(retentionReviewSource{SourceRevision{Identity: "test://renew-capacity", URI: "test://renew-capacity", Content: []byte("value")}})
	p, err := Define(c, PipelineSpec[string, testValue]{ID: "facts", Revision: "1", Key: StringKey(), Contract: testContract(t), Guard: acceptGuard(), Inputs: []Input[string, testValue]{input}})
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	i, err := p.For("key")
	if err != nil {
		t.Fatal(err)
	}
	run, err := i.Refresh(ctx, RefreshOptions{RequestKey: "warm"})
	if err != nil {
		t.Fatal(err)
	}
	out := waitRun(t, run)
	view, err := i.OpenSnapshot(ctx, out.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := view.Pin(ctx, strings.Repeat("p", 4<<10))
	if err != nil {
		view.Close()
		t.Fatal(err)
	}
	defer pin.Close()
	if err = view.Close(); err != nil {
		t.Fatal(err)
	}
	readExpiry := func() time.Time {
		var result time.Time
		if err := store.read(ctx, func(st *storeState) error { result = st.Pins[pin.id].Expires; return nil }); err != nil {
			t.Fatal(err)
		}
		return result
	}
	for n := 0; n < 64; n++ {
		before := readExpiry()
		reused, err := i.Refresh(ctx, RefreshOptions{RequestKey: strings.Repeat("a", 200) + strconv.Itoa(n)})
		if errors.Is(err, ErrLimit) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if reused.ID() != run.ID() {
			t.Fatal("cache did not reuse exact build")
		}
		c.renew()
		if after := readExpiry(); !after.After(before) {
			t.Fatalf("admitted cached receipt stranded a live pin after %d entries", n+1)
		}
	}
	t.Fatal("cached receipt growth never reached transaction boundary")
}
