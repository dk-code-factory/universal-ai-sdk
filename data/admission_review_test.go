package data

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type admissionContract struct {
	Contract[testValue]
	pause   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (c *admissionContract) Encode(v testValue) (json.RawMessage, error) {
	if c.pause.Load() {
		select {
		case c.entered <- struct{}{}:
		default:
		}
		<-c.release
	}
	return c.Contract.Encode(v)
}

type admissionSource func(context.Context, CaptureRequest) (SourceRevision, error)

func (s admissionSource) Capture(ctx context.Context, r CaptureRequest) (SourceRevision, error) {
	return s(ctx, r)
}

func closeAdmissionCatalog(t *testing.T, ctx context.Context, c *Catalog) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- c.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("close waited for unadmitted callback", ctx.Err())
	}
}
func TestProposalAdmissionAfterBlockedCodecAndClose(t *testing.T) {
	t.Parallel()
	for _, revision := range []bool{false, true} {
		name := "submit"
		if revision {
			name = "revise"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			contract := &admissionContract{Contract: testContract(t), entered: make(chan struct{}, 1), release: make(chan struct{})}
			var once sync.Once
			release := func() { once.Do(func() { close(contract.release) }) }
			defer release()
			c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
				spec.Contract = contract
				spec.Guard = GuardFunc[string, testValue](func(context.Context, ReviewRequest[string, testValue]) (ReviewDecision, error) {
					return ReviewDecision{Kind: Reject}, nil
				})
			})
			var receipt Submission
			if revision {
				var err error
				receipt, err = instance.Submit(ctx, Proposal[testValue]{RequestKey: "original", Changes: []Change[testValue]{put("a", "a", 0)}})
				if err != nil {
					t.Fatal(err)
				}
				state, err := instance.WaitProposal(ctx, receipt.ID)
				if err != nil || state.Status != Rejected {
					t.Fatal(state, err)
				}
			}
			contract.pause.Store(true)
			result := make(chan error, 1)
			joined := make(chan struct{})
			go func() {
				defer close(joined)
				proposal := Proposal[testValue]{RequestKey: "late", Changes: []Change[testValue]{put("a", "a", 0)}}
				var err error
				if revision {
					_, err = instance.ReviseProposal(ctx, receipt.ID, receipt.Revision, proposal)
				} else {
					_, err = instance.Submit(ctx, proposal)
				}
				result <- err
			}()
			defer func() {
				release()
				select {
				case <-joined:
				case <-time.After(5 * time.Second):
					t.Error("proposal caller did not finish after release")
				}
			}()
			select {
			case <-contract.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			closeAdmissionCatalog(t, ctx, c)
			release()
			select {
			case err := <-result:
				if !errors.Is(err, ErrClosed) {
					t.Fatal("post-close proposal admission succeeded", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err := c.options.Store.read(ctx, func(st *storeState) error {
				for _, p := range st.Proposals {
					if p.State.Status == Queued || p.State.Status == Reviewing {
						t.Error("closed catalog admitted queued work", p.State)
					}
				}
				if revision {
					p := st.Proposals[receipt.ID]
					if p.State.Status != Rejected || p.State.Submission.Revision != receipt.Revision {
						t.Error("rejected state changed", p.State)
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestRefreshAdmissionAfterBlockedCaptureAndClose(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	c, instance := fixture(t, func(spec *PipelineSpec[string, testValue]) {
		spec.Inputs = []Input[string, testValue]{{ID: "source", Revision: "1", Sources: func(context.Context, string, SourceSelection) ([]SourceBinding, error) {
			return []SourceBinding{{"source", admissionSource(func(ctx context.Context, _ CaptureRequest) (SourceRevision, error) {
				close(entered)
				select {
				case <-release:
					return SourceRevision{Identity: "test://source", URI: "test://source", Content: []byte("value")}, nil
				case <-ctx.Done():
					return SourceRevision{}, ctx.Err()
				}
			})}}, nil
		}, Ingest: IngestorFunc[string, testValue](func(context.Context, IngestRequest[string, testValue]) (Proposal[testValue], error) {
			return Proposal[testValue]{Changes: []Change[testValue]{put("a", "a", 0)}}, nil
		})}}
	})
	result := make(chan error, 1)
	joined := make(chan struct{})
	go func() { defer close(joined); _, err := instance.Refresh(ctx, RefreshOptions{}); result <- err }()
	defer func() {
		unblock()
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Error("refresh caller did not finish after release")
		}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	closeAdmissionCatalog(t, ctx, c)
	unblock()
	select {
	case err := <-result:
		if !errors.Is(err, ErrClosed) {
			t.Fatal("post-close run admission succeeded", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := c.options.Store.read(ctx, func(st *storeState) error {
		if len(st.Runs) != 0 {
			t.Error("closed catalog admitted runs", st.Runs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
