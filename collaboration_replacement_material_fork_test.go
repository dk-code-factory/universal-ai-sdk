package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestReplacementMaterialIsCopiedHostDataWithoutIO(t *testing.T) {
	t.Parallel()

	f := replacementFixture(t, false)
	candidate := replacementCandidate(t, f, "a", false)
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	t.Cleanup(server.Close)
	file := filepath.Join(t.TempDir(), "caller-artifact")
	if err := os.WriteFile(file, []byte("caller bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	var prepared HandoffMaterial
	if err := f.h.EnableReplacements(ReplacementOptions{Factory: func(_ context.Context, p ReplacementPreparation) (*Agent, error) {
		prepared = p.Request.Material
		p.Request.Material.Artifacts[0].Reference = "callback mutation"
		return candidate, nil
	}, Validate: func(_ context.Context, p ReplacementCandidate) error {
		if p.Preparation.Request.Material.Artifacts[0].Reference != server.URL {
			return errors.New("factory mutated retained approval")
		}
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	admitOwnershipWork(t, f, ownershipWork("audience", "b"))
	observer := collabReceive(t, f.sessions)
	req := replacementRequest(t, f.h, "material")
	req.Material = HandoffMaterial{Summary: "host-only-secret", Artifacts: []HandoffArtifact{{ID: "uri", Reference: server.URL}, {ID: "file", Reference: file}}}
	rec, err := f.h.RequestReplacement(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Material.Artifacts[0].Reference = "caller mutation"
	replacementApprove(t, f.h, rec)
	result := replacementAwait(t, f.h, "material", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
	if !result.Applied || hits.Load() != 0 || prepared.Summary != "host-only-secret" || prepared.Artifacts[1].Reference != file {
		t.Fatal(result, hits.Load(), prepared)
	}
	view := participantDiscover(t, observer)
	encoded, err := json.Marshal(view)
	if err != nil || strings.Contains(string(encoded), "host-only-secret") || strings.Contains(string(encoded), server.URL) || strings.Contains(string(encoded), file) {
		t.Fatal(string(encoded), err)
	}
	data, err := os.ReadFile(file)
	if err != nil || string(data) != "caller bytes" {
		t.Fatal(string(data), err)
	}
	if len(candidate.Results()) != 0 || len(f.team.Ledger().Entries()) != 0 {
		t.Fatal("material created native or financial authority")
	}
	finishPeerSession(observer)
	collabEventually(t, func() bool { return findOwnershipWork(t, f.h, "audience").Assignments[0].Outcome != nil })
}

func TestReplacementCallerForkChildNeedsPreparationAndKeepsUnknownBaseline(t *testing.T) {
	t.Parallel()

	for _, prebound := range []bool{false, true} {
		t.Run(fmt.Sprint(prebound), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			work := make(chan Work, 1)
			h, err := NewCollaboration(ctx, CollaborationOptions{Work: work, Peers: &PeerOptions{}, Coordinator: &CoordinatorOptions{}})
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			var team *Orchestrator
			var old, donor, child *Agent
			t.Cleanup(func() {
				cancel()
				_ = h.Close()
				if team != nil {
					_ = team.Close()
				}
				runtime.KeepAlive(old)
				runtime.KeepAlive(donor)
				runtime.KeepAlive(child)
			})
			bridge := mustBridge(t, RoomOperations()...)
			tools := []Tool{bridge.Tool()}
			if prebound {
				tools, err = h.Tools("a", RoomOperations()...)
				if err != nil {
					t.Fatal(err)
				}
			}
			backend := newForkTestBackend()
			team, err = New(Options{Backend: backend, Prices: testPrices(), Agents: map[string]AgentConfig{"same": {Provider: Codex, Model: "test", Tools: tools}}})
			if err != nil {
				t.Fatal(err)
			}
			old, err = team.Start(ctx, "same")
			if err != nil {
				t.Fatal(err)
			}
			if !prebound {
				if err = bridge.Bind(h, "a", old); err != nil {
					t.Fatal(err)
				}
			}
			if err = h.Attach("a", old); err != nil {
				t.Fatal(err)
			}
			if _, _, err = team.Fork(ctx, old, allowFork(old)); !errors.Is(err, ErrAgentLeased) {
				t.Fatal("leased source fork", err)
			}
			donor, err = team.Start(ctx, "same")
			if err != nil {
				t.Fatal(err)
			}
			first := forkTurn(t, ctx, donor)
			child, receipt, err := team.Fork(ctx, donor, allowFork(donor))
			if err != nil || receipt.State != ForkCreated || receipt.Guarantee != NativeHistory {
				t.Fatal(receipt, err)
			}
			if child.c.collaborationTools == donor.c.collaborationTools || child.c.config.Tools[0].CollaborationBinding.controller != child.c {
				t.Fatal("fork copied source authority")
			}
			if !prebound {
				if err = bridge.Bind(h, "a", child); err != nil {
					t.Fatal(err)
				}
			}
			if err = h.EnableReplacements(ReplacementOptions{Factory: func(context.Context, ReplacementPreparation) (*Agent, error) { return child, nil }, Validate: func(_ context.Context, c ReplacementCandidate) error {
				if c.Agent != child || c.AgentID != receipt.AgentID {
					return ErrReplacement
				}
				return nil
			}}); err != nil {
				t.Fatal(err)
			}
			rec, err := h.RequestReplacement(ctx, replacementRequest(t, h, "fork-child"))
			if err != nil {
				t.Fatal(err)
			}
			replacementApprove(t, h, rec)
			result := replacementAwait(t, h, "fork-child", func(r ReplacementRecord) bool { return r.Applied || r.Err != nil })
			if !result.Applied {
				t.Fatal(result)
			}
			backend.mu.Lock()
			forks := len(backend.forks)
			backend.mu.Unlock()
			if forks != 1 || len(child.Results()) != 0 || len(old.Results()) != 0 {
				t.Fatal("replacement implicitly forked or replayed", forks)
			}
			work <- Work{ID: "fresh-child", Assignee: "a", Goal: "fresh caller-authorized child turn"}
			if admission := collabReceive(t, h.Admissions()); !admission.Admitted {
				t.Fatal(admission)
			}
			out := collabReceive(t, h.Outcomes())
			lineage := child.DetailedStatus().ForkLineage
			if out.Outcome.Err != nil || out.AgentID != child.c.id || out.Outcome.Result.Cost.ReportedUSD != nil || out.Outcome.Result.Cost.EstimatedUSD != nil || !strings.Contains(strings.Join(out.Outcome.Result.Cost.Notes, ","), "missing_cumulative_baseline") || out.Outcome.Result.ForkLineage != lineage {
				t.Fatal(out)
			}
			entries := team.Ledger().Entries()
			if len(entries) != 2 || entries[0].TaskID != first.TaskID || entries[0].ReportedUSD == nil || *entries[0].ReportedUSD != 1 || entries[1].AgentID != child.c.id || entries[1].WorkID != "fresh-child" || entries[1].ReportedUSD != nil || lineage.SourceAgentID != donor.c.id {
				t.Fatal(entries, lineage)
			}
		})
	}
}
