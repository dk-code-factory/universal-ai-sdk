package agents

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPipelineRuntimeInstalledStructuredContractAndPrecision(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"structured", "text_json", "schema_invalid", "schema_missing"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			schema := map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}, "required": []string{"n"}, "additionalProperties": false}
			graph := pipelineLinearFixture(false)
			contract := PipelineValueContract{Kind: PipelineStructured, MaxBytes: 256, Schema: schema}
			graph.Stages[0].Output = contract
			graph.Stages[1].Input.Output = contract
			graph.Stages[1].Input.Sources[0].Kind = PipelineStructured
			graph.Edges[0].Kind = PipelineStructured
			compiled, err := CompilePipelineGraph(graph)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			var h *Collaboration
			var team *Orchestrator
			var agents []*Agent
			t.Cleanup(func() {
				cancel()
				joined := make(chan struct{})
				go func() {
					if h != nil {
						_ = h.Close()
					}
					if team != nil {
						_ = team.Close()
					}
					close(joined)
				}()
				select {
				case <-joined:
				case <-time.After(3 * time.Second):
					t.Error("structured cleanup deadline")
				}
				runtime.KeepAlive(agents)
			})
			input := make(chan PipelineWork, 1)
			h, err = NewPipelineCollaboration(ctx, CollaborationOptions{Coordinator: &CoordinatorOptions{Decisions: make(chan CoordinatorDecision)}, EventCapacity: 128}, CollaborationPipelineOptions{Graph: compiled, Work: input, StatusPolicy: func(ctx context.Context, r PipelineWorkReport, s PipelineWorkSnapshot) (PipelineStatusDecision, error) {
				d, e := pipelinePolicy(ctx, r, s)
				if r.Stage != nil && r.Stage.Outcome.Err != nil {
					d.Stage.State = PipelineFailed
				}
				// Mutating the policy's copied public projections must not alter
				// retained native output, stage evidence, or the next typed prompt.
				if r.Stage != nil {
					if len(r.Stage.Value.Structured) > 0 {
						r.Stage.Value.Structured[0] = 'X'
					}
					if len(r.Stage.Outcome.Result.Structured) > 0 {
						r.Stage.Outcome.Result.Structured[0] = 'Y'
					}
				}
				for _, row := range s.StageReports {
					if row.Stage != nil && len(row.Stage.Outcome.Result.Structured) > 0 {
						row.Stage.Outcome.Result.Structured[0] = 'Z'
					}
				}
				for _, row := range s.Pipeline {
					if len(row.Value.Structured) > 0 {
						row.Value.Structured[0] = 'Z'
					}
				}
				return d, e
			}})
			if err != nil {
				t.Fatal(err)
			}
			configs := map[string]AgentConfig{}
			for _, alias := range []string{"a", "b"} {
				tools, err := h.Tools(alias, RoomOperations()...)
				if err != nil {
					t.Fatal(err)
				}
				configs[alias] = AgentConfig{Provider: Codex, Tools: tools}
			}
			if mode != "schema_missing" {
				c := configs["a"]
				c.OutputSchema = schema
				configs["a"] = c
			}
			targetPrompt := make(chan string, 1)
			team, err = New(Options{Agents: configs, Prices: testPrices(), Backend: backendFunc(func(_ context.Context, r Request, _ func(Event)) (Response, error) {
				if r.Participant == "a" {
					response := Response{Text: `{"n":9007199254740993}`, Accounting: testAccounting()}
					if mode == "structured" {
						response.Structured = json.RawMessage(response.Text)
					} else if mode == "schema_invalid" {
						response.Structured = json.RawMessage(`{"n":"wrong"}`)
					}
					return response, nil
				}
				targetPrompt <- r.Prompt
				return Response{Text: "completed", Accounting: testAccounting()}, nil
			})})
			if err != nil {
				t.Fatal(err)
			}
			for _, alias := range []string{"a", "b"} {
				a, err := team.Start(ctx, alias)
				if err != nil {
					t.Fatal(err)
				}
				agents = append(agents, a)
				if err = h.Attach(alias, a); err != nil {
					t.Fatal(err)
				}
			}
			input <- PipelineWork{ID: "structured", Goal: "preserve exact JSON", Input: PipelineValue{Kind: PipelineText, Text: "produce a number"}}
			receipt := collabReceive(t, h.AssignedAdmissions())
			close(input)
			if mode == "schema_missing" {
				if receipt.Admitted || !errors.Is(receipt.Err, ErrRoomNotReady) || len(team.Ledger().Entries()) != 0 || h.Snapshot().Room.Ready {
					t.Fatal(receipt, h.Snapshot())
				}
				collabDone(t, h.Done())
				return
			}
			if !receipt.Admitted {
				t.Fatal(receipt)
			}
			o := collabReceive(t, h.AssignedOutcomes())
			collabDone(t, h.Done())
			if mode == "structured" {
				prompt := collabReceive(t, targetPrompt)
				if !strings.Contains(prompt, `9007199254740993`) || !strings.Contains(prompt, `"kind":"structured"`) || len(team.Ledger().Entries()) != 2 || o.Work.Status != WorkCompleted {
					t.Fatal(prompt, o)
				}
				projection := h.PipelineSnapshot()[0]
				if len(projection.StageReports) != 2 || len(projection.StageReports[0].Stage.Outcome.Result.Structured) == 0 {
					t.Fatal("missing copied policy attribution", projection)
				}
				projection.StageReports[0].Stage.Outcome.Result.Structured[0] = 'X'
				projection.StageReports[0].Stage.Value.Structured[0] = 'Y'
				if len(projection.Results) == 0 || projection.Results[0].Stage == nil {
					t.Fatal("missing scoped receipt", projection)
				}
				projection.Results[0].Stage.State = PipelineFailed
				fresh := h.PipelineSnapshot()[0]
				if fresh.StageReports[0].Stage.Outcome.Result.Structured[0] == 'X' || fresh.StageReports[0].Stage.Value.Structured[0] == 'Y' || fresh.Results[0].Stage.State != PipelineSucceeded {
					t.Fatal("public projection aliases immutable evidence", fresh)
				}
			} else {
				select {
				case prompt := <-targetPrompt:
					t.Fatal("text or invalid schema became structured evidence", prompt)
				default:
				}
				if len(team.Ledger().Entries()) != 1 || o.Work.Status != WorkCancelled {
					t.Fatal(o)
				}
			}
		})
	}
}
