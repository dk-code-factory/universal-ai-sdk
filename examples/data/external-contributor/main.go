// A write-only contributor repairs evidence; only the host approves conflicts.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/dkropachev/universal-ai-sdk/data"
	"github.com/dkropachev/universal-ai-sdk/examples/data/internal/demo"
	"sync/atomic"
	"time"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, e := data.NewMemoryStore(data.StoreOptions{})
	demo.Check(e)
	defer store.Close()
	catalog, e := data.New(data.Options{Store: store, Namespace: "contributions"})
	demo.Check(e)
	defer catalog.Close()
	spec, e := demo.Spec()
	demo.Check(e)
	policy := data.ContributorPolicy()
	policy.Writes.AllowUpdate = true
	policy.Writes.RequireSources = false
	spec.Roles["contributor"] = policy
	var approvedReviews atomic.Int32
	spec.Guard = data.GuardFunc[string, demo.Value](func(ctx context.Context, r data.ReviewRequest[string, demo.Value]) (data.ReviewDecision, error) {
		if r.Origin.Role == "" {
			return data.ReviewDecision{Kind: data.Accept}, nil
		}
		if len(r.Proposal.Changes[0].Record.Sources) == 0 {
			return data.ReviewDecision{Kind: data.RequestChanges, Repairs: []data.RepairRequest{{ChangeIndex: 0, Correction: "Cite the source supporting this decision."}}}, nil
		}
		existing, e := r.Current.Get(ctx, "decision")
		if e != nil {
			return data.ReviewDecision{}, e
		}
		if len(r.Grants) > 0 {
			approvedReviews.Add(1)
		}
		return data.ReviewDecision{Kind: data.ReportConflict, Conflicts: []data.Conflict{{ID: "changed-decision", Reason: "The source contradicts the accepted decision.", ChangeIndex: 0, Records: []data.ConflictRecord{{ID: existing.ID, Revision: existing.Revision}}}}}, nil
	})
	pipeline, e := data.Define(catalog, spec)
	demo.Check(e)
	demo.Check(catalog.Start(ctx))
	instance, e := pipeline.For("pull-request")
	demo.Check(e)
	_, e = demo.Publish(ctx, instance, "seed", demo.Put("decision", "old", 0))
	demo.Check(e)
	access, e := instance.OpenAccess(ctx, data.AccessOptions{Role: "contributor", Principal: "external-reviewer"})
	demo.Check(e)
	defer access.Close()
	propose, e := access.Tool(data.OpPropose)
	demo.Check(e)
	result, e := propose.Execute(ctx, json.RawMessage(`{"request_key":"initial","changes":[{"kind":"put","key":"decision","expected_revision":1,"record":{"key":"decision","title":"New decision","context":"New source evidence.","value":{"text":"new"}}}]}`))
	demo.Check(e)
	receipt := result.(data.Submission)
	repair, e := instance.WaitProposal(ctx, receipt.ID)
	demo.Check(e)
	if repair.Status != data.ChangesRequested {
		panic(repair)
	}
	revise, e := access.Tool(data.OpReviseProposal)
	demo.Check(e)
	result, e = revise.Execute(ctx, json.RawMessage(fmt.Sprintf(`{"proposal_id":%q,"expected_revision":1,"request_key":"with-evidence","changes":[{"kind":"put","key":"decision","expected_revision":1,"record":{"key":"decision","title":"New decision","context":"New source evidence.","value":{"text":"new"},"sources":[{"uri":"https://example.invalid/review","revision":"1"}]}}]}`, receipt.ID)))
	demo.Check(e)
	receipt = result.(data.Submission)
	conflicted, e := instance.WaitProposal(ctx, receipt.ID)
	demo.Check(e)
	if conflicted.Status != data.Conflicted {
		panic(conflicted)
	}
	_, e = demo.Publish(ctx, instance, "concurrent", demo.Put("unrelated", "concurrent commit", 0))
	demo.Check(e)
	conflict := conflicted.Decision.Conflicts[0]
	_, e = instance.Approve(ctx, data.Approval{RequestKey: "host-approval", ProposalID: receipt.ID, ProposalRevision: receipt.Revision, Actor: "maintainer", Reason: "Reviewed the new source.", ExpiresAt: time.Now().Add(time.Hour), Conflicts: []data.ConflictRef{{ID: conflict.ID, Records: conflict.Records}}})
	demo.Check(e)
	published, e := instance.WaitProposal(ctx, receipt.ID)
	demo.Check(e)
	if published.Status != data.Published || approvedReviews.Load() != 2 {
		panic(published)
	}
	fmt.Printf("external-contributor tools=%d repaired=true approved=%s revalidated=%d\n", len(access.Tools()), published.Status, approvedReviews.Load())
}
