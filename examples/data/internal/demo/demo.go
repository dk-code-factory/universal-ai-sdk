// Package demo holds boilerplate shared by the offline data examples.
package demo

import (
	"context"
	"fmt"
	"github.com/dkropachev/universal-ai-sdk/data"
)

type Value struct {
	Text string `json:"text"`
}

func Contract() (data.Contract[Value], error) {
	return data.JSONContract[Value]("example-text/v1", map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string", "minLength": 1}}, "required": []string{"text"}, "additionalProperties": false}, nil)
}
func Spec() (data.PipelineSpec[string, Value], error) {
	contract, e := Contract()
	return data.PipelineSpec[string, Value]{ID: "facts", Name: "Example facts", Revision: "1", Key: data.StringKey(), Contract: contract, Guard: data.GuardFunc[string, Value](func(context.Context, data.ReviewRequest[string, Value]) (data.ReviewDecision, error) {
		return data.ReviewDecision{Kind: data.Accept}, nil
	}), Roles: map[string]data.AccessPolicy{"reader": data.ReaderPolicy(), "contributor": data.ContributorPolicy(), "editor": data.EditorPolicy()}}, e
}
func Put(key, text string, revision uint64) data.Change[Value] {
	return data.Change[Value]{Kind: data.Put, Key: key, ExpectedRevision: revision, Record: &data.Record[Value]{Key: key, Title: key, Context: text, Value: Value{Text: text}}}
}
func Publish(ctx context.Context, i *data.Instance[string, Value], key string, changes ...data.Change[Value]) (data.ProposalState[Value], error) {
	receipt, e := i.Submit(ctx, data.Proposal[Value]{RequestKey: key, Changes: changes})
	if e != nil {
		return data.ProposalState[Value]{}, e
	}
	state, e := i.WaitProposal(ctx, receipt.ID)
	if e == nil && state.Status != data.Published {
		e = fmt.Errorf("proposal %s: %s (%s)", receipt.ID, state.Status, state.FailureCode)
	}
	return state, e
}
func Check(err error) {
	if err != nil {
		panic(err)
	}
}
