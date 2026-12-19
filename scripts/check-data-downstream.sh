#!/bin/sh
# Compile and run a separate consumer using the public data and agent APIs.
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
task_tmp=$(mktemp -d)
trap 'rm -rf "$task_tmp"' EXIT INT TERM
cd "$task_tmp"
go mod init example.invalid/data-consumer >/dev/null
go mod edit -replace "github.com/dkropachev/universal-ai-sdk=$repo" -require github.com/dkropachev/universal-ai-sdk@v0.0.0
cat > main.go <<'GO'
package main
import (
 "context"
 "encoding/json"
 "fmt"
 "time"
 agents "github.com/dkropachev/universal-ai-sdk"
 "github.com/dkropachev/universal-ai-sdk/data"
)
type payload struct { Text string `json:"text"` }
type backend struct{}
func(backend)Run(ctx context.Context,request agents.Request,_ func(agents.Event))(agents.Response,error){
 for _,tool:=range request.Agent.Tools{if tool.Name=="facts_propose"{_,e:=tool.Execute(ctx,json.RawMessage(`{"request_key":"one","changes":[{"kind":"put","record":{"key":"one","title":"One","context":"Consumer test","value":{"text":"accepted"}}}]}`));return agents.Response{Text:"submitted"},e}};return agents.Response{},fmt.Errorf("missing tool")
}
func check(e error){if e!=nil{panic(e)}}
func main(){
 ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second);defer cancel();store,e:=data.NewMemoryStore(data.StoreOptions{});check(e);defer store.Close();catalog,e:=data.New(data.Options{Store:store,Namespace:"consumer"});check(e);defer catalog.Close();contract,e:=data.JSONContract[payload]("payload/v1",map[string]any{"type":"object","properties":map[string]any{"text":map[string]any{"type":"string"}},"required":[]string{"text"},"additionalProperties":false},nil);check(e)
 policy:=data.RetentionPolicy{Lifecycle:data.LifecycleArchival{Revision:"host-v1",MaxEvents:16,Grace:map[data.LifecycleKind]time.Duration{data.PRClosed:0,data.BranchDeleted:time.Hour,data.WorkflowCompleted:0,data.ReleaseRetired:24*time.Hour}},Snapshots:data.SnapshotRetention{KeepLast:0,Thinning:data.HistoryThinning{Recent:48*time.Hour,Interval:7*24*time.Hour}},Pins:data.PinPolicy{LeaseDuration:time.Minute,RenewEvery:20*time.Second}}
 pipeline,e:=data.Define(catalog,data.PipelineSpec[string,payload]{ID:"facts",Revision:"1",Key:data.StringKey(),Contract:contract,Retention:&policy,Guard:data.GuardFunc[string,payload](func(context.Context,data.ReviewRequest[string,payload])(data.ReviewDecision,error){return data.ReviewDecision{Kind:data.Accept},nil}),Roles:map[string]data.AccessPolicy{"editor":data.EditorPolicy()}});check(e);check(catalog.Start(ctx));instance,e:=pipeline.For("key");check(e);access,e:=instance.OpenAccess(ctx,data.AccessOptions{Role:"editor",ToolPrefix:"facts",Consistency:data.Latest});check(e);defer access.Close();team,e:=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"writer":{Provider:agents.Codex,Tools:access.Tools()}}});check(e);defer team.Close();agent,e:=team.Start(ctx,"writer");check(e);defer agent.Close();handle,e:=agent.Message(ctx,access.Instructions());check(e);_,e=handle.Wait(ctx);check(e)
 var accepted data.SnapshotID
 for{view,e:=access.Acquire(ctx);check(e);record,e:=view.Get(ctx,"one");score,scoreErr:=data.ScoreRebuildCost(view.Snapshot().RebuildCost,data.CallbackNanoseconds);check(scoreErr);if e==nil&&(score.Version!=data.RebuildCostVersion||score.Coverage!=data.CostPartial||score.Value=="0"){panic("host review cost missing")};accepted=view.Snapshot().ID;check(view.Close());if e==nil{if record.Value.Text!="accepted"{panic("bad payload")};break};select{case <-ctx.Done():panic(ctx.Err());case <-time.After(time.Millisecond):}}
 check(instance.PinSnapshot(ctx,accepted,"durable-consumer-evidence"))
 event:=data.LifecycleEvent{ID:"delivery-1",Sequence:1,PolicyRevision:"host-v1",Kind:data.PRClosed,OccurredAt:time.Now().Add(-time.Hour)}
 check(instance.RecordLifecycle(ctx,event));check(instance.RecordLifecycle(ctx,event))
 _,e=catalog.Collect(ctx);check(e)
 event.ID="delivery-2";event.Sequence=2;event.Reactivate=true;check(instance.RecordLifecycle(ctx,event))
 check(instance.UnpinSnapshot(ctx,"durable-consumer-evidence"))
 // Public cost policy and nil/legacy accounting remain available to consumers.
 _=data.SnapshotRetention{Eviction:data.CheapestToRebuild,CostUnit:data.SDKReportedUSD,Thinning:data.HistoryThinning{Interval:24*time.Hour}}
 missing,e:=data.ScoreRebuildCost(nil,data.SDKReportedUSD);check(e);if missing.Coverage!=data.CostUnknown{panic("missing accounting became zero")}
 // Existing positional Task and Tool/AgentConfig integrations remain compatible.
 _=agents.Task{"writer","positional compatibility"}
 fmt.Println("data downstream: public typed tools passed")
}
GO
go mod tidy
go build ./...
go run .
