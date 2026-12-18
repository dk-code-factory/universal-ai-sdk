#!/bin/sh
set -eu
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
consumer=$(mktemp -d)
trap 'rm -rf "$consumer"' EXIT HUP INT TERM
cd "$consumer"
go mod init downstream-check >/dev/null
go mod edit -require=github.com/dkropachev/universal-ai-sdk@v0.0.0
go mod edit "-replace=github.com/dkropachev/universal-ai-sdk=$repo"
cat > main.go <<'GO'
package main
import (
 "context"
 "encoding/json"
 "errors"
 "io"
 "os"
 "time"
 agents "github.com/dkropachev/universal-ai-sdk"
 "github.com/dkropachev/universal-ai-sdk/collab"
)
// Session logging is optional for legacy backends and uses public contracts.
var _ agents.SessionLogManager = agents.DiscardSessionLogManager{}
var _ agents.SessionLogManager = (*agents.FileSessionLogManager)(nil)
var _ agents.BackendNativeSessionExporter = (*agents.SDKRuntime)(nil)
var _ agents.NativeSessionExporter = func(context.Context, io.Writer) error { return nil }
// Legacy exported positional layouts remain source-compatible.
var _ = agents.WorkStatusDecision{1, agents.WorkCompleted, "accepted"}
var _ = agents.AssignedWork{nil, "w", "g", nil, nil, agents.WorkLimits{}}
var _ = collab.Work{nil, "w", "g", nil, nil, agents.WorkLimits{}}
var _ = agents.WorkReport{"report", agents.WorkStatusProposal{}, agents.Correlation{}, "assignment", "agent", "task", 1, false, false}
var _ = agents.AssignedWorkSnapshot{nil, "c", "w", "g", agents.WorkPending, 1, agents.CoordinatorRevision{}, nil, nil, nil, nil, agents.WorkLimits{}, time.Time{}, false, false, nil}
var _ = agents.PeerProposal{nil, "a", 1, agents.Correlation{}, "p", "k", "agent", "task", 1, 1, nil, "", "", nil, agents.PeerRevision{}, time.Time{}, time.Time{}}
var _ = agents.CollaborationOptions{nil, nil, nil, nil, nil, nil, 0, 0, 0, 0, 0, 0, 0, nil, nil, nil, nil, nil, nil}

type backend struct{}
func(backend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.AgentID+":"+r.Prompt},ctx.Err()}
func(backend) CloseAgent(context.Context,string)error{return nil}
type forkBackend struct{backend}
func(forkBackend) Capabilities(string)(agents.CapabilitySnapshot,error){return agents.CapabilitySnapshot{Provider:agents.Codex,Version:"fixture1",State:"initialized",Features:[]agents.Capability{{Feature:agents.FeatureFork,Support:agents.SupportSupported,Availability:agents.AvailabilityAvailable,Evidence:"downstream fake native fork"}}},nil}
func(forkBackend) ForkAgent(ctx context.Context,r agents.NativeForkRequest)(agents.NativeForkResult,error){if !r.Authorized||r.SourceAgentID==r.AgentID{panic("invalid fork authorization")};return agents.NativeForkResult{State:agents.ForkCreated,Guarantee:agents.NativeHistory},ctx.Err()}
type contentBackend struct{backend}
func(contentBackend) ValidateContent(agents.Request)error{return nil}
func(contentBackend) Run(ctx context.Context,r agents.Request,emit func(agents.Event))(agents.Response,error){return agents.Response{Text:r.Content[0].Text},ctx.Err()}
// Cancel before cleanup waits; a broken finalizer must fail this check locally.
func closeWithin(cancel context.CancelFunc, finish func()error){
 cancel()
 done:=make(chan error,1)
 go func(){done<-finish()}()
 select{
 case err:=<-done:if err!=nil{panic(err)}
 case <-time.After(5*time.Second):panic("downstream cleanup deadline exceeded")
 }
}
func main(){
 // This watchdog also bounds wrapper calls that may wait internally without ctx.
 watchdog:=time.AfterFunc(30*time.Second,func(){panic("downstream runtime deadline exceeded")})
 defer watchdog.Stop()
 ctx,cancel:=context.WithTimeout(context.Background(),10*time.Second)
 defer cancel()
 logRoot,err:=os.MkdirTemp("","downstream-session-logs-");if err!=nil{panic(err)}
 defer os.RemoveAll(logRoot)
 logs,err:=agents.NewFileSessionLogManager(agents.FileSessionLogOptions{
  Root:logRoot,
  SessionLogFileOptions:agents.SessionLogFileOptions{Formats:agents.SessionLogSDK,Pattern:"{run_id}/{agent_id}.{format}"},
  ErrorPolicy:agents.SessionLogReturnError,
  OnError:func(agents.SessionLogMetadata,error){},
 });if err!=nil{panic(err)}
 logged,err:=agents.New(agents.Options{Backend:backend{},SessionLogManager:logs,Agents:map[string]agents.AgentConfig{"a":{Provider:agents.Codex}}});if err!=nil{panic(err)}
 if _,err=logged.Run(ctx,"a","logged");err!=nil{panic(err)}
 if err=logged.Close();err!=nil{panic(err)}
 reviewed,err:=agents.ReviewedCapabilities(agents.Codex);if err!=nil{panic(err)}
 if reviewed.Lookup(agents.FeatureImages).Support!=agents.SupportSupported||reviewed.Lookup(agents.FeatureFork).Support!=agents.SupportSupported{panic("invalid reviewed support")}
 var typed *agents.Error
 rejected:=error(&agents.Error{Kind:agents.ErrOwnershipConflict})
 if !errors.Is(rejected,agents.ErrOwnershipConflict)||!errors.As(rejected,&typed){panic("typed errors unavailable")}
 team,err:=agents.New(agents.Options{Backend:backend{},QueueCapacity:2,ProviderConcurrency:map[agents.Provider]int{agents.Codex:1},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex,OnApproval:func(context.Context,agents.ApprovalRequest)(agents.ApprovalDecision,error){return agents.Deny,nil}}}})
 if err!=nil{panic(err)};defer closeWithin(cancel,team.Close)
 a,err:=team.Start(ctx,"builder");if err!=nil{panic(err)};defer closeWithin(cancel,a.Close)
 capabilities,err:=a.Capabilities();if err!=nil||capabilities.State!="unknown"||capabilities.Lookup(agents.FeatureImages).Support!=agents.SupportUnknown{panic("legacy backend capabilities")}
 h,err:=a.Message(ctx,"work");if err!=nil{panic(err)}
 if _,err:=h.Wait(ctx);err!=nil{panic(err)}
 if err:=a.Wait(ctx);err!=nil{panic(err)}
 if len(a.Results())!=1{panic("missing outcome")}
 if s:=a.Status();s.AgentID==""||s.Agent!="builder"||s.QueueStatus!=(agents.QueueStatus{}){panic("invalid instance snapshot")}
 before:=a.Status()
 if before!=a.Status(){panic("instance status equality changed")}
 keyed:=map[agents.AgentStatus]string{before:"owned"}
 if keyed[a.Status()]!="owned"{panic("instance status map key changed")}
 positional:=agents.AgentStatus{agents.QueueStatus{},before.AgentID,before.Agent,before.Provider,before.Closed}
 if positional!=before{panic("instance status shape changed")}
 detail:=a.DetailedStatus()
 if detail.AgentStatus!=before||len(detail.Tasks)!=0{panic("invalid detailed instance snapshot")}
 if detail:=team.DetailedStatus();len(detail.Agents)!=1||detail.Agents[0].AgentStatus!=before||detail.QueueStatus!=(agents.QueueStatus{}){panic("invalid detailed workload snapshot")}
 if s:=team.Status();len(s.Agents)!=1||s.QueueStatus!=(agents.QueueStatus{}){panic("invalid workload snapshot")}
 if _,err:=team.Run(ctx,"builder","wrapper");err!=nil{panic(err)}
 if outcomes:=team.Parallel(ctx,agents.Task{Agent:"builder",Prompt:"follow-up"});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
 rich,err:=agents.New(agents.Options{Backend:contentBackend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex}}});if err!=nil{panic(err)};defer closeWithin(cancel,rich.Close)
 blocks:=[]agents.ContentBlock{{Type:agents.ContentText,Text:"image review"}}
 if _,err:=rich.RunContent(ctx,"builder",blocks...);err!=nil{panic(err)}
 if outcomes:=rich.ParallelContent(ctx,agents.ContentTask{Agent:"builder",Content:blocks});outcomes[0].Err!=nil{panic(outcomes[0].Err)}
 owned,err:=rich.Start(ctx,"builder");if err!=nil{panic(err)};defer closeWithin(cancel,owned.Close)
 contentHandle,err:=owned.MessageContent(ctx,blocks...);if err!=nil{panic(err)};if _,err:=contentHandle.Wait(ctx);err!=nil{panic(err)}
 correlation:=agents.Correlation{CollaborationID:"room",WorkID:"work",Participant:"builder"}
 correlated,err:=a.MessageWithOptions(ctx,"correlated",agents.MessageOptions{Correlation:correlation});if err!=nil{panic(err)}
 result,err:=correlated.Wait(ctx);if err!=nil{panic(err)}
 if result.AgentID!=a.Status().AgentID||result.Correlation!=correlation||result.Cost.Correlation!=correlation{panic("invalid correlation")}
 if summary:=team.Ledger().SummaryFor(agents.SpendingFilter{AgentID:result.AgentID,Correlation:correlation});summary.Tasks!=1{panic("invalid correlation filter")}
 contentCorrelated,err:=owned.MessageContentWithOptions(ctx,agents.MessageOptions{Correlation:correlation},blocks...);if err!=nil{panic(err)};if _,err:=contentCorrelated.Wait(ctx);err!=nil{panic(err)}
 limited,err:=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex}},SpendingLimits:&agents.SpendingLimits{Run:&agents.SpendingLimit{LimitUSD:1,ReservationUSD:0.1,Valuation:agents.ReportedValuation,UnknownCost:agents.DenyUnknownCost}}});if err!=nil{panic(err)};defer closeWithin(cancel,limited.Close)
 eligibility,err:=limited.SpendingEligibility("builder");if err!=nil||!eligibility.Eligible||eligibility.Run.ReservedUSD!=0{panic("invalid spending snapshot")}
 if _,err:=limited.Run(ctx,"builder","unknown cost");err!=nil{panic(err)}
 eligibility,err=limited.SpendingEligibility("builder");if err!=nil||eligibility.Eligible||eligibility.Run.SpentUSD!=nil||eligibility.Run.UnknownTasks!=1{panic("unknown spending coerced")}
 if _,err:=limited.Run(ctx,"builder","denied");!errors.Is(err,agents.ErrBudgetUnknownCost)||!errors.As(err,&typed){panic("untyped spending denial")}
 coordinatorInput:=make(chan agents.CoordinatorDecision,1)
 coordinatorCtx,coordinatorCancel:=context.WithCancel(context.Background())
 coordinator,err:=agents.NewCollaboration(coordinatorCtx,agents.CollaborationOptions{Peers:&agents.PeerOptions{},Coordinator:&agents.CoordinatorOptions{Decisions:coordinatorInput,ValidateGrants:func(context.Context,agents.CoordinatorRequest,agents.CoordinatorDecision)error{return agents.ErrCoordinatorGrant}}})
 if err!=nil{panic(err)}
 defer closeWithin(coordinatorCancel,func()error{err:=coordinator.Close();if errors.Is(err,context.Canceled){return nil};return err})
 if coordinator.CoordinatorRequests()==nil||coordinator.CoordinatorResults()==nil||coordinator.PeerProposals()!=nil||coordinator.Snapshot().Coordinator==nil{panic("coordinator ports unavailable")}
 if _,err:=agents.NewCollaborationBridge(agents.CollaborationPeerOperation(),agents.CollaborationCoordinatorOperation());err!=nil{panic(err)}
 if err:=coordinator.InvalidateCoordinatorPolicy();err!=nil{panic(err)}
 _=agents.CoordinatorDecision{Kind:"update",Effects:agents.CoordinatorEffects{Metadata:[]agents.CoordinatorMetadata{{Participant:"builder",Values:map[string]string{"role":"reviewer"}}},Groups:[]agents.CoordinatorGroup{{Name:"reviewers",Participants:[]string{"builder"}}},Grants:[]agents.CoordinatorGrant{{Participant:"builder",Operations:[]string{"peer"}}},Membership:[]agents.CoordinatorMembership{{Participant:"builder",Detach:true}}}}
 supervisorCtx,supervisorCancel:=context.WithCancel(context.Background())
 supervised,err:=agents.NewCollaboration(supervisorCtx,agents.CollaborationOptions{Peers:&agents.PeerOptions{},Coordinator:&agents.CoordinatorOptions{},Delivery:&agents.WorkDeliveryOptions{}})
 if err!=nil{panic(err)}
 var supervisorTeam *agents.Orchestrator
 var supervisorAgent *agents.Agent
 // Drain the collaboration before closing its independently owned borrowed agent.
 defer closeWithin(supervisorCancel,func()error{
  err:=supervised.Close();if errors.Is(err,context.Canceled){err=nil}
  if supervisorAgent!=nil{err=errors.Join(err,supervisorAgent.Close())}
  if supervisorTeam!=nil{err=errors.Join(err,supervisorTeam.Close())}
  return err
 })
 supervisorTeam,err=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"supervisor":{Provider:agents.Codex,OutputSchema:agents.CoordinatorOutputSchema()}}})
 if err!=nil{panic(err)}
 supervisorAgent,err=supervisorTeam.Start(context.Background(),"supervisor");if err!=nil{panic(err)}
 if err:=supervised.AttachSupervisor("coordinator",supervisorAgent,agents.SupervisorOptions{MaxPending:4,MaxTurns:8,MaxRepairs:1,TurnTimeout:time.Second,AllowStatusSuggestions:true});err!=nil{panic(err)}
 if s:=supervised.Snapshot().Supervisor;s==nil||!s.Attached||s.AgentID!=supervisorAgent.Status().AgentID||supervised.SupervisorResults()==nil{panic("supervisor recovery unavailable")}
 if err:=supervised.DetachSupervisor();err!=nil{panic(err)}
 if err:=supervised.AttachSupervisor("coordinator",supervisorAgent,agents.SupervisorOptions{});err!=nil{panic(err)}
 if supervised.Snapshot().Supervisor.Epoch!=2{panic("supervisor epoch reused")}
 _=agents.SupervisorRequest{Status:&agents.SupervisorWorkView{WorkID:"work",Revision:1},Candidates:[]string{"prepared"}}
 _=agents.SupervisorResponse{Version:1,Decision:agents.SupervisorDecision{ID:"decision",Kind:"update",Effects:agents.SupervisorEffects{Membership:[]agents.SupervisorMembership{{Participant:"builder",Candidate:"prepared"}}}},Status:&agents.SupervisorStatusSuggestion{Key:"claim",Kind:"completion",Content:"verify",Revision:1}}
 _=agents.SupervisorResult{Turns:[]agents.SupervisorTurn{{Attempt:0}},StatusResult:&agents.WorkStatusResult{State:"rejected"}}
 forks,err:=agents.New(agents.Options{Backend:forkBackend{},Agents:map[string]agents.AgentConfig{"builder":{Provider:agents.Codex}}});if err!=nil{panic(err)};defer closeWithin(cancel,forks.Close)
 source,err:=forks.Start(ctx,"builder");if err!=nil{panic(err)};defer closeWithin(cancel,source.Close)
 child,receipt,err:=forks.Fork(ctx,source,agents.NativeForkOptions{SourceAgentID:source.Status().AgentID,Authorize:func(context.Context,agents.NativeForkAuthorization)(bool,error){return true,nil}});if err!=nil{panic(err)};defer closeWithin(cancel,child.Close)
 if receipt.State!=agents.ForkCreated||child.DetailedStatus().SourceAgentID!=source.Status().AgentID||child.Status().AgentID==source.Status().AgentID{panic("invalid fork identity")}
 if _,err:=child.Message(ctx,"forked work");err!=nil{panic(err)};if err:=child.Wait(ctx);err!=nil{panic(err)}
 participantCtx,participantCancel:=context.WithCancel(context.Background())
 participants,err:=agents.NewCollaboration(participantCtx,agents.CollaborationOptions{Peers:&agents.PeerOptions{},Coordinator:&agents.CoordinatorOptions{},Participants:&agents.ParticipantOptions{MetadataVisibility:map[string]agents.ParticipantVisibility{"status":{Self:true,Coordinator:true}},SelfUpdates:map[string]agents.RestrictedSelfUpdatePolicy{"builder":{Keys:[]string{"status"},MaxUses:2,MaxValueBytes:128,MaxLifetime:time.Minute}}}})
 if err!=nil{panic(err)}
 defer closeWithin(participantCancel,func()error{err:=participants.Close();if errors.Is(err,context.Canceled){return nil};return err})
 if _,err:=participants.CoordinatorView();err!=nil{panic(err)}
 if participants.Snapshot().ParticipantPolicy==nil{panic("participant recovery unavailable")}
 if _,err:=agents.NewCollaborationBridge(agents.CollaborationParticipantOperation());err!=nil{panic(err)}
 _=agents.CoordinatorEffects{Patches:[]agents.ParticipantPatch{{Participant:"builder",Set:map[string]string{"status":"ready"}}},Access:[]agents.HostAccessRequest{{Participant:"builder",Operation:"read",Resource:"document:one",Actions:[]string{"read"},ExpiresAt:time.Now().Add(time.Second)}},SelfUpdates:[]agents.SelfUpdateAuthorization{{Participant:"builder",Keys:[]string{"status"},MaxUses:1,ExpiresAt:time.Now().Add(time.Second)}}}
 if !errors.Is(agents.CheckCollaborationAccess(context.Background()),agents.ErrHostAccess){panic("access accepted an untrusted context")}
 scoped,err:=agents.ScopedCollaborationOperation(agents.CollaborationOperation{Name:"read",InputSchema:map[string]any{"type":"object"},Execute:func(context.Context,agents.CollaborationInvocation,json.RawMessage)(any,error){return "read",nil}},agents.HostAccessScope{Resource:"document:one",Action:"read"})
 if err!=nil{panic(err)}
 if _,err:=agents.NewCollaborationBridge(scoped);err!=nil{panic(err)}
 deliveryCtx,deliveryCancel:=context.WithCancel(context.Background())
 delivery,err:=agents.NewCollaboration(deliveryCtx,agents.CollaborationOptions{Delivery:&agents.WorkDeliveryOptions{Mode:agents.WorkDeliveryFIFO}})
 if err!=nil{panic(err)}
 defer closeWithin(deliveryCancel,func()error{err:=delivery.Close();if errors.Is(err,context.Canceled){return nil};return err})
 if s:=delivery.Snapshot().Delivery;!s.Configured||s.Mode!=agents.WorkDeliveryFIFO||s.MaxActive!=1||s.Pending!=0||s.Active!=0{panic("delivery recovery unavailable")}
 _=agents.WorkDeliveryOptions{Mode:agents.WorkDeliveryOverlap,MaxActive:2,MaxIntents:8,MaxIntentBytes:4096}
 _=agents.WorkDeliveryRecord{WorkID:"work",AdmissionSequence:1,Announcements:[]agents.WorkAnnouncement{{Content:"goal",Accepted:true,TaskID:"task"}}}
 livenessCtx,livenessCancel:=context.WithCancel(context.Background())
 liveness,err:=agents.NewCollaboration(livenessCtx,agents.CollaborationOptions{WorkLiveness:&agents.WorkLivenessOptions{InactivityInterval:time.Second,ResponseTimeout:time.Second,HandlerTimeout:time.Second,MaxPings:2,MaxEscalations:2,MaxHistory:8,MaxRecords:8,ReceiptCapacity:8,EscalationCapacity:8,MaxWorkers:1,Handler:func(ctx context.Context,e agents.WorkEscalation)error{return ctx.Err()}}})
 if err!=nil{panic(err)};defer closeWithin(livenessCancel,func()error{err:=liveness.Close();if errors.Is(err,context.Canceled){return nil};return err})
 if liveness.WorkPingReceipts()==nil||liveness.WorkEscalations()==nil||!liveness.Snapshot().Delivery.Configured{panic("liveness ports unavailable")}
 _=agents.WorkPingReceipt{Correlation:correlation,Accepted:true,TaskID:"ping",Generation:1,Physical:true}
 _=agents.WorkLivenessState{Correlation:correlation,Armed:true,LastReportID:"report",Pings:[]agents.WorkPingReceipt{}}
 _=agents.WorkLivenessOptions{Disabled:true}
 limitCtx,limitCancel:=context.WithCancel(context.Background())
 manual,err:=agents.NewManualCollaborationClock(time.Date(2040,1,1,0,0,0,0,time.UTC));if err!=nil{panic(err)}
 if err:=manual.Advance(time.Second);err!=nil{panic(err)}
 if err:=manual.Advance(-time.Nanosecond);!errors.Is(err,agents.ErrCollaborationClock){panic("backwards SDK clock accepted")}
 limitInput:=make(chan agents.Work,2)
 bounded,err:=agents.NewCollaboration(limitCtx,agents.CollaborationOptions{Work:limitInput,Limits:&agents.CollaborationLimits{Clock:manual,MaxNativeAttempts:1,MaxTotalNativeAttempts:1,MaxClaimRecords:2,MaxRepairsPerRoot:1,WorkTimeout:time.Minute,CoordinationTimeout:time.Second}})
 if err!=nil{panic(err)}
 defer closeWithin(limitCancel,func()error{err:=bounded.Close();if errors.Is(err,context.Canceled)||errors.Is(err,agents.ErrCollaborationLimit){return nil};return err})
 limitTools,err:=bounded.Tools("bounded",agents.CollaborationWorkOperation());if err!=nil{panic(err)}
 limitTeam,err:=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"bounded":{Provider:agents.Codex,Tools:limitTools}}});if err!=nil{panic(err)};defer closeWithin(limitCancel,limitTeam.Close)
 limitAgent,err:=limitTeam.Start(limitCtx,"bounded");if err!=nil{panic(err)};defer closeWithin(limitCancel,limitAgent.Close)
 if err:=bounded.Attach("bounded",limitAgent);err!=nil{panic(err)}
 limitInput<-agents.Work{ID:"bounded-first",Goal:"work",Assignee:"bounded",Limits:agents.WorkLimits{MaxNativeAttempts:1,MaxRepairsPerRoot:1,Timeout:time.Second}}
 select{case admission:=<-bounded.Admissions():if !admission.Admitted{panic(admission.Err)};case <-ctx.Done():panic(ctx.Err())}
 select{case outcome:=<-bounded.Outcomes():if outcome.Outcome.Err!=nil||outcome.Outcome.Result.TaskID==""{panic("bounded execution failed")};case <-ctx.Done():panic(ctx.Err())}
 budgetView,err:=bounded.SpendingEligibility(agents.CollaborationEligibilityRequest{Participant:"bounded",WorkID:"bounded-first"});if err!=nil||budgetView.AgentID!=limitAgent.Status().AgentID||budgetView.Spending.RunID==""||budgetView.Spending.Agent!="bounded"||budgetView.NativeAttempts==nil{panic("missing exact financial/count attribution")}
 limitInput<-agents.Work{ID:"bounded-denied",Goal:"work",Assignee:"bounded"}
 select{case admission:=<-bounded.Admissions():if !admission.Admitted{panic(admission.Err)};case <-ctx.Done():panic(ctx.Err())}
 select{case outcome:=<-bounded.Outcomes():var exhausted *agents.CollaborationLimitError;if !errors.Is(outcome.Outcome.Err,agents.ErrCollaborationLimit)||!errors.As(outcome.Outcome.Err,&exhausted)||exhausted.WorkID!="bounded-denied"{panic("missing typed execution exhaustion")};case <-ctx.Done():panic(ctx.Err())}
 if s:=bounded.Snapshot().Limits;s==nil||s.Accepted!=1||s.Effective.MaxNativeAttempts!=1||s.Capacities["delivery.active"]<=0||s.Timeouts["work"]<=0{panic("missing bounded recovery")}
 assignedCtx,assignedCancel:=context.WithCancel(context.Background())
 assignedInput:=make(chan agents.AssignedWork,1)
 assigned,err:=agents.NewCollaboration(assignedCtx,agents.CollaborationOptions{AssignedWork:&agents.AssignedWorkOptions{Work:assignedInput,StatusPolicy:func(ctx context.Context,r agents.WorkReport,s agents.AssignedWorkSnapshot)(agents.WorkStatusDecision,error){return agents.WorkStatusDecision{Revision:s.Revision},ctx.Err()}}})
 if err!=nil{panic(err)}
 defer closeWithin(assignedCancel,func()error{err:=assigned.Close();if errors.Is(err,context.Canceled){return nil};return err})
 if assigned.AssignedAdmissions()==nil||assigned.AssignedOutcomes()==nil||assigned.WorkStatusResults()==nil{panic("assigned ports unavailable")}
 if _,err:=agents.NewCollaborationBridge(agents.CollaborationWorkOperation());err!=nil{panic(err)}
 assignedInput<-agents.AssignedWork{ID:"requires-attachment",Goal:"shared work",Assignments:[]agents.WorkAssignment{{Participant:"builder",Responsibility:"implement"}}}
 select{case admission:=<-assigned.AssignedAdmissions():if admission.Admitted||!errors.Is(admission.Err,agents.ErrCollaborationTools){panic("invalid aggregate admission")};case <-ctx.Done():panic(ctx.Err())}
 var statusKey agents.WorkStatus=agents.WorkPending
 _=map[agents.WorkStatus]bool{statusKey:true}
 {
 ownershipCtx,ownershipCancel:=context.WithCancel(ctx)
 ownershipInput:=make(chan agents.AssignedWork,1)
 ownershipControl:=make(chan agents.CollaborationControl,1)
 owned,err:=agents.NewCollaboration(ownershipCtx,agents.CollaborationOptions{WorkOwnership:&agents.WorkOwnershipOptions{Validate:func(context.Context,agents.WorkTransaction,agents.WorkOwnershipSnapshot)error{return nil}},AssignedWork:&agents.AssignedWorkOptions{Work:ownershipInput,StatusPolicy:func(_ context.Context,_ agents.WorkReport,s agents.AssignedWorkSnapshot)(agents.WorkStatusDecision,error){return agents.WorkStatusDecision{Revision:s.Revision},nil}},Control:ownershipControl,Limits:&agents.CollaborationLimits{MaxNativeAttempts:2}})
 if err!=nil{panic(err)}
 defer closeWithin(ownershipCancel,func()error{err:=owned.Close();if errors.Is(err,context.Canceled){return nil};return err})
 ownershipTools,err:=owned.Tools("owner",agents.CollaborationWorkOperation());if err!=nil{panic(err)}
 ownershipTeam,err:=agents.New(agents.Options{Backend:backend{},Agents:map[string]agents.AgentConfig{"owner":{Provider:agents.Codex,Tools:ownershipTools}}});if err!=nil{panic(err)}
 defer closeWithin(ownershipCancel,ownershipTeam.Close)
 ownershipAgent,err:=ownershipTeam.Start(ownershipCtx,"owner");if err!=nil{panic(err)}
 if err:=owned.Attach("owner",ownershipAgent);err!=nil{panic(err)}
 ownershipInput<-agents.AssignedWork{ID:"claimable",Goal:"explicit ownership",Assignments:[]agents.WorkAssignment{{Claimable:true,Candidates:[]string{"owner"},Responsibility:"implement"}}}
 select{case receipt:=<-owned.AssignedAdmissions():if !receipt.Admitted{panic(receipt.Err)};case <-ctx.Done():panic(ctx.Err())}
 ownershipSnapshot:=owned.Snapshot();slot:=ownershipSnapshot.AssignedWork[0].Assignments[0]
 transaction:=agents.WorkTransaction{ID:"claim-once",Revision:ownershipSnapshot.WorkOwnership.Revision,Ownership:[]agents.WorkOwnershipChange{{WorkID:"claimable",AssignmentID:slot.AssignmentID,Kind:"claim",Participant:"owner",Revision:ownershipSnapshot.AssignedWork[0].Revision,Epoch:slot.Epoch}}}
 result,err:=owned.ApplyWorkTransaction(ctx,transaction);if err!=nil||!result.Applied{panic("claim was not applied")}
 duplicate,err:=owned.ApplyWorkTransaction(ctx,transaction);if err!=nil||!duplicate.Applied{panic("claim retry changed outcome")}
 for owned.Snapshot().AssignedWork[0].Assignments[0].Outcome==nil{select{case <-ctx.Done():panic(ctx.Err());case <-time.After(time.Millisecond):}}
 ownershipSnapshot=owned.Snapshot()
 if ownershipSnapshot.AssignedWork[0].Assignments[0].Epoch!=2||len(ownershipSnapshot.AssignedWork[0].History)!=1||len(ownershipTeam.Ledger().Entries())!=1{panic("ownership lost original attribution")}
 ownershipControl<-agents.CollaborationControl{CancelWorkID:"claimable"}
 select{case outcome:=<-owned.AssignedOutcomes():if !outcome.Work.Settled||outcome.Work.Status!=agents.WorkCancelled{panic("ownership did not settle")};case <-ctx.Done():panic(ctx.Err())}
 _=agents.WorkDependency{Dependent:"dependent",Prerequisite:"prerequisite",Condition:agents.WorkDependencyCompleted|agents.WorkDependencyCancelled}
 _=agents.WorkReconciliation{WorkID:"work",FenceID:"fence",Revision:1,FenceRevision:1,Outcome:"completed",Reason:"host fenced external resource"}
 _=agents.WorkExecutionFence{Epoch:1,PhysicalSettled:true}
 _=agents.WorkEffectRecord{TaskID:"historical",Epoch:1}
 _=agents.CoordinatorEffects{Ownership:transaction.Ownership}
 if _,err:=agents.RunCollaborationEffect(context.Background(),"untrusted",func(context.Context)(string,error){panic("untrusted effect executed")});!errors.Is(err,agents.ErrHostAccess){panic("effect accepted untrusted authority")}
 }
 roomInput:=make(chan collab.Work,1)
 roomControl:=make(chan collab.Control,1)
 room,err:=collab.RunRoom(ctx,collab.RunRoomOptions{RoomOptions:collab.RoomOptions{Work:roomInput,Control:roomControl,Required:[]collab.ParticipantRequirement{{Participant:"builder"}}},MaxAdmittedWork:1,MaxElapsed:time.Second})
 if err!=nil{panic(err)}
 if room.Core().AssignedAdmissions()!=room.Admissions()||room.Core().AssignedOutcomes()!=room.Outcomes()||room.Core().Done()!=room.Done(){panic("room output identity")}
 roomInput<-collab.Work{ID:"unready",Goal:"must not execute",Assignments:[]collab.Assignment{{Participant:"builder",Responsibility:"build"}}}
 select{case admission:=<-room.Admissions():if admission.Admitted||admission.WorkID!="unready"||admission.Err==nil{panic("unready room admitted")};case <-ctx.Done():panic(ctx.Err())}
 if room.Snapshot().Room.Ready||room.Snapshot().Room.AcceptedWork!=0{panic("invalid room readiness")}
 if err:=room.Stop();err!=nil{panic(err)}
 select{case <-room.Done():case <-ctx.Done():panic(ctx.Err())}
 if err:=room.Close();err!=nil{panic(err)}
 roomInput<-collab.Work{ID:"caller-owned"}
 connectionInput:=make(chan collab.Work,1)
 zeroRevisions:=0
 connection,err:=collab.RunConnection(ctx,collab.RunConnectionOptions{ConnectionOptions:collab.ConnectionOptions{Participants:[2]string{"author","reviewer"},Work:connectionInput,ReviewRevise:&collab.ReviewReviseOptions{Author:"author",Reviewer:"reviewer",MaxRevisions:&zeroRevisions}},MaxAdmittedWork:1,MaxElapsed:time.Second})
 if err!=nil{panic(err)}
 if connection.Core().AssignedAdmissions()!=connection.Admissions()||connection.Core().AssignedOutcomes()!=connection.Outcomes(){panic("connection output identity")}
 if len(agents.ConnectionOperations())!=6{panic("connection catalog")}
 if _,err:=connection.Tools("author");err!=nil{panic(err)}
 connectionInput<-collab.Work{ID:"unready-pair",Goal:"no native task",Assignments:[]collab.Assignment{{Participant:"author",Responsibility:"write"},{Participant:"reviewer",Responsibility:"review"}}}
 select{case a:=<-connection.Admissions():if a.Admitted||a.Err==nil{panic("unready connection admitted")};case <-ctx.Done():panic(ctx.Err())}
 if err:=connection.Stop();err!=nil{panic(err)}
 select{case <-connection.Done():case <-ctx.Done():panic(ctx.Err())}
 if err:=connection.Close();err!=nil{panic(err)}

 textContract:=agents.PipelineValueContract{Kind:agents.PipelineText,MaxBytes:64}
 graph,err:=agents.CompilePipelineGraph(agents.PipelineGraph{Input:textContract,Stages:[]agents.PipelineStage{{ID:"source",Participant:"author",Responsibility:"produce",Input:agents.PipelineInputTransform{Mode:agents.PipelineIdentity,IncludeRoot:true,Output:textContract},Output:textContract,Branch:agents.PipelineBranchPolicy{Mode:agents.PipelineBranchTerminal}}}});if err!=nil{panic(err)}
 pipelineInput:=make(chan agents.PipelineWork,1)
 pipeline,err:=collab.RunPipeline(ctx,collab.RunPipelineOptions{PipelineOptions:collab.PipelineOptions{Graph:graph,Work:pipelineInput,StatusPolicy:func(_ context.Context,_ agents.PipelineWorkReport,s agents.PipelineWorkSnapshot)(agents.PipelineStatusDecision,error){return agents.PipelineStatusDecision{Revision:s.Revision},nil}},MaxAdmittedWork:1,MaxElapsed:time.Second});if err!=nil{panic(err)}
 if pipeline.Core().AssignedAdmissions()!=pipeline.Admissions()||pipeline.Core().AssignedOutcomes()!=pipeline.Outcomes()||pipeline.Events()!=pipeline.Core().Events(){panic("pipeline output identity")}
 pipelineInput<-agents.PipelineWork{ID:"typed-unready",Input:agents.PipelineValue{Kind:agents.PipelineText,Text:"root"},Goal:"no borrowed Agent"}
 select{case a:=<-pipeline.Admissions():if a.Admitted||a.Err==nil{panic("unready graph admitted")};case <-ctx.Done():panic(ctx.Err())}
 if err:=pipeline.Stop();err!=nil{panic(err)}
 select{case <-pipeline.Done():case <-ctx.Done():panic(ctx.Err())}
 if err:=pipeline.Close();err!=nil{panic(err)}
 _=agents.PipelineStageDecision{StageID:"source",State:agents.PipelineSucceeded,Accept:true}
 _=agents.PipelineStageProposal{WorkID:"root",OutputID:"evidence",Key:"host-revision",Revision:1}
 _=agents.PipelineRecord{StageID:"source",Consumed:[]string{"edge"}}

 _=collab.Outcome{Work:agents.AssignedWorkSnapshot{WorkID:"public"}}
 _=agents.Task{"builder","positional compatibility"}
}
GO
go mod tidy
go build ./...
go run .
