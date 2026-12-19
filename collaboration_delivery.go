package agents

import (
	"context"
	"errors"
	"runtime"
)

// WorkDeliveryMode controls when admitted work becomes eligible for announcement.
type WorkDeliveryMode string

const (
	WorkDeliveryOverlap WorkDeliveryMode = "overlap"
	WorkDeliveryFIFO    WorkDeliveryMode = "fifo"
)

// WorkDeliveryOptions is fixed for a collaboration. Zero selects overlap with
// MaxActive=MaxPending, 4096 outstanding native intents and 16 MiB of intent
// content. MaxPending independently bounds admitted work waiting for activation.
// FIFO requires MaxActive zero or one. Limits must be positive after defaults;
// MaxActive cannot exceed MaxPending. Existing controller/provider admission is
// still authoritative for execution and spending. A nil Delivery option preserves
// immediate controller queuing when Limits is nil and WorkLiveness is nil or
// Disabled. Opted-in Limits or enabled WorkLiveness with nil Delivery selects
// default fair overlap; a nonnil Delivery uses its configured mode and limits.
type WorkDeliveryOptions struct {
	Mode           WorkDeliveryMode
	MaxActive      int
	MaxIntents     int
	MaxIntentBytes int
}

// WorkAnnouncement separates intended content, submission and SDK task acceptance.
// Accepted means task.queued, not that Backend.Run began or the model read it.
// TaskID, content and original assignment attribution remain after settlement.
type WorkAnnouncement struct {
	Correlation
	AgentID, AssignmentID string
	Epoch                 uint64
	Content               string
	State                 string // pending, ready, submitting, accepted, settled, rejected
	Accepted              bool
	TaskID                string
	Err                   error
}

// WorkDeliveryRecord is copied from the same owner as work status. AdmissionSequence
// orders successful SDK admissions across producers and both work input channels.
// ActivationSequence is zero until a token is reserved. Settled releases it once,
// after host terminal status and actual task/routing/policy settlement.
type WorkDeliveryRecord struct {
	CollaborationID, WorkID               string
	AdmissionSequence, ActivationSequence uint64
	Phase                                 string // pending, active, cancelling, settled
	Announcements                         []WorkAnnouncement
	Settled                               bool
	Err                                   error
}

// WorkDeliverySnapshot retains full delivery lifetimes in Active even with nil
// delivery configuration. MaxActive limits activation only when Configured is true.
type WorkDeliverySnapshot struct {
	Configured                                                     bool
	Mode                                                           WorkDeliveryMode
	MaxActive, MaxPending                                          int
	Pending, Active, ReadyIntents, OutstandingIntents, IntentBytes int
	Work                                                           []WorkDeliveryRecord
}

type collaborationIntentRequest struct {
	checkpoint *checkpointNativeObserver
	// Initialized before dispatch; owns internal binding before host event delivery.
	event func(Event)

	guard    *nativeIntentGuard
	finished bool
	taskID   string

	limit *collaborationAttemptClaim

	context      context.Context
	intent       collaborationNativeIntent
	work         *collaborationWork
	announcement int // -1 for follow-ups, whose C2/C3 records retain task history
	done         chan struct{}
	stopWake     func() bool
	stageStop    func() bool
	stageCancel  context.CancelFunc
	result       Result
	err          error
}
type collaborationIntentQueue struct {
	workOrder []string
	byWork    map[string][]*collaborationIntentRequest
	last      string
	busy      *collaborationIntentRequest
}

func normalizeWorkDelivery(o *CollaborationOptions) error {
	d := new(WorkDeliveryOptions)
	if o.Delivery != nil {
		*d = *o.Delivery
	}
	o.Delivery = d
	if d.Mode == "" {
		d.Mode = WorkDeliveryOverlap
	}
	if d.Mode != WorkDeliveryOverlap && d.Mode != WorkDeliveryFIFO {
		return errors.New("unknown work delivery mode")
	}
	if d.MaxActive < 0 || d.MaxIntents < 0 || d.MaxIntentBytes < 0 {
		return errors.New("work delivery limits cannot be negative")
	}
	if d.Mode == WorkDeliveryFIFO {
		if d.MaxActive > 1 {
			return errors.New("FIFO permits one active work item")
		}
		d.MaxActive = 1
	} else if d.MaxActive == 0 {
		d.MaxActive = o.MaxPending
	}
	if d.MaxActive > o.MaxPending {
		return errors.New("active work limit exceeds pending bound")
	}
	if d.MaxIntents == 0 {
		d.MaxIntents = 4096
	}
	if d.MaxIntentBytes == 0 {
		d.MaxIntentBytes = 16 << 20
	}
	return nil
}
func (h *Collaboration) deliveryPendingLocked() int {
	n := 0
	for _, w := range h.work {
		if w.delivery.Phase == "pending" {
			n++
		}
	}
	return n
}
func (h *Collaboration) deliveryFullLocked() bool {
	if !h.deliveryConfigured {
		// Legacy admission capacity ends at the original native outcome. Routing
		// still holds the separate full-settlement lifetime used by recovery and
		// shutdown. Assigned work retains its host-authoritative settlement bound.
		unfinished := 0
		for _, w := range h.work {
			if w.assigned != nil {
				if !w.assigned.row.Settled {
					unfinished++
				}
			} else if w.row.Outcome == nil {
				unfinished++
			}
		}
		return unfinished >= h.options.MaxPending
	}
	return h.deliveryPendingLocked() >= h.options.MaxPending
}
func (h *Collaboration) admitDeliveryLocked(w *collaborationWork) {
	h.deliverySequence++
	w.delivery = WorkDeliveryRecord{CollaborationID: h.id, WorkID: w.row.WorkID, AdmissionSequence: h.deliverySequence, Phase: "pending"}
	if w.assigned != nil {
		for _, a := range w.assigned.assignments {
			if w.pipeline != nil {
				continue
			}
			if a.lease == nil {
				continue
			}
			i := h.assignmentIntent(w, a)
			w.delivery.Announcements = append(w.delivery.Announcements, WorkAnnouncement{Correlation: i.correlation, AgentID: a.row.AgentID, AssignmentID: a.row.AssignmentID, Epoch: a.row.Epoch, Content: i.prompt, State: "pending"})
		}
	} else {
		w.delivery.Announcements = []WorkAnnouncement{{Correlation: w.row.Correlation, AgentID: w.row.AgentID, Content: w.row.Goal, State: "pending"}}
	}
	// A bounded cancellation notification wakes FIFO even without later admissions.
	w.stopWake = context.AfterFunc(w.context, h.signal)
	h.signal()
}

// h.mu owns activation, tokens, intent queues and immutable instance claims.
// Intake closure drains; cancellation invalidates pending activation instead.
func (h *Collaboration) advanceDeliveryLocked() {
	// A ready notification can win the select against context cancellation.
	// Observe that cancellation before granting another activation or intent.
	if !h.stopping {
		if err := h.context.Err(); err != nil {
			h.stopLocked(err)
		}
	}
	for _, w := range h.work {
		if w.historical || w.delivery.Settled {
			continue
		}
		if w.delivery.Phase == "pending" && w.context.Err() != nil {
			h.activateDeliveryLocked(w, false)
		}
		if h.workSettledLocked(w) {
			if w.delivery.Phase == "active" {
				h.deliveryActive--
			}
			h.active--
			h.checkpointWorkLocked(w, "", false, true, "", nil)
			w.delivery.Phase, w.delivery.Settled = "settled", true
			h.retireLimitWorkLocked(w)
			if w.stopWake != nil {
				w.stopWake()
			}
		}
	}
	for _, w := range h.work {
		if h.deliveryConfigured && h.deliveryActive >= h.options.Delivery.MaxActive {
			break
		}
		if w.delivery.Phase != "pending" {
			continue
		}
		if !h.workEligibleLocked(w) {
			continue
		}
		if h.activationSequence == ^uint64(0) {
			h.stopLocked(ErrWorkLimit)
			break
		}
		h.activateDeliveryLocked(w, true)
	}
	h.dispatchNativeIntentsLocked()
}
func (h *Collaboration) activateDeliveryLocked(w *collaborationWork, token bool) {
	if token {
		h.activationSequence++
		w.delivery.ActivationSequence = h.activationSequence
		h.deliveryActive++
		w.delivery.Phase = "active"
	} else {
		// Canceled before activation: complete the original recovery path without a
		// token or fictional native acceptance. Outcome writers remain sole owners.
		w.delivery.Phase = "cancelling"
	}
	h.checkpointWorkLocked(w, "", w.context.Err() != nil, false, "", nil)
	if h.checkpointOwners != nil && h.checkpointOwners.failed {
		h.stopLocked(h.err)
	}
	if w.assigned != nil {
		for _, a := range w.assigned.assignments {
			if a.lease == nil {
				continue
			}
			h.startAssignmentLocked(w, a)
		}
	} else {
		prompt := w.row.Goal
		if a := w.legacyOwner; a != nil && a.freshIntentID != "" {
			prompt = a.content
			w.delivery.Announcements = []WorkAnnouncement{{Correlation: w.row.Correlation, AgentID: w.row.AgentID, Content: prompt, State: "pending"}}
		}
		w.initial = h.enqueueNativeIntentLocked(w.context, collaborationNativeIntent{kind: "work", assignment: w.legacyOwner, lease: w.lease, correlation: w.row.Correlation, prompt: prompt, event: h.emit}, 0)
		go h.execute(w.context, w, w.lease)
	}
}
func (h *Collaboration) enqueueNativeIntentLocked(ctx context.Context, intent collaborationNativeIntent, announcement int) *collaborationIntentRequest {
	w := h.byID[intent.correlation.WorkID]
	r := &collaborationIntentRequest{context: ctx, intent: intent, work: w, announcement: announcement, done: make(chan struct{})}
	if a := intent.assignment; intent.kind == "assignment" && a != nil && a.checkpointNative != nil {
		r.checkpoint, a.checkpointNative = a.checkpointNative, nil
		r.context = context.WithValue(r.context, checkpointNativeKey{}, r.checkpoint)
	}
	r.event = h.nativeIntentEvent(r)
	if w != nil && w.pipeline != nil && intent.assignment != nil && intent.assignment.pipelineContext != nil {
		stageContext, cancel := context.WithCancel(r.context)
		r.context = stageContext
		r.stageCancel = cancel
		r.stageStop = context.AfterFunc(intent.assignment.pipelineContext, cancel)
	}
	if a := intent.assignment; a != nil && a.checkpointClaim != nil {
		h.bindNativeLimitLocked(r, a.checkpointClaim)
		a.checkpointClaim = nil
	}
	prepared := r.checkpoint != nil
	if w != nil && w.pipeline != nil && intent.assignment != nil && intent.kind != "assignment" && !h.pipelineTargetEligibleLocked(w, intent.assignment) {
		h.rejectNativeIntentLocked(r, ErrPipeline)
		return r
	}
	if w != nil && w.pipeline != nil && intent.assignment == nil && intent.kind != "supervisor" && intent.kind != "schema_repair" {
		h.rejectNativeIntentLocked(r, ErrPipeline)
		return r
	}

	if intent.ping != nil {
		if !h.liveness.validPingLocked(intent.ping) {
			h.rejectNativeIntentLocked(r, ErrWorkStatusStale)
			return r
		}
		if h.limits == nil {
			r.context = context.WithValue(r.context, nativeIntentGuardKey{}, &nativeIntentGuard{liveness: intent.ping})
		}
	}
	if !h.deliveryConfigured {
		if r.intent.assignment == nil && w != nil && w.assigned != nil && w.pipeline == nil {
			for _, a := range w.assigned.assignments {
				if a.lease == intent.lease {
					r.intent.assignment = a
					break
				}
			}
		}
		if r.intent.assignment != nil {
			r.context = context.WithValue(r.context, assignmentContextKey{}, r.intent.assignment)
		}
		// Keep ownership/acceptance identity on the existing immediate submission
		// path without opting the collaboration into configured delivery ordering.
		if err := h.prepareOwnershipIntentLocked(r); err != nil {
			h.rejectNativeIntentLocked(r, err)
			return r
		}
		h.composeOwnershipGuardLocked(r)
		h.intentCount++
		h.intentBytes += len(intent.prompt)
		h.nativeActive++
		if w != nil {
			w.nativeActive++
		}
		if err := h.checkpointNativeIntentLocked(r); err != nil {
			h.finishNativeIntentLocked(nil, r, Result{}, err, false)
			h.stopLocked(err)
			return r
		}
		h.checkpointTrackIntentLocked(r)
		go h.submitNativeIntent(nil, r)
		return r
	}

	if err := ctx.Err(); err != nil && !prepared {
		h.rejectNativeIntentLocked(r, err)
		return r
	}
	if !prepared && (intent.lease == nil || intent.lease.context.Err() != nil) {
		h.rejectNativeIntentLocked(r, ErrClosed)
		return r
	}
	if w == nil || w.delivery.Phase != "active" || w.delivery.Settled {
		h.rejectNativeIntentLocked(r, ErrWorkStatusStale)
		return r
	}
	if h.intentCount >= h.options.Delivery.MaxIntents || len(intent.prompt) > h.options.Delivery.MaxIntentBytes-h.intentBytes {
		h.rejectNativeIntentLocked(r, ErrWorkLimit)
		h.stopLocked(ErrWorkLimit)
		return r
	}
	if intent.assignment == nil && w.assigned != nil && w.pipeline == nil {
		for _, a := range w.assigned.assignments {
			if a.lease == intent.lease {
				r.intent.assignment = a
				break
			}
		}
	}
	if r.intent.assignment != nil {
		r.context = context.WithValue(r.context, assignmentContextKey{}, r.intent.assignment)
	}
	if err := h.prepareOwnershipIntentLocked(r); err != nil {
		h.rejectNativeIntentLocked(r, err)
		return r
	}
	if err := h.prepareNativeLimitLocked(r); err != nil {
		h.rejectNativeIntentLocked(r, err)
		return r
	}
	h.composeOwnershipGuardLocked(r)
	if err := h.checkpointNativeIntentLocked(r); err != nil {
		h.rejectNativeIntentLocked(r, err)
		h.stopLocked(err)
		return r
	}
	h.checkpointTrackIntentLocked(r)
	q := h.intentQueues[intent.lease]
	if q == nil {
		q = &collaborationIntentQueue{byWork: make(map[string][]*collaborationIntentRequest)}
		h.intentQueues[intent.lease] = q
	}
	id := intent.correlation.WorkID
	if _, ok := q.byWork[id]; !ok {
		q.workOrder = append(q.workOrder, id)
	}
	q.byWork[id] = append(q.byWork[id], r)
	h.intentCount++
	h.intentBytes += len(intent.prompt)
	h.nativeActive++
	w.nativeActive++
	if announcement >= 0 {
		w.delivery.Announcements[announcement].State = "ready"
	}
	r.stopWake = context.AfterFunc(r.context, h.signal)
	h.signal()
	return r
}
func (h *Collaboration) bindNativeTaskLocked(r *collaborationIntentRequest, task *TaskHandle) {
	if r.intent.kind == "work" {
		r.work.task = task
		close(r.work.ready)
	}
	if r.intent.kind == "assignment" {
		r.intent.assignment.task = task
		close(r.intent.assignment.ready)
	}
}
func (h *Collaboration) rejectNativeIntentLocked(r *collaborationIntentRequest, err error) {
	_ = r.checkpoint.outcome(Result{}, err)
	if e := r.checkpoint.observe("waited", "", false, nil, err); e != nil {
		err = errors.Join(err, e)
	}
	if r.stageStop != nil {
		r.stageStop()
		r.stageCancel()
	}
	r.err = err
	r.finished = true
	h.reconcileRejectedOwnershipLocked()
	h.finishNativeLimitLocked(r)
	if r.intent.ping != nil {
		h.liveness.pingSettledLocked(r.intent.ping, Result{}, err)
	}
	h.bindNativeTaskLocked(r, nil)
	if r.announcement >= 0 {
		a := &r.work.delivery.Announcements[r.announcement]
		a.State = "rejected"
		a.Err = err
		r.work.delivery.Err = err
	}
	close(r.done)
	if h.checkpointOwners != nil {
		delete(h.checkpointOwners.native, r)
	}
}
func (h *Collaboration) dispatchNativeIntentsLocked() {
	for lease, q := range h.intentQueues {
		// Invalid ready claims retire without waiting for the current native turn.
		for _, id := range q.workOrder {
			list := q.byWork[id]
			kept := list[:0]
			for _, r := range list {
				err := r.context.Err()
				if err == nil {
					err = lease.context.Err()
				}
				if err == nil {
					err = h.ownershipIntentReadyLocked(r)
				}
				if err == nil {
					err = h.nativeLimitReadyLocked(r)
				}
				if err == nil && r.intent.ping != nil && !h.liveness.validPingLocked(r.intent.ping) {
					err = ErrWorkStatusStale
				}
				if err == nil {
					kept = append(kept, r)
					continue
				}
				h.finishNativeIntentLocked(q, r, Result{}, err, false)
			}
			q.byWork[id] = kept
		}
		if q.busy != nil {
			continue
		}
		start := 0
		for i, id := range q.workOrder {
			if id == q.last {
				start = i + 1
				break
			}
		}
		for n := 0; n < len(q.workOrder); n++ {
			id := q.workOrder[(start+n)%len(q.workOrder)]
			list := q.byWork[id]
			if len(list) == 0 {
				continue
			}
			r := list[0]
			q.byWork[id] = list[1:]
			q.last = id
			q.busy = r
			if r.announcement >= 0 {
				r.work.delivery.Announcements[r.announcement].State = "submitting"
			}
			go h.submitNativeIntent(q, r)
			break
		}
	}
}
func (h *Collaboration) finishNativeIntentLocked(q *collaborationIntentQueue, r *collaborationIntentRequest, result Result, err error, bound bool) {
	if !bound {
		_ = r.checkpoint.outcome(Result{}, err)
		if e := r.checkpoint.observe("waited", "", false, nil, err); e != nil {
			err = errors.Join(err, e)
			h.stopLocked(e)
		}
	}
	if r.stageStop != nil {
		r.stageStop()
		r.stageCancel()
	}
	if !bound {
		h.bindNativeTaskLocked(r, nil)
	}
	if r.stopWake != nil {
		r.stopWake()
	}
	h.intentCount--
	h.intentBytes -= len(r.intent.prompt)
	h.nativeActive--
	if r.work != nil {
		r.work.nativeActive--
	}
	if q != nil && q.busy == r {
		q.busy = nil
	}
	r.result, r.err = result, err
	r.finished = true
	h.reconcileRejectedOwnershipLocked()
	h.finishNativeLimitLocked(r)
	if r.intent.ping != nil {
		h.liveness.pingSettledLocked(r.intent.ping, result, err)
	}
	if r.announcement >= 0 {
		a := &r.work.delivery.Announcements[r.announcement]
		a.Err = err
		if a.Accepted {
			a.State = "settled"
		} else {
			a.State = "rejected"
		}
		if err != nil {
			r.work.delivery.Err = err
		}
	}
	close(r.done)
	if h.checkpointOwners != nil {
		delete(h.checkpointOwners.native, r)
	}
	h.signal()
}
func (h *Collaboration) nativeIntentEvent(r *collaborationIntentRequest) func(Event) {
	return func(e Event) {
		if e.Type == "task.queued" {
			h.mu.Lock()
			r.taskID = e.TaskID
			h.ownershipTaskQueuedLocked(r, e.TaskID)
			if r.limit != nil {
				if e := h.limits.queuedLocked(r.limit, e.TaskID); e != nil {
					h.stopLocked(e)
				}
			}
			if r.announcement >= 0 {
				a := &r.work.delivery.Announcements[r.announcement]
				a.Accepted = true
				a.TaskID = e.TaskID
				a.State = "accepted"
				h.liveness.announcedLocked(r.work, r.intent.assignment, e.TaskID)
			}
			if r.intent.ping != nil {
				h.liveness.pingQueuedLocked(r.intent.ping, e.TaskID)
			}
			if r.intent.kind == "assignment" {
				r.intent.assignment.row.TaskID = e.TaskID
			}
			h.mu.Unlock()
		}
		if r.intent.event != nil {
			r.intent.event(e)
		}
	}
}
func (h *Collaboration) submitNativeIntent(q *collaborationIntentQueue, r *collaborationIntentRequest) {
	defer runtime.KeepAlive(r.intent.lease.agent)
	c := r.intent.lease.agent.c
	var task *TaskHandle
	var err error
	if h.deliveryConfigured {
		err = r.context.Err()
		if err == nil {
			err = r.intent.lease.context.Err()
		}
	}
	if err == nil && r.intent.ping != nil {
		h.mu.Lock()
		valid := h.liveness.validPingLocked(r.intent.ping)
		h.mu.Unlock()
		if !valid {
			err = ErrWorkStatusStale
		}
	}
	if err == nil && r.limit != nil {
		eligibility, e := h.nativeSpendingEligibility(r)
		if e != nil {
			err = e
		} else if !eligibility.Eligible {
			err = eligibility.Reason
		}
	}
	if err == nil {
		err = r.checkpoint.observe("submitting", "", false, nil, nil)
	}
	if err == nil {
		task, err = c.submitOwned(r.context, r.intent.prompt, nil, MessageOptions{Correlation: r.intent.correlation}, h, r.event)
	}
	// The final guard samples only SDK-owned channels under controller/clock
	// locks. Reconcile its generic cancellation after returning without a task,
	// when context methods are safe. The original work context retains a parent
	// deadline even if aggregate cancellation already canceled its execution child.
	if r.limit != nil && task == nil && err == context.Canceled {
		contextErr := r.context.Err()
		if contextErr == context.Canceled && r.work != nil {
			contextErr = r.work.context.Err()
		}
		if contextErr != nil && contextErr != context.Canceled {
			err = errors.Join(err, contextErr)
		}
	}
	h.mu.Lock()
	h.bindNativeTaskLocked(r, task)
	h.mu.Unlock()
	var result Result
	if err == nil {
		select {
		case <-task.done:
		case <-r.context.Done():
			c.cancelQueued(task)
		case <-r.intent.lease.context.Done():
			c.cancelQueued(task)
		}
		result, err = task.Wait(context.Background())
	}
	if observeErr := r.checkpoint.outcome(result, err); observeErr != nil {
		err = errors.Join(err, observeErr)
	}
	if observeErr := r.checkpoint.observe("waited", result.TaskID, false, nil, err); observeErr != nil {
		err = errors.Join(err, observeErr)
	}
	h.mu.Lock()
	if r.checkpoint != nil && r.checkpoint.err != nil {
		h.stopLocked(r.checkpoint.err)
	}
	h.finishNativeIntentLocked(q, r, result, err, true)
	h.mu.Unlock()
}
func (h *Collaboration) awaitNativeIntent(r *collaborationIntentRequest) (Result, error) {
	<-r.done
	return r.result, r.err
}
func (h *Collaboration) deliverySnapshotLocked() WorkDeliverySnapshot {
	s := WorkDeliverySnapshot{Configured: h.deliveryConfigured, Mode: h.options.Delivery.Mode, MaxActive: h.options.Delivery.MaxActive, MaxPending: h.options.MaxPending, Active: h.deliveryActive, Pending: h.deliveryPendingLocked(), OutstandingIntents: h.intentCount, IntentBytes: h.intentBytes}
	for _, q := range h.intentQueues {
		for _, list := range q.byWork {
			s.ReadyIntents += len(list)
		}
	}
	for _, w := range h.work {
		row := w.delivery
		row.Announcements = append([]WorkAnnouncement(nil), row.Announcements...)
		s.Work = append(s.Work, row)
	}
	return s
}
