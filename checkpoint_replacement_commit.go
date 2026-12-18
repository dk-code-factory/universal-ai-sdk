package agents

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
)

// Every entry of this detached cut names its complete interval. End uses twenty
// decimal digits so final binding cannot enlarge the preflighted byte budget.
type checkpointReplacementBatch struct {
	RequestID string `json:"requestId"`
	First     uint64 `json:"first"`
	End       string `json:"end"`
}
type checkpointReplacementSlot struct {
	Source     checkpointReference `json:"source"`
	Retired    checkpointReference `json:"retired"`
	Next       checkpointReference `json:"next"`
	Fence      checkpointReference `json:"fence"`
	WorkBefore checkpointReference `json:"workBefore"`
	WorkAfter  checkpointReference `json:"workAfter"`
}
type checkpointReplacementCommit struct {
	Before          checkpointOwnerRevision     `json:"before"`
	After           checkpointOwnerRevision     `json:"after"`
	OwnershipBefore uint64                      `json:"ownershipBefore"`
	OwnershipAfter  uint64                      `json:"ownershipAfter"`
	MemberBefore    checkpointReference         `json:"memberBefore"`
	MemberRetired   checkpointReference         `json:"memberRetired"`
	MemberAfter     checkpointReference         `json:"memberAfter"`
	Slots           []checkpointReplacementSlot `json:"slots"`
}
type checkpointReplacementCut struct {
	batch   *checkpointJournalBatch
	request *checkpointReplacementObserver
	counts  *checkpointCountOwner
}

// All original owner caches are installed only after every detached admission
// succeeds. h.mu hides those caches until publication. Synchronous retirement
// hooks then observe their preflighted terminal state and perform no append.
func (h *Collaboration) checkpointReplacementCutLocked(r *replacementRecord, lease *collaborationLease, plan *workEffectsPlan) (_ *checkpointReplacementCut, err error) {
	if h.journal == nil {
		return nil, nil
	}
	b, err := h.journal.beginBatch()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			b.abort()
		}
	}()
	if err = b.charge(uint64(len(h.checkpointOwners.members)+len(h.checkpointOwners.works)+len(h.checkpointOwners.capabilities)+len(plan.changes)) * 1024); err != nil {
		return nil, err
	}
	// Retirement prepares copied delivery/request observers and their install
	// closures too. Charge their bounded container storage before building it.
	routing := len(h.peers.routes)
	for _, route := range h.peers.routes {
		routing += len(route.deliveries)
	}
	if err = b.charge(uint64(routing) * 1024); err != nil {
		return nil, err
	}
	owners := *h.checkpointOwners
	owners.members, owners.works, owners.capabilities = maps.Clone(owners.members), maps.Clone(owners.works), maps.Clone(owners.capabilities)
	s := &Collaboration{journal: b.draft, checkpointOwners: &owners, peers: h.peers, leases: h.leases, membershipRevision: h.membershipRevision}
	first := len(b.draft.snapshot.Records)
	q := r.checkpoint.request.row.Request
	b.draft.replacementBatch = &checkpointReplacementBatch{q.RequestID, uint64(first) + 1, strconv.FormatUint(^uint64(0), 10)}
	ref := func(j *checkpointJournal, kind, id string) checkpointReference {
		for _, row := range j.rows {
			if row.Kind == kind && row.ID == id {
				return checkpointReference{kind, id, row.Version}
			}
		}
		return checkpointReference{kind, id, 0}
	}
	member := h.checkpointOwners.members[r.source].row
	v := &checkpointReplacementCommit{Before: q.Revision, After: q.Revision, OwnershipBefore: h.ownership.revision, OwnershipAfter: h.ownership.revision, MemberBefore: ref(b.draft, "participant", member.ID)}
	v.After.State++
	v.After.Membership++
	v.After.Work, v.After.Grants = strings.Repeat("0", 64), strings.Repeat("0", 64)
	if len(plan.changes) > 0 {
		v.OwnershipAfter++
	}
	for _, change := range plan.changes {
		a, e := s.checkpointPipelineAssignment(change.work, change.old, false)
		if e != nil {
			return nil, e
		}
		v.Slots = append(v.Slots, checkpointReplacementSlot{Source: ref(b.draft, "assignment", a.ID), WorkBefore: ref(b.draft, "work", change.work.row.WorkID)})
	}
	s.checkpointReleaseLocked(r.source, h.membershipRevision+1)
	if s.err != nil {
		return nil, s.err
	}
	v.MemberRetired = ref(b.draft, "participant", member.ID)
	if err = s.checkpointAttachLocked(q.Participant, "participant", lease, lease.revision, lease.agent.c.collaborationTools.grantRevision+1); err != nil {
		return nil, err
	}
	v.MemberAfter = ref(b.draft, "participant", lease.agent.c.id)
	for id, owner := range owners.capabilities {
		g := owner.row.Grant
		if g == nil || g.Kind == "operation" || g.AgentID != q.SourceAgentID || g.LeaseRevision != r.source.revision {
			continue
		}
		state := "revoked"
		for _, change := range plan.changes {
			if g.WorkID == change.work.row.WorkID {
				state = "reassigned"
			}
		}
		if err = s.checkpointEndCapabilityLocked(id, state); err != nil {
			return nil, err
		}
	}
	var installs []func()
	if err = h.checkpointRetireRoutingLocked(s, plan, &installs); err != nil {
		return nil, err
	}
	for i, change := range plan.changes {
		a, _ := s.checkpointPipelineAssignment(change.work, change.old, true)
		n, _ := s.checkpointPipelineAssignment(change.work, change.next, false)
		// Cite the first actual retirement, independently of a later task fact
		// that the original fence may append to this same retired generation.
		v.Slots[i].Retired = checkpointReference{"assignment", a.ID, v.Slots[i].Source.Version + 1}
		v.Slots[i].Next = ref(b.draft, "assignment", n.ID)
		v.Slots[i].Fence = ref(b.draft, "fence", change.fence.row.ID)
		v.Slots[i].WorkAfter = ref(b.draft, "work", change.work.row.WorkID)
	}
	var counts *checkpointCountOwner
	if h.limits != nil && h.limits.checkpoint != nil && !h.limits.checkpoint.failed.Load() {
		if err = b.charge(h.limits.checkpointCost()); err != nil {
			return nil, err
		}
		n := h.limits.checkpointClone()
		n.invalidateLeaseCoreLocked(r.source)
		rows, e := n.checkpointRows(h.limits, b.draft.snapshot.Position.JournalSequence+1, "")
		if e != nil {
			return nil, e
		}
		if err = s.checkpointCountRowsLocked(rows...); err != nil {
			return nil, err
		}
		counts = h.limits.checkpoint
	}
	o := *r.checkpoint.request
	o.h = s
	end := o.row
	end.Phase, end.DecisionID, end.CandidateAgentID, end.Result, end.Commit = "outcome", r.row.DecisionID, r.row.CandidateAgentID, r.checkpoint.approved, v
	if err = o.appendLocked(end, false); err != nil {
		return nil, err
	}
	last := fmt.Sprintf("%020d", len(b.draft.snapshot.Records))
	for i := first; i < len(b.draft.snapshot.Records); i++ {
		b.draft.snapshot.Records[i].ReplacementBatch.End = last
	}
	if err = checkpointReplacementHistory(b.draft.snapshot.Records); err != nil {
		return nil, err
	}
	// No fallible operation remains before the original H1 write set. Native
	// producers remain excluded by this batch; no host callback runs here.
	*h.checkpointOwners = owners
	for _, install := range installs {
		install()
	}
	o.h = h
	*r.checkpoint.request = o
	if counts != nil {
		counts.staged = true
	}
	return &checkpointReplacementCut{batch: b, request: r.checkpoint.request, counts: counts}, nil
}

func (c *checkpointReplacementCut) commit(actual CoordinatorRevision) {
	d := c.batch.draft
	// Only two fixed-width SHA-256 scalars were unknown before H1's actual
	// retirement effects. Binding them performs no allocation of owner rows,
	// admission, caller serialization, validation or callback after mutation.
	last := d.snapshot.Records[len(d.snapshot.Records)-1].ReplacementPreparation
	last.Commit.After.Grants, last.Commit.After.Work = actual.Peer.Grants, actual.Work
	c.request.row.Commit.After = last.Commit.After
	c.batch.commit()
	if c.counts != nil {
		c.counts.staged = false
	}
}

// Prefixes ending inside a replacement are incomplete, even if their individual
// owner rows are valid. Removing or splicing an interval is never readback proof.
func checkpointReplacementHistory(records []checkpointJournalRecord) error {
	for i := 0; i < len(records); i++ {
		g := records[i].ReplacementBatch
		if g == nil {
			if v := records[i].ReplacementPreparation; v != nil && (v.Commit != nil || v.Result != nil && v.Result.Applied) {
				return checkpointFailure(errCheckpointInvalid, "replacement_interval", nil)
			}
			continue
		}
		last, e := strconv.ParseUint(g.End, 10, 64)
		if e != nil || len(g.End) != 20 || !checkpointRecordLabel(g.RequestID) || g.First != uint64(i)+1 || last < g.First || last > uint64(len(records)) {
			return checkpointFailure(errCheckpointInvalid, "replacement_interval", nil)
		}
		for k := i; k < int(last); k++ {
			if records[k].ReplacementBatch == nil || *records[k].ReplacementBatch != *g || records[k].Sequence != uint64(k)+1 {
				return checkpointFailure(errCheckpointInvalid, "replacement_interval", nil)
			}
			v := records[k].ReplacementPreparation
			if k == int(last)-1 {
				if v == nil || v.Commit == nil || v.Request.RequestID != g.RequestID {
					return checkpointFailure(errCheckpointInvalid, "replacement_interval", nil)
				}
			} else if v != nil && v.Commit != nil {
				return checkpointFailure(errCheckpointInvalid, "replacement_interval", nil)
			}
		}
		i = int(last) - 1
	}
	return nil
}

func checkpointReplacementCommitGraph(v *checkpointReplacementObservation, x *checkpointIdentityIndex, history map[checkpointReference]checkpointStateRecord) bool {
	if v == nil || v.Commit == nil {
		return v == nil || v.Result == nil || !v.Result.Applied
	}
	c, q := v.Commit, v.Request
	lookup := func(ref checkpointReference) checkpointStateRecord {
		if row, ok := x.records[[2]string{ref.Kind, ref.ID}]; ok && row.Version == ref.Version {
			return row
		}
		return history[ref]
	}
	a, b, n := lookup(c.MemberBefore).Participant, lookup(c.MemberRetired).Participant, lookup(c.MemberAfter).Participant
	if c.Before != q.Revision || !checkpointRevisionValid(c.After) || len(c.After.Grants) != 64 || len(c.After.Work) != 64 || c.After.State != c.Before.State+1 || c.After.Membership != c.Before.Membership+1 || c.After.Groups != c.Before.Groups || len(c.Slots) != len(q.Assignments) || a == nil || b == nil || n == nil || !a.Current || a.Retired || b.Current || !b.Retired || !n.Current || n.Retired || a.AgentID != q.SourceAgentID || b.AgentID != a.AgentID || n.AgentID != v.CandidateAgentID || a.Participant != q.Participant || b.Participant != q.Participant || n.Participant != q.Participant || a.LeaseRevision != v.SourceLease || b.LeaseRevision != a.LeaseRevision || n.LeaseRevision != c.After.Membership || b.MembershipRevision != c.After.Membership || n.MembershipRevision != c.After.Membership || c.MemberRetired.Kind != c.MemberBefore.Kind || c.MemberRetired.ID != c.MemberBefore.ID || c.MemberRetired.Version != c.MemberBefore.Version+1 {
		return false
	}
	wantOwnership := c.OwnershipBefore
	if len(c.Slots) > 0 {
		wantOwnership++
	}
	if c.OwnershipAfter != wantOwnership {
		return false
	}
	for i, slot := range c.Slots {
		ref := q.Assignments[i]
		s, r, next := lookup(slot.Source).Assignment, lookup(slot.Retired).Assignment, lookup(slot.Next).Assignment
		f := lookup(slot.Fence).Fence
		wb, wa := lookup(slot.WorkBefore).Work, lookup(slot.WorkAfter).Work
		if s == nil || r == nil || next == nil || f == nil || wb == nil || wa == nil || s.Retired || !r.Retired || next.Retired || next.Unowned || !next.ContinuationBlocked || next.TaskID != "" || s.WorkID != ref.WorkID || s.AssignmentID != ref.AssignmentID || s.Epoch != ref.Epoch || s.Participant != q.Participant || s.AgentID != q.SourceAgentID || r.WorkID != s.WorkID || r.AssignmentID != s.AssignmentID || r.AgentID != s.AgentID || r.Participant != s.Participant || r.Epoch != s.Epoch || next.WorkID != s.WorkID || next.AssignmentID != s.AssignmentID || next.Epoch != s.Epoch+1 || next.AgentID != v.CandidateAgentID || next.Participant != s.Participant || f.WorkID != s.WorkID || f.AssignmentID != s.AssignmentID || f.AgentID != s.AgentID || f.Participant != s.Participant || f.Epoch != s.Epoch || f.OwnershipRevision != c.OwnershipAfter || wb.WorkID != s.WorkID || wa.WorkID != s.WorkID || wb.OwnerRevision != ref.Revision || wa.OwnerRevision != ref.Revision+1 {
			return false
		}
		if slot.Source.Kind != slot.Retired.Kind || slot.Source.ID != slot.Retired.ID || slot.Retired.Version != slot.Source.Version+1 || slot.WorkAfter.Kind != slot.WorkBefore.Kind || slot.WorkAfter.ID != slot.WorkBefore.ID || slot.WorkAfter.Version != slot.WorkBefore.Version+1 {
			return false
		}
	}
	return true
}
