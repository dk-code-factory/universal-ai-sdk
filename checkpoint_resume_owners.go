package agents

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
)

func checkpointRecoverySupervisor(h *Collaboration, d checkpointStateDocument, options SupervisorOptions) error {
	var latest *checkpointParticipantRecord
	for _, row := range d.Records {
		if p := row.Participant; p != nil && p.Role == "supervisor" && (latest == nil || p.Current || !latest.Current && p.LeaseRevision > latest.LeaseRevision) {
			latest = p
		}
	}
	if p := latest; p != nil {
		o, err := normalizeSupervisorOptions(options)
		if err != nil {
			return err
		}
		known := 0
		for _, row := range d.Records {
			if c := row.Policy; c != nil && c.Configuration != nil {
				for _, bound := range c.Configuration.Capacities {
					if strings.HasPrefix(bound.Kind, "supervisor.") {
						known++
					}
				}
				for _, bound := range c.Configuration.Timeouts {
					if bound.Kind == "supervisor.turn" {
						known++
					}
				}
			}
		}
		if known != 9 {
			return checkpointFailure(errCheckpointUnsupported, "recovery_supervisor_bounds", nil)
		}
		h.supervisor = &collaborationSupervisor{options: o, alias: p.Participant, historicalRole: p, context: h.context, cancel: func() {}, queue: make(chan *supervisorRequest), results: make(chan SupervisorResult)}
	}
	return nil
}

func (h *Collaboration) checkpointSupervisorEmptyLocked() bool {
	s := h.supervisor
	return s == nil || h.prepared && s.lease == nil && !s.attached && len(s.records) == 0 && s.active == 0 && s.policies == 0 && len(s.queue) == 0
}

func (h *Collaboration) checkpointRecoverySupervisorHistory(records []checkpointJournalRecord) error {
	s := h.supervisor
	money := checkpointRecoveryMoney(records)
	for _, observation := range records {
		if v := observation.Supervisor; v != nil {
			r := s.byRequest[v.RequestID]
			if r == nil {
				source := h.coordinator.byID[v.RequestID]
				if source == nil {
					return checkpointFailure(errCheckpointInvalid, "recovery_supervisor_request", nil)
				}
				r = &supervisorRequest{historical: true, finished: true, source: source, request: SupervisorRequest{Request: copyCoordinatorRequest(source.row.Request)}, deadline: checkpointStampTime(v.Deadline), record: SupervisorResult{RequestID: v.RequestID, RootID: v.RootID, ProposalID: source.row.Request.Proposal.ProposalID, WorkID: v.WorkID, Participant: v.Participant, AgentID: v.AgentID}}
				s.byRequest[v.RequestID], s.records = r, append(s.records, r)
			}
			r.record.State, r.record.Err, r.decisionID = v.State, checkpointRecoveryError(v.Error), v.DecisionID
			r.request.Repair = int(v.Attempt)
			if v.DecisionID != "" {
				if result, ok := h.coordinator.byDecision[v.DecisionID]; ok && v.Phase != "proposal" {
					result = copyCoordinatorResult(result)
					r.record.Decision = &result
				}
			}
			if v.StatusReportID != "" {
				status := WorkStatusResult{WorkID: v.WorkID, ReportID: v.StatusReportID, State: v.StatusState, Decision: WorkStatusDecision{Revision: v.StatusRevision}}
				if w := h.byID[v.WorkID]; w != nil && w.assigned != nil && v.StatusState != "pending" {
					for _, result := range w.assigned.row.Results {
						if result.ReportID == v.StatusReportID {
							status = result
						}
					}
				}
				if r.record.Status == nil {
					r.record.Status = &status
				}
				if v.Phase == "status_final" {
					r.record.StatusResult = &status
				}
			}
			if v.Phase == "turn" {
				s.turns++
				s.rootTurns[v.RootID]++
			}
		}
		if v := observation.Native; v != nil && v.Phase == "waited" && v.SupervisorRequestID != "" {
			if r := s.byRequest[v.SupervisorRequestID]; r != nil {
				if o := checkpointRecoveryOutcome(v.Outcome, money[v.IntentID], Correlation{CollaborationID: h.id, WorkID: v.Physical.WorkID, Participant: v.Physical.Participant}); o != nil {
					r.record.Turns = append(r.record.Turns, SupervisorTurn{Attempt: int(v.SupervisorAttempt), Outcome: *o})
					if len(o.Result.Structured) != 0 {
						var response SupervisorResponse
						if json.Unmarshal(o.Result.Structured, &response) == nil {
							r.record.Response = &response
						}
					}
				}
			}
		}
	}
	for _, used := range s.rootTurns {
		if used > s.options.MaxTurnsPerRoot {
			return ErrWorkLimit
		}
	}
	if len(s.records) > s.options.MaxRequests || s.turns > s.options.MaxTurns {
		return ErrWorkLimit
	}
	return nil
}

// Copy ordinary owners while preserving every already-exposed output channel.
// Only detached containers are changed before the single final transaction.
func (s *Collaboration) checkpointRecoveryOwners(h *Collaboration, av checkpointAuthorityEvidence, lifetime checkpointLifetimeEvidence) error {
	if h.coordinator != nil {
		copy := *h.coordinator
		s.coordinator = &copy
		copy.metadata = map[string]map[string]string{}
		s.checkpointOwners.metadataUnknown = map[string]bool{}
		if copy.participants != nil {
			policy := *copy.participants
			copy.participants = &policy
		}
		metadataReservations := map[string]string{}
		for _, observation := range av.Source.Journal.Records {
			if s.journal.reservations[observation.ReservationID].Terminal.Entries == 0 {
				continue
			}
			for _, change := range observation.Changes {
				if change.After.Metadata != nil {
					metadataReservations[change.After.ID] = observation.ReservationID
				}
			}
		}
		for _, row := range av.Source.Records {
			if m := row.Metadata; m != nil {
				s.checkpointOwners.metadataUnknown[m.Participant] = m.Values.FieldsOmitted || checkpointOneOf(m.Values.State, "omitted", "not_approved")
				values := map[string]string{}
				for _, item := range m.Values.Metadata {
					values[item.Key] = item.Value
				}
				copy.metadata[m.Participant] = values
				reservation := metadataReservations[row.ID]
				if reservation == "" {
					return checkpointFailure(errCheckpointInvalid, "recovery_metadata_owner", nil)
				}
				s.checkpointOwners.capabilities["metadata:"+m.Participant] = checkpointStateOwner{reservation, row}
			}
		}
		if err := s.checkpointRecoveryReplacements(av.Source.Journal.Records); err != nil {
			return err
		}
	}
	if h.peers != nil {
		copy := *h.peers
		s.peers = &copy
		copy.groups = map[string][]string{}
		for _, group := range av.Groups {
			copy.groups[group.Name] = slices.Clone(group.Participants)
		}
	}
	if err := s.checkpointRecoveryCoordination(av.Source.Journal.Records); err != nil {
		return err
	}
	if h.supervisor != nil {
		life, cancel := context.WithCancel(h.context)
		s.supervisor = &collaborationSupervisor{options: h.supervisor.options, alias: h.supervisor.alias, historicalRole: h.supervisor.historicalRole, context: life, cancel: cancel, queue: h.supervisor.queue, results: h.supervisor.results, byRequest: map[string]*supervisorRequest{}, rootTurns: map[string]int{}}
		if err := s.checkpointRecoverySupervisorHistory(av.Source.Journal.Records); err != nil {
			return err
		}
	}
	if err := s.checkpointRecoveryPipeline(av.Source.Journal.Records); err != nil {
		return err
	}
	if h.room != nil {
		copy := *h.room
		s.room = &copy
		if av.Source.Time.RoomStarted.Present {
			copy.started = checkpointStampTime(av.Source.Time.RoomStarted)
		}
		copy.accepted = int(av.Source.Time.RoomAccepted)
		if av.Source.Time.RoomDeadline.Present {
			copy.deadline = checkpointStampTime(av.Source.Time.RoomDeadline)
		}
		for _, d := range lifetime.Deadlines {
			if d.Kind == "room" {
				copy.deadline = checkpointStampTime(d.Effective)
			}
		}
	}
	if h.liveness == nil {
		return nil
	}
	copy := *h.liveness
	s.liveness = &copy
	copy.byKey = map[workLivenessKey]*workLivenessRecord{}
	native := map[string]*checkpointNativeRecord{}
	timeout := map[string]bool{}
	for _, record := range av.Source.Journal.Records {
		if v := record.Native; v != nil {
			native[v.IntentID] = v
		}
		for _, change := range record.Changes {
			if timer := change.After.Timer; timer != nil && !timer.Retired {
				for _, p := range timer.Pings {
					if p.Physical && !p.Logical && p.Generation == timer.Generation {
						timeout[p.ID] = true
					}
				}
			}
		}
	}
	for _, row := range lifetime.Timers {
		v := row.Timer
		w := s.byID[v.WorkID]
		if w == nil {
			return checkpointFailure(errCheckpointInvalid, "recovery_timer_work", nil)
		}
		key := workLivenessKey{w, checkpointRecoveryAssignment(w, v.AssignmentID, v.Epoch)}
		r := &workLivenessRecord{historical: true, owner: &copy, key: key, checkpointID: row.ID, checkpoint: &checkpointStateOwner{row: row}, row: WorkLivenessState{Correlation: Correlation{CollaborationID: h.id, WorkID: v.WorkID, Participant: v.Participant}, AgentID: v.AgentID, AssignmentID: v.AssignmentID, AnnouncementTaskID: v.AnnouncementTaskID, Epoch: v.OriginalEpoch, Generation: v.Generation, UpdateSequence: v.UpdateSequence, Retired: true, Reason: v.Reason, PingsIssued: int(v.PingsIssued), EscalationsIssued: int(v.EscalationsIssued), PhysicalOutstanding: v.Physical, LastReportID: v.LastReportID, LastUpdate: checkpointStampTime(v.LastUpdate), Deadline: checkpointStampTime(v.Deadline)}}
		for _, p := range v.Pings {
			ping := WorkPingReceipt{Correlation: r.row.Correlation, AgentID: v.AgentID, AssignmentID: v.AssignmentID, AnnouncementTaskID: v.AnnouncementTaskID, Epoch: v.OriginalEpoch, ID: p.ID, Generation: p.Generation, Ordinal: p.Ordinal, IssuedAt: checkpointStampTime(p.IssuedAt), ResponseDeadline: checkpointStampTime(p.ResponseDeadline), Physical: p.Physical, State: "unresolved"}
			if n := native[p.NativeIntentID]; n != nil {
				ping.TaskID, ping.Accepted = n.Physical.TaskID, n.Physical.Accepted
				ping.Err = checkpointRecoveryError(n.Physical.Error)
				if p.Physical {
					ping.State = "reserved"
					if ping.Accepted {
						ping.State = "accepted"
					}
					if timeout[p.ID] {
						ping.State = "timeout"
					}
				} else if n.Outcome != nil {
					ping.Err = checkpointRecoveryError(n.Outcome.Error)
					ping.State = "settled"
					if ping.Err != nil {
						ping.State = "failed"
					}
				}
			}
			r.row.Pings = append(r.row.Pings, ping)
		}
		copy.rows = append(copy.rows, r)
		copy.byKey[key] = r
	}
	if len(copy.rows) > copy.options.MaxRecords {
		return ErrWorkLimit
	}
	return nil
}

// A partial source owner retains its omission even when no selected field was
// recorded. Only its exact original row and exact known values qualify; fresh
// metadata writes use the ordinary projection and new row version.
func (h *Collaboration) checkpointRecoveryMetadataLocked(row checkpointStateRecord, values map[string]string) (checkpointContentValue, bool) {
	owner := h.checkpointOwners.capabilities["metadata:"+row.ID].row
	if h.recovery == nil || row.Metadata == nil || owner.Metadata == nil || owner.Version != row.Version || !reflect.DeepEqual(owner.Metadata, row.Metadata) || !row.Metadata.Values.FieldsOmitted || len(values) != len(row.Metadata.Values.Metadata) {
		return checkpointContentValue{}, false
	}
	for _, field := range row.Metadata.Values.Metadata {
		if value, ok := values[field.Key]; !ok || value != field.Value {
			return checkpointContentValue{}, false
		}
	}
	return row.Metadata.Values, true
}
