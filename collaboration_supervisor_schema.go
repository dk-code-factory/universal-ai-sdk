package agents

import (
	"encoding/json"
	"reflect"
	"strings"
	"time"
)

// SupervisorMembership names a prepared host candidate. Candidate is an opaque
// key in SupervisorOptions.Candidates, never a native Agent capability.
type SupervisorMembership struct {
	Participant string `json:"participant"`
	Detach      bool   `json:"detach"`
	Candidate   string `json:"candidate"`
}

// SupervisorEffects is the pure-data counterpart of CoordinatorEffects.
type SupervisorEffects struct {
	Metadata    []CoordinatorMetadata     `json:"metadata"`
	Groups      []CoordinatorGroup        `json:"groups"`
	Grants      []CoordinatorGrant        `json:"grants"`
	Membership  []SupervisorMembership    `json:"membership"`
	Patches     []ParticipantPatch        `json:"patches"`
	Access      []HostAccessRequest       `json:"access"`
	SelfUpdates []SelfUpdateAuthorization `json:"selfUpdates"`
}

// SupervisorDecision has exactly the C3 decision variants and no status setter.
type SupervisorDecision struct {
	RepairTarget *ReviewRepairTarget `json:"repairTarget,omitempty"`

	ID         string            `json:"id"`
	Kind       string            `json:"kind"`
	Recipients []string          `json:"recipients"`
	Content    string            `json:"content"`
	Reason     string            `json:"reason"`
	Guidance   string            `json:"guidance"`
	Effects    SupervisorEffects `json:"effects"`
}

// SupervisorStatusSuggestion is submitted independently to the W1 host policy.
// Its revision is the status revision supplied in the original SupervisorRequest.
type SupervisorStatusSuggestion struct {
	Key      string `json:"key"`
	Kind     string `json:"kind"`
	Content  string `json:"content"`
	Revision uint64 `json:"revision"`
}

// SupervisorResponse must echo the immutable request envelope exactly. Structured
// output is validated by the existing Agent OutputSchema path before decoding.
type SupervisorResponse struct {
	Version      int                         `json:"version"`
	RequestID    string                      `json:"requestId"`
	RootID       string                      `json:"rootId"`
	ParentID     string                      `json:"parentId"`
	ProposalID   string                      `json:"proposalId"`
	WorkID       string                      `json:"workId"`
	Attempt      int                         `json:"attempt"`
	Deadline     time.Time                   `json:"deadline"`
	RootDeadline time.Time                   `json:"rootDeadline"`
	Revision     CoordinatorRevision         `json:"revision"`
	Decision     SupervisorDecision          `json:"decision"`
	Status       *SupervisorStatusSuggestion `json:"status"`
}

// CoordinatorOutputSchema returns an independent, stable schema to configure on
// the supervisor before Start. Attachment never installs or changes a schema.
// C3 and W1 still validate current authority and action semantics after decoding.
func CoordinatorOutputSchema() map[string]any {
	s := supervisorSchemaType(reflect.TypeOf(SupervisorResponse{}))
	p := s["properties"].(map[string]any)
	p["version"] = map[string]any{"type": "integer", "const": 1}
	d := p["decision"].(map[string]any)["properties"].(map[string]any)
	d["kind"] = map[string]any{"type": "string", "enum": []string{"accept", "reject", "redirect", "revise", "update", "stop", "request_repair"}}
	return s
}

// This constructs a schema document only. Validation is exclusively output.go's
// canonical validator; there is no second JSON/schema interpretation here.
func supervisorSchemaType(t reflect.Type) map[string]any {
	if t == reflect.TypeOf(time.Time{}) {
		return map[string]any{"type": "string", "format": "date-time", "maxLength": 64}
	}
	switch t.Kind() {
	case reflect.Pointer:
		return map[string]any{"anyOf": []any{supervisorSchemaType(t.Elem()), map[string]any{"type": "null"}}}
	case reflect.Struct:
		props := map[string]any{}
		required := []string{}
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			name := strings.Split(f.Tag.Get("json"), ",")[0]
			if name == "-" {
				continue
			}
			if name == "" {
				name = f.Name
			}
			props[name] = supervisorSchemaType(f.Type)
			if !strings.Contains(f.Tag.Get("json"), "omitempty") {
				required = append(required, name)
			}
		}
		return map[string]any{"type": "object", "properties": props, "required": required, "additionalProperties": false}
	case reflect.Slice:
		// Empty optional effect arrays can be represented as null by normal Go
		// JSON encoding; both forms have identical C3 semantics.
		return map[string]any{"anyOf": []any{map[string]any{"type": "array", "items": supervisorSchemaType(t.Elem()), "maxItems": 64}, map[string]any{"type": "null"}}}
	case reflect.Map:
		return map[string]any{"type": "object", "additionalProperties": supervisorSchemaType(t.Elem()), "maxProperties": 128}
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int64, reflect.Uint64:
		return map[string]any{"type": "integer", "minimum": 0}
	default:
		return map[string]any{"type": "string", "maxLength": 16384}
	}
}

func supervisorResponseDecision(r SupervisorResponse, req CoordinatorRequest, candidates map[string]*Agent) (CoordinatorDecision, error) {
	if r.Version != 1 || r.RequestID != req.ID || r.RootID != req.RootID || r.ParentID != req.ParentID || r.ProposalID != req.Proposal.ProposalID || r.WorkID != req.Proposal.WorkID || r.Attempt != req.Attempt || !r.Deadline.Equal(req.Deadline) || !r.RootDeadline.Equal(req.RootDeadline) || r.Revision != req.Revision {
		return CoordinatorDecision{}, ErrCoordinatorDecision
	}
	e := r.Decision.Effects
	effects := CoordinatorEffects{Metadata: e.Metadata, Groups: e.Groups, Grants: e.Grants, Patches: e.Patches, Access: e.Access, SelfUpdates: e.SelfUpdates}
	for _, m := range e.Membership {
		var a *Agent
		if m.Detach {
			if m.Candidate != "" {
				return CoordinatorDecision{}, ErrCoordinatorDecision
			}
		} else {
			a = candidates[m.Candidate]
			if a == nil || m.Candidate == "" {
				return CoordinatorDecision{}, ErrCoordinatorDecision
			}
		}
		effects.Membership = append(effects.Membership, CoordinatorMembership{Participant: m.Participant, Detach: m.Detach, Agent: a})
	}
	d := r.Decision
	return copyCoordinatorDecision(CoordinatorDecision{RepairTarget: d.RepairTarget, ID: d.ID, RequestID: req.ID, ProposalID: req.Proposal.ProposalID, WorkID: req.Proposal.WorkID, Kind: d.Kind, Revision: r.Revision, Recipients: append([]string(nil), d.Recipients...), Content: d.Content, Reason: d.Reason, Guidance: d.Guidance, Effects: copyCoordinatorEffects(effects)}), nil
}

func copySupervisorResponse(r *SupervisorResponse) *SupervisorResponse {
	if r == nil {
		return nil
	}
	data, _ := json.Marshal(r)
	var out SupervisorResponse
	_ = json.Unmarshal(data, &out)
	return &out
}
