package data

import "encoding/json"

// Source claims are record content. They must not accidentally become an
// independent owner of a record when the input that submitted them disappears.
type contribution struct {
	Sources   []SourceRef
	Revisions []SourceRevisionID
	Host      bool
}
type contributions map[string]map[string]contribution

func recordContributions(st *storeState, snapshot *storedSnapshot) contributions {
	out := copyJSON(snapshot.Contributions)
	if out == nil {
		out = contributions{}
	}
	for key, record := range snapshot.Records {
		if len(out[key]) == 0 {
			out[key] = map[string]contribution{"host": hostContribution(st, record.Sources)}
		}
	}
	return out
}
func hostContribution(st *storeState, refs []SourceRef) contribution {
	support := contribution{Sources: copyJSON(refs), Host: true}
	for id, source := range st.Sources {
		for _, ref := range refs {
			if matchesRevision(ref, id, source) {
				support.Revisions = append(support.Revisions, id)
				break
			}
		}
	}
	return support
}
func matchesRevision(ref SourceRef, id SourceRevisionID, source SourceRevision) bool {
	return ref.Revision == string(id) || ref.URI == source.URI && (ref.Revision == source.Digest || source.Origin["git_commit"] != "" && ref.Revision == source.Origin["git_commit"])
}
func contributionSources(supports map[string]contribution) []SourceRef {
	// Contributor names are sorted so canonical records and build provenance do
	// not depend on Go's map iteration order.
	keys := sortedKeys(supports)
	refs := []SourceRef{}
	for _, key := range keys {
		refs = mergeRefs(refs, supports[key].Sources)
	}
	return refs
}
func contributionSupports(supports map[string]contribution, id SourceRevisionID) bool {
	for _, support := range supports {
		for _, revision := range support.Revisions {
			if revision == id {
				return true
			}
		}
	}
	return false
}
func applyChanges(st *storeState, base *storedSnapshot, proposal Proposal[json.RawMessage], stored *storedProposal) (map[string]Record[json.RawMessage], contributions, error) {
	records := copyJSON(base.Records)
	supports := recordContributions(st, base)
	for _, change := range proposal.Changes {
		if err := applyChange(st, records, supports, change, stored); err != nil {
			return nil, nil, err
		}
	}
	return records, supports, nil
}

func applyChange(st *storeState, records map[string]Record[json.RawMessage], supports contributions, change Change[json.RawMessage], stored *storedProposal) error {
	switch change.Kind {
	case Put:
		record := copyJSON(*change.Record)
		old, exists := records[change.Key]
		owners := supports[change.Key]
		if owners == nil {
			owners = map[string]contribution{}
		}
		if exists {
			record.ID = old.ID
			record.Revision = old.Revision + 1
		} else {
			record.ID = RecordID(newID())
			record.Revision = 1
		}
		if replacement, ok := stored.Contributions[record.Key]; ok {
			owners = copyJSON(replacement)
		} else if stored.Manifest != nil {
			input := stored.Origin.InputID
			if input == "" {
				input = "resolver"
			}
			support := contribution{Sources: copyJSON(record.Sources)}
			for _, binding := range stored.Manifest.Bindings {
				if binding.InputID == input {
					support.Revisions = append(support.Revisions, binding.Revision)
				}
			}
			owners["input:"+input] = support
		} else {
			owners["host"] = hostContribution(st, record.Sources)
		}
		record.Sources = contributionSources(owners)
		delete(records, change.Key)
		delete(supports, change.Key)
		records[record.Key] = record
		supports[record.Key] = owners
	case Delete:
		delete(records, change.Key)
		delete(supports, change.Key)
	case RetractSource:
		source := st.Sources[change.SourceRevision]
		for key, owners := range supports {
			changed := false
			for name, support := range owners {
				if !contributionSupports(map[string]contribution{name: support}, change.SourceRevision) {
					continue
				}
				changed = true
				revisions := []SourceRevisionID{}
				for _, revision := range support.Revisions {
					if revision != change.SourceRevision {
						revisions = append(revisions, revision)
					}
				}
				refs := []SourceRef{}
				for _, ref := range support.Sources {
					if !matchesRevision(ref, change.SourceRevision, source) {
						refs = append(refs, ref)
					}
				}
				if !support.Host && len(revisions) == 0 || support.Host && len(refs) == 0 {
					delete(owners, name)
				} else {
					support.Revisions = revisions
					support.Sources = refs
					owners[name] = support
				}
			}
			if !changed {
				continue
			}
			if len(owners) == 0 {
				delete(records, key)
				delete(supports, key)
			} else {
				record := records[key]
				record.Sources = contributionSources(owners)
				record.Revision++
				records[key] = record
			}
		}
	default:
		return ErrInvalidRecord
	}
	return nil
}

// Replacement claims belong to the same inputs as the reviewed contribution.
// Captured revisions and contributions from other writers remain host-owned.
func replacementContributions(st *storeState, current *storedSnapshot, p storedProposal) contributions {
	if p.Manifest == nil {
		return p.Contributions
	}
	out := copyJSON(p.Contributions)
	if out == nil {
		out = contributions{}
	}
	selected := map[string]bool{}
	if run := st.Runs[p.Origin.RunID]; run != nil {
		for _, input := range run.Inputs {
			selected["input:"+input] = true
		}
	}
	if p.Origin.InputID != "" {
		selected["input:"+p.Origin.InputID] = true
	}
	baseline := recordContributions(st, current)
	for _, change := range p.State.Proposal.Changes {
		if change.Kind != Put || change.Record == nil {
			continue
		}
		record := change.Record
		owners := out[record.Key]
		if owners == nil {
			owners = out[change.Key]
		}
		if owners == nil {
			owners = baseline[change.Key]
		}
		owners = copyJSON(owners)
		if owners == nil {
			owners = map[string]contribution{}
		}
		// Keep unrelated claims with their existing owner instead of assigning them
		// to the input whose corrected replacement happens to include them.
		otherRefs := map[string]bool{}
		for name, support := range owners {
			if !selected[name] {
				for _, ref := range support.Sources {
					otherRefs[digest(ref)] = true
				}
			}
		}
		claims := []SourceRef{}
		for _, ref := range record.Sources {
			if !otherRefs[digest(ref)] {
				claims = append(claims, ref)
			}
		}
		names := []string{}
		for _, name := range sortedKeys(selected) {
			if _, exists := owners[name]; exists {
				names = append(names, name)
			}
		}
		if len(names) == 0 {
			candidates := sortedKeys(selected)
			if len(candidates) != 0 {
				names = candidates[:1]
			}
		}
		first := true
		for _, name := range names {
			support, exists := owners[name]
			if !exists {
				support = contribution{}
				for _, binding := range p.Manifest.Bindings {
					if name == "input:"+binding.InputID {
						support.Revisions = append(support.Revisions, binding.Revision)
					}
				}
			}
			support.Sources = nil
			for _, revision := range support.Revisions {
				if source, ok := st.Sources[revision]; ok && !source.Absent {
					support.Sources = mergeRefs(support.Sources, []SourceRef{{URI: source.URI, Revision: string(revision)}})
				}
			}
			if first {
				support.Sources = mergeRefs(support.Sources, claims)
				first = false
			}
			owners[name] = support
		}
		out[record.Key] = owners
	}
	return out
}
