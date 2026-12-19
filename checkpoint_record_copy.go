package agents

import (
	"reflect"
	"strings"
)

func checkpointRecordKind(kind string) bool {
	return checkpointOneOf(kind, "participant", "work", "assignment", "proposal", "decision", "delivery", "metadata", "group", "grant", "report", "status", "physical", "fence", "effect", "dependency", "timer", "limit", "money", "policy", "profile", "lifecycle", "genesis", "allowance", "replacement")
}
func checkpointReferenceValid(r checkpointReference) bool {
	return checkpointRecordKind(r.Kind) && checkpointLabel(r.ID) && r.Version > 0
}

// This checks only the closed union shape, not owner semantics or causal history.
func checkpointRecordVariantValid(r checkpointStateRecord) bool {
	present := []bool{r.Participant != nil, r.Work != nil, r.Assignment != nil, r.Proposal != nil, r.Decision != nil, r.Delivery != nil, r.Metadata != nil, r.Group != nil, r.Grant != nil, r.Report != nil, r.Status != nil, r.Physical != nil, r.Fence != nil, r.Effect != nil, r.Dependency != nil, r.Timer != nil, r.Limit != nil, r.Money != nil, r.Policy != nil, r.Profile != nil, r.Lifecycle != nil, r.Genesis != nil, r.Allowance != nil, r.Replacement != nil}
	kinds := []string{"participant", "work", "assignment", "proposal", "decision", "delivery", "metadata", "group", "grant", "report", "status", "physical", "fence", "effect", "dependency", "timer", "limit", "money", "policy", "profile", "lifecycle", "genesis", "allowance", "replacement"}
	count := 0
	for i, p := range present {
		if p {
			count++
			if kinds[i] != r.Kind {
				return false
			}
		}
	}
	return count == 1
}

// Only concrete inert roots are accepted. The budget counts copied storage
// (including string bytes), before allocation; it is not a JSON byte estimate.
// Copies preserve nil versus empty slices. No artifact or native owner is read.
func checkpointCopyData[T checkpointStateRecord | checkpointJournalRecord | checkpointJournalSnapshot | checkpointStateDocument | checkpointAuthorityEvidence](in T, maxBytes uint64) (T, error) {
	var out, zero T
	v := reflect.ValueOf(in)
	if maxBytes == 0 || maxBytes > 1<<30 || uint64(v.Type().Size()) > maxBytes {
		return zero, checkpointFailure(errCheckpointLimit, "record_copy_bytes", nil)
	}
	remaining := maxBytes - uint64(v.Type().Size())
	if !checkpointCopyValue(reflect.ValueOf(&out).Elem(), v, &remaining, 0) {
		return zero, checkpointFailure(errCheckpointLimit, "record_copy_bounds", nil)
	}
	return out, nil
}
func checkpointCopyValue(out, v reflect.Value, remaining *uint64, depth int) bool {
	if depth > 64 {
		return false
	}
	charge := func(n uint64) bool {
		if n > *remaining {
			return false
		}
		*remaining -= n
		return true
	}
	switch v.Kind() {
	case reflect.Bool, reflect.Int64, reflect.Uint8, reflect.Uint32, reflect.Uint64, reflect.Float64:
		out.Set(v)
	case reflect.String:
		if !charge(uint64(v.Len())) {
			return false
		}
		out.SetString(strings.Clone(v.String()))
	case reflect.Pointer:
		if !v.IsNil() {
			if !charge(uint64(v.Type().Elem().Size())) {
				return false
			}
			out.Set(reflect.New(v.Type().Elem()))
			return checkpointCopyValue(out.Elem(), v.Elem(), remaining, depth+1)
		}
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := out.Field(i)
			if !field.CanSet() || !checkpointCopyValue(field, v.Field(i), remaining, depth+1) {
				return false
			}
		}
	case reflect.Slice:
		if !v.IsNil() {
			size := uint64(v.Type().Elem().Size())
			if size == 0 || uint64(v.Len()) > *remaining/size || !charge(uint64(v.Len())*size) {
				return false
			}
			out.Set(reflect.MakeSlice(v.Type(), v.Len(), v.Len()))
			for i := 0; i < v.Len(); i++ {
				if !checkpointCopyValue(out.Index(i), v.Index(i), remaining, depth+1) {
					return false
				}
			}
		}
	default:
		return false
	}
	return true
}
