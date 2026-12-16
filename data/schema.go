package data

func obj(properties map[string]any, required ...string) map[string]any {
	if required == nil {
		required = []string{}
	}
	return map[string]any{"type": "object", "properties": properties, "required": required, "additionalProperties": false}
}
func str() map[string]any            { return map[string]any{"type": "string"} }
func nonempty() map[string]any       { return map[string]any{"type": "string", "minLength": 1} }
func integer() map[string]any        { return map[string]any{"type": "integer", "minimum": 0} }
func array(items any) map[string]any { return map[string]any{"type": "array", "items": items} }
func scopeSchema() map[string]any {
	return obj(map[string]any{"labels": map[string]any{"type": "object", "additionalProperties": str()}, "paths": array(nonempty())})
}
func sourceRefSchema() map[string]any {
	return obj(map[string]any{"uri": nonempty(), "revision": str(), "location": str(), "quote": str()}, "uri")
}
func recordSchema(value map[string]any) map[string]any {
	value = copyJSON(value)
	if _, ok := value["$id"]; !ok {
		value["$id"] = "urn:data:contract:" + digest(value)
	}

	return obj(map[string]any{"id": str(), "revision": integer(), "key": nonempty(), "title": nonempty(), "context": str(), "value": value, "scope": scopeSchema(), "sources": array(sourceRefSchema())}, "key", "title", "context", "value")
}
func changeSchema(value map[string]any) map[string]any {
	return map[string]any{"oneOf": []any{
		obj(map[string]any{"kind": map[string]any{"const": "put"}, "key": nonempty(), "expected_revision": integer(), "record": recordSchema(value)}, "kind", "record"),
		obj(map[string]any{"kind": map[string]any{"const": "delete"}, "key": nonempty(), "expected_revision": integer()}, "kind", "key", "expected_revision"),
		obj(map[string]any{"kind": map[string]any{"const": "retract_source"}, "source_revision": nonempty()}, "kind", "source_revision"),
	}}
}
func proposalSchema(value map[string]any, base bool) map[string]any {
	properties := map[string]any{"request_key": nonempty(), "changes": map[string]any{"type": "array", "minItems": 1, "items": changeSchema(value)}}
	if base {
		delete(properties["changes"].(map[string]any), "minItems")
		properties["base"] = str()
	}
	return obj(properties, "request_key", "changes")
}
func conflictRecordSchema() map[string]any {
	return obj(map[string]any{"id": nonempty(), "revision": integer()}, "id", "revision")
}
func reviewSchema() map[string]any {
	return obj(map[string]any{
		"kind": map[string]any{"enum": []string{"accept", "reject", "request_changes", "report_conflict"}}, "reason": str(),
		"repairs":   array(obj(map[string]any{"change_index": integer(), "correction": nonempty()}, "change_index", "correction")),
		"conflicts": array(obj(map[string]any{"id": nonempty(), "reason": str(), "change_index": integer(), "records": array(conflictRecordSchema())}, "id", "change_index", "reason")),
	}, "kind")
}
func toolSchema(op Operation, value map[string]any, maxPage int) map[string]any {
	switch op {
	case OpGet:
		return obj(map[string]any{"key": nonempty()}, "key")
	case OpList, OpSearch:
		return obj(map[string]any{"scope": scopeSchema(), "search": str(), "limit": map[string]any{"type": "integer", "minimum": 1, "maximum": maxPage}, "cursor": str()})
	case OpExport:
		return obj(map[string]any{"scope": scopeSchema(), "search": str()})
	case OpPropose:
		return proposalSchema(value, false)
	case OpProposalStatus:
		return obj(map[string]any{"proposal_id": nonempty()}, "proposal_id")
	case OpReviseProposal:
		properties := proposalSchema(value, false)["properties"].(map[string]any)
		properties["proposal_id"] = nonempty()
		properties["expected_revision"] = integer()
		return obj(properties, "proposal_id", "expected_revision", "request_key", "changes")
	default:
		return nil
	}
}
