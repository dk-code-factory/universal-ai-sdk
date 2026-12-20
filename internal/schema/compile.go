// Package schema provides local-only JSON Schema compilation mechanics.
// Callers own schema serialization, error policy, and panic recovery.
package schema

import (
	"bytes"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Compile decodes a schema without losing numeric precision and compiles it at
// resource. The returned document is newly owned by the caller. References may
// resolve within the document or to the library's bundled standard meta-schemas;
// all other resource loads fail with externalReferenceError.
//
// Compile does not recover panics or cache documents or validators. Each caller
// retains its own error, recovery, and lifetime boundaries.
func Compile(data []byte, resource string, externalReferenceError error) (*jsonschema.Schema, any, error) {
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		return nil, nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(localOnly{externalReferenceError})
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, nil, err
	}
	compiled, err := compiler.Compile(resource)
	if err != nil {
		return nil, nil, err
	}
	return compiled, document, nil
}

type localOnly struct{ err error }

func (l localOnly) Load(string) (any, error) { return nil, l.err }
