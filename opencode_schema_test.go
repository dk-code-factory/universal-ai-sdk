package agents

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type noSchemaNetwork struct{}

func (noSchemaNetwork) Load(string) (any, error) {
	return nil, errors.New("tool schemas must use local references")
}

func TestOpenCodePinnedNativeSchemas(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("contracts/opencode/2.5.1/native-api.openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	resource, err := jsonschema.UnmarshalJSON(strings.NewReader(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(noSchemaNetwork{})
	if err = compiler.AddResource("urn:opencode", resource); err != nil {
		t.Fatal(err)
	}
	schema, err := compiler.Compile("urn:opencode#/paths/~1api~1session~1{sessionID}~1prompt/post/requestBody/content/application~1json/schema")
	if err != nil {
		t.Fatal(err)
	}
	prompt := openCodePrompt([]map[string]any{{"type": "text", "text": "Review"}, {"type": "image", "mimeType": "image/png", "data": "cG5n"}})
	encoded, _ := json.Marshal(prompt)
	var wire any
	if json.Unmarshal(encoded, &wire) != nil {
		t.Fatal("cannot encode native prompt")
	}
	if err = schema.Validate(wire); err != nil {
		t.Fatal("native prompt violates pinned schema", err)
	}
	prompt["outputSchema"] = map[string]any{"type": "object"}
	encoded, _ = json.Marshal(prompt)
	_ = json.Unmarshal(encoded, &wire)
	if schema.Validate(wire) == nil {
		t.Fatal("schema evidence accepted unsupported prompt constraints")
	}
	data, err = os.ReadFile("contracts/opencode/2.5.1/native-events.json")
	if err != nil {
		t.Fatal(err)
	}
	var events []map[string]any
	if json.Unmarshal(data, &events) != nil {
		t.Fatal("invalid event fixtures")
	}
	for _, event := range events {
		schema, err = compiler.Compile("urn:opencode#/components/schemas/" + event["type"].(string))
		if err != nil {
			t.Fatal(err)
		}
		if err = schema.Validate(event); err != nil {
			t.Fatal("fixture contradicts pinned native event schema", event["type"], err)
		}
	}
	// Validate the actual generic-failure fixture's consumed error projection,
	// rather than relying only on a separate canonical authentication example.
	f := newOpenCodeFixture("private")
	stream := make(chan map[string]any, 32)
	f.streams[1] = stream
	session := &openCodeFixtureSession{id: "ses_schema", done: make(chan struct{})}
	f.run(context.Background(), session, "fail-after-usage", "msg_prompt", 1)
	schema, err = compiler.Compile("urn:opencode#/components/schemas/Session.StructuredError")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for len(stream) > 0 {
		event := <-stream
		if event["type"] == "session.execution.failed" {
			encoded, _ := json.Marshal(event)
			var wire map[string]any
			_ = json.Unmarshal(encoded, &wire)
			if err = schema.Validate(wire["data"].(map[string]any)["error"]); err != nil {
				t.Fatal("generic native failure fixture violates pinned schema", err)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("generic failure fixture emitted no failure")
	}
}

func TestOpenCodeNativeEventFraming(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"valid", "malformed", "oversize"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			c := newConnection(false, 4096, nil)
			h := &openCodeHTTP{conn: c}
			ready := make(chan error, 1)
			source := "data: {\"type\":\"server.connected\",\"data\":{}}\n\n: heartbeat\n\n"
			if mode == "malformed" {
				source += "data: not-json\n\n"
			} else if mode == "oversize" {
				source += "data: " + strings.Repeat("x", 5000) + "\n\n"
			} else {
				source += "data: {\"type\":\"session.text.delta\",\n" + "data: \"data\":{\"sessionID\":\"ses_main\",\"assistantMessageID\":\"msg_answer\",\"ordinal\":0,\"delta\":\"main\"}}\n\n"
			}
			go h.readEvents(io.NopCloser(bufio.NewReader(strings.NewReader(source))), ready)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			select {
			case err := <-ready:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("SSE readiness unbounded")
			}
			select {
			case <-c.done:
			case <-ctx.Done():
				t.Fatal("SSE reader failed to settle")
			}
			if mode == "valid" {
				frame, ok := <-c.events
				if !ok || frame.Method != "session.text.delta" || !strings.Contains(string(frame.Params), "main") {
					t.Fatal("SSE framing lost event", frame)
				}
			}
			if c.ctx.Err() == nil {
				t.Fatal("EOF/malformed/oversized stream did not fail connection")
			}
			c.close()
		})
	}
}
