package schema

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestCompileLocalReferencesAndPrecision(t *testing.T) {
	t.Parallel()
	data := []byte(`{"$defs":{"count":{"type":"integer","minimum":9007199254740993}},"$ref":"#/$defs/count"}`)
	compiled, document, err := Compile(data, "urn:test", errors.New("external reference"))
	if err != nil {
		t.Fatal(err)
	}
	bound := document.(map[string]any)["$defs"].(map[string]any)["count"].(map[string]any)["minimum"]
	if bound != json.Number("9007199254740993") {
		t.Fatal("normalized schema lost precision", bound)
	}
	if err := compiled.Validate(json.Number("9007199254740993")); err != nil {
		t.Fatal(err)
	}
	if err := compiled.Validate(json.Number("9007199254740992")); err == nil {
		t.Fatal("rounded bound accepted an invalid value")
	}
	// The normalized document must not alias the input buffer.
	for i := range data {
		data[i] = ' '
	}
	bound = document.(map[string]any)["$defs"].(map[string]any)["count"].(map[string]any)["minimum"]
	if bound != json.Number("9007199254740993") {
		t.Fatal("normalized schema aliases input")
	}
}

func TestCompileBundledResourcesAndNoRetrieval(t *testing.T) {
	t.Parallel()
	denied := errors.New("caller resource policy")
	compiled, _, err := Compile([]byte(`{"$ref":"http://json-schema.org/draft-07/schema#/definitions/nonNegativeInteger"}`), "urn:test", denied)
	if err != nil || compiled.Validate(json.Number("0")) != nil || compiled.Validate(json.Number("-1")) == nil {
		t.Fatal("bundled meta-schema reference failed", err)
	}
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"type":"integer"}`))
	}))
	defer server.Close()
	file := filepath.Join(t.TempDir(), "schema.json")
	if err := os.WriteFile(file, []byte(`{"type":"integer"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{server.URL, (&url.URL{Scheme: "file", Path: file}).String()} {
		data, _ := json.Marshal(map[string]any{"$ref": ref})
		compiled, document, err := Compile(data, "urn:test", denied)
		if compiled != nil || document != nil || err == nil || !strings.Contains(err.Error(), denied.Error()) {
			t.Fatal("external load did not preserve caller policy", ref, err)
		}
	}
	if requests.Load() != 0 {
		t.Fatal("compiler retrieved a remote resource")
	}
}

func TestCompileRejectsInvalidDocuments(t *testing.T) {
	t.Parallel()
	for _, data := range []string{`{} {}`, `{"type":`, `{"type":"unknown"}`, `{"$ref":"#/$defs/missing"}`} {
		compiled, document, err := Compile([]byte(data), "urn:test", errors.New("external reference"))
		if err == nil || compiled != nil || document != nil {
			t.Fatalf("invalid schema accepted: %s", data)
		}
	}
}
