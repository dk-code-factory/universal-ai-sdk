package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

type bindingRoundTrip func(*http.Request) (*http.Response, error)

func (f bindingRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBindingReportsVerifyARM64AndPreserveKnownMismatches(t *testing.T) {
	t.Parallel()
	for _, arm := range []string{"valid", "mismatch", "unavailable"} {
		t.Run(arm, func(t *testing.T) {
			t.Parallel()

			var m manifest
			if err := json.Unmarshal([]byte(`{"bindings":{
				"codex":{"version":"1","releaseMetadata":"https://fixture/codex","artifacts":{"linux/amd64":{"url":"codex","digest":"sha256:expected"}}},
				"claude":{"version":"1","releaseMetadata":"https://fixture/claude/1/manifest.json","artifacts":{"linux/amd64":{"digest":"sha256:expected"}}},
				"antigravity":{"version":"1","releaseMetadata":"https://fixture/linux_amd64.json","artifacts":{"linux/amd64":{"url":"amd64","digest":"sha512:expected"},"linux/arm64":{"url":"arm64","digest":"sha512:expected"}}}
			}}`), &m); err != nil {
				t.Fatal(err)
			}
			armChecked := false
			client := &http.Client{Transport: bindingRoundTrip(func(r *http.Request) (*http.Response, error) {
				status, body := http.StatusOK, ""
				switch r.URL.Path {
				case "/codex":
					body = `{"assets":[]}`
				case "/claude/1/manifest.json":
					body = `{"version":"1","platforms":{"linux-x64":{"checksum":"different"}}}`
				case "/linux_amd64.json":
					body = `{"version":"1","url":"amd64","sha512":"expected"}`
				case "/linux_arm64.json":
					armChecked = true
					body = `{"version":"1","url":"arm64","sha512":"expected"}`
					if arm == "mismatch" {
						body = `{"version":"1","url":"arm64","sha512":"different"}`
					} else if arm == "unavailable" {
						status = http.StatusServiceUnavailable
					}
				default:
					status = http.StatusServiceUnavailable // Separate latest-release lookups fail.
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
			})}
			reports, err := checkBindings(context.Background(), client, m)
			if err != nil || len(reports) != 3 || !armChecked {
				t.Fatal("missing architecture verification", reports, err)
			}
			if reports[0].Status != "binding_metadata_changed" || reports[1].Status != "binding_metadata_changed" {
				t.Fatal("latest-release failure erased a confirmed mismatch", reports)
			}
			want := map[string]string{"valid": "binding_metadata_verified", "mismatch": "binding_metadata_changed", "unavailable": "upstream_check_incomplete"}[arm]
			if reports[2].Status != want {
				t.Fatal("incorrect ARM64 verification", reports[2])
			}
		})
	}
}

func TestContractCaptureRequiresMatchingSuccessfulInitialization(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, provider, frame string
		success               bool
	}{
		{"rpc-error", "antigravity", `{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"failed"}}`, false},
		{"rpc-other-id", "antigravity", `{"jsonrpc":"2.0","id":2,"result":{"protocolVersion":1}}`, false},
		{"rpc-success", "antigravity", `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}`, true},
		{"opencode-rpc-success", "opencode", `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}`, true},
		{"opencode-rpc-error", "opencode", `{"jsonrpc":"2.0","id":1,"error":{"code":-1,"message":"failed"}}`, false},
		{"control-error", "claude", `{"type":"control_response","response":{"subtype":"error","request_id":"1","error":"failed"}}`, false},
		{"control-other-id", "claude", `{"type":"control_response","response":{"subtype":"success","request_id":"2","response":{}}}`, false},
		{"control-success", "claude", `{"type":"control_response","response":{"subtype":"success","request_id":"1","response":{"commands":[]}}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			script := filepath.Join(t.TempDir(), "candidate.sh")
			body := "#!/bin/sh\ncase \"$1\" in\n--version|--help) printf 'fixture\\n';;\n*) printf '%s\\n' '" + tc.frame + "';;\nesac\n"
			// Keep concurrent forks out of the writable-executable interval.
			syscall.ForkLock.RLock()
			err := os.WriteFile(script, []byte(body), 0700)
			syscall.ForkLock.RUnlock()
			if err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(t.TempDir(), "capture")
			err = captureContract(tc.provider, script, dir)
			if (err == nil) != tc.success {
				t.Fatal("incorrect initialization disposition", err)
			}
			_, statErr := os.Stat(filepath.Join(dir, "initialize-contract.json"))
			if (statErr == nil) != tc.success {
				t.Fatal("failed initialization produced a contract", statErr)
			}
		})
	}
}
