# Development and verification

Run the [fast, stress and full checks](../README.md#verification) from the repository root.

Top-level tests run in parallel, with Go's default limits for concurrent tests and packages. Tests that measure
process-wide allocation or goroutine counts run in isolated subprocesses. Subtests that share a fixture retain their
ordering. `go test -run '^TestTopLevelTestsUseParallel$' .` checks all repository test files, including tests behind
platform build tags. Add `t.Parallel()` near the start of each top-level test. If a test changes process-wide state or
measures process-wide resources, isolate those assertions in a subprocess and keep its parent parallel;
`isolatedTestProcess(t)` in `parallel_process_test.go` provides this pattern. CI runs this check before the full suite
and reports the offending file and test with instructions to fix it. CI runs the root package, supporting packages and
the 500-work checkpoint capacity test on separate runners, using the latest stable Go release.

The former public session/resume types, session accessors, native protocol clients, and Node/Python runtime fields have
been removed. Keep an owned agent object for follow-ups and use `Request.AgentID` in custom backends. Optional
`BackendStarter` initializes resources; `BackendCloser.CloseAgent` releases resources by logical ID. `Backend.Run`
retains its signature.

`BackendConfigurator` optionally supplies `DefaultBilling(provider)` and `ValidateAgentConfig(config)` during `New` .
`SDKRuntime` implements it. A runtime decorator can forward both methods to preserve native billing defaults and early
provider rejection. Explicit billing choices are preserved; backends without this interface keep unknown default billing
and common validation. Configuration validation receives a copy, and its mutations are discarded. These methods must
perform local checks only. Forward lifecycle methods (`BackendStarter`, `BackendCloser` ), capabilities and content
validation separately when the decorator supports them; configuration forwarding grants no native error-producer trust
and does not unwrap the backend.

## CI and releases

GitHub Actions runs formatting, unit/subprocess/race tests, vet, dependency checks and downstream compilation on pushes
and pull requests. All workflows use only the latest stable Go release, including scheduled binding checks and releases.
Keep this single-version policy for future workflow changes. The release workflow runs the authenticated Antigravity
integration test after verification and before publication, using the encrypted `ANTIGRAVITY_KEYRING_B64` Actions
secret. Missing credentials, expired authentication, and skipped live tests block publication. Ordinary push,
pull-request, and manual CI runs require no provider credentials. See
[Antigravity live CI setup](../sdks/antigravity.md#live-ci) .

Pushing a version tag such as `v0.1.0` runs the same checks before creating a GitHub release with Linux amd64/arm64
workflow examples and SHA-256 checksums. These packages do not include provider binaries or credentials; use the setup
example to install the pinned runtimes. Go consumers import the library at the version tag. No release is created merely
by pushing to `main` .
