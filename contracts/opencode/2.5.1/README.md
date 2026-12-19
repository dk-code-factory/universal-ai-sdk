# Pinned OpenCode evidence

`binding-contract.json` records official v2.5.1 source revision and operation-level
contracts. `native-api.openapi.json` contains selected verbatim route definitions,
consumed event schemas and their transitive schema references from
`packages/protocol/openapi.json` at that revision. The upstream OpenAPI file's
SHA-256 and extraction scope are recorded in the binding contract. Its schema
metadata version is upstream API metadata, not the CLI runtime version; startup
checks `GET /api/info.version == 2.5.1` separately.

The selected upstream schema is MIT licensed; see `UPSTREAM-LICENSE`.
`native-events.json` supplies deterministic examples validated against these
schemas. Subprocess fixtures use the native HTTP/SSE envelopes and consumed field
projections; they do not certify live model execution.

`initialize.response.json` is a retained historical ACP capture from the earlier
binding. It is not evidence for current transport capability negotiation, and the
adapter does not initialize or fall back through ACP.
