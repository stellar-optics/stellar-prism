// Package apispec holds the checks that keep the machine-readable API
// descriptions in docs/api honest:
//
//   - docs/api/openapi.yaml (OpenAPI 3.0) for the plain HTTP endpoints: the SSE
//     stream's HTTP contract, the health probes and the metrics exposition;
//   - docs/api/asyncapi.yaml (AsyncAPI 3.0) for the SSE and WebSocket streams
//     of prism serve.
//
// Its tests validate both documents against the official OpenAPI 3.0 and
// AsyncAPI 3.0.0 JSON Schemas (vendored in testdata, so the suite stays
// offline), apply the structural rules a spec linter adds on top (every
// reference resolves, operation IDs are unique, an operation only uses its
// channel's messages, examples match their schemas), and diff the documented
// paths and methods against the routes the handlers actually serve.
//
// The package has no code of its own.
package apispec
