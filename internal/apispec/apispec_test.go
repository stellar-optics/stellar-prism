package apispec_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"

	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

const (
	openAPIPath  = "../../docs/api/openapi.yaml"
	asyncAPIPath = "../../docs/api/asyncapi.yaml"
)

// The official meta-schemas, vendored so the suite makes no network call:
//
//   - testdata/openapi-3.0.schema.json is https://spec.openapis.org/oas/3.0/schema/2021-09-28
//     (OpenAPI Initiative, Apache-2.0);
//   - testdata/asyncapi-3.0.0.schema.json is schemas/3.0.0.json from
//     https://github.com/asyncapi/spec-json-schemas (AsyncAPI Initiative,
//     Apache-2.0), with its definitions bundled.
//
// Both are minified copies; refresh them from those URLs.
const (
	openAPISchemaURL  = "https://spec.openapis.org/oas/3.0/schema/2021-09-28"
	asyncAPISchemaURL = "http://asyncapi.com/definitions/3.0.0/asyncapi.json"
)

// offlineLoader refuses every URL: everything a schema refers to must be in
// the vendored files.
type offlineLoader struct{}

func (offlineLoader) Load(url string) (any, error) {
	return nil, fmt.Errorf("refusing to fetch %s: the meta-schemas are vendored and the tests run offline", url)
}

// loadSpec reads a YAML document into the JSON data model the validator
// expects (maps, slices, json.Number, strings, bools, nil).
func loadSpec(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	var raw any
	if err := yaml.Unmarshal(data, &raw); err != nil {
		t.Fatalf("%s is not valid YAML: %v", path, err)
	}
	asJSON, err := json.Marshal(raw)
	if err != nil {
		t.Fatalf("%s does not map onto JSON: %v", path, err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(asJSON))
	if err != nil {
		t.Fatal(err)
	}
	m, ok := doc.(map[string]any)
	if !ok {
		t.Fatalf("%s is not a mapping", path)
	}
	return m
}

func compileMetaSchema(t *testing.T, url, file string) *jsonschema.Schema {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", file))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	doc, err := jsonschema.UnmarshalJSON(f)
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(offlineLoader{})
	c.AssertFormat()
	if err := c.AddResource(url, doc); err != nil {
		t.Fatal(err)
	}
	sch, err := c.Compile(url)
	if err != nil {
		t.Fatalf("compiling %s: %v", file, err)
	}
	return sch
}

// TestSpecsValidateAgainstTheOfficialSchemas is the check every OpenAPI and
// AsyncAPI linter starts with: the document is a valid instance of its
// specification's JSON Schema.
func TestSpecsValidateAgainstTheOfficialSchemas(t *testing.T) {
	t.Parallel()

	tests := []struct {
		spec, schemaURL, schemaFile string
	}{
		{openAPIPath, openAPISchemaURL, "openapi-3.0.schema.json"},
		{asyncAPIPath, asyncAPISchemaURL, "asyncapi-3.0.0.schema.json"},
	}
	for _, tt := range tests {
		t.Run(filepath.Base(tt.spec), func(t *testing.T) {
			t.Parallel()
			sch := compileMetaSchema(t, tt.schemaURL, tt.schemaFile)
			if err := sch.Validate(loadSpec(t, tt.spec)); err != nil {
				t.Errorf("%s does not validate against %s:\n%v", tt.spec, tt.schemaFile, err)
			}
		})
	}
}

// resolvePointer follows a local JSON reference ("#/a/b") through doc.
func resolvePointer(doc map[string]any, ref string) (any, bool) {
	if !strings.HasPrefix(ref, "#/") {
		return nil, false
	}
	var cur any = doc
	for _, part := range strings.Split(ref[2:], "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[part]; !ok {
			return nil, false
		}
	}
	return cur, true
}

// refs collects every $ref in v.
func refs(v any, out *[]string) {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			if s, ok := x.(string); ok && k == "$ref" {
				*out = append(*out, s)
				continue
			}
			refs(x, out)
		}
	case []any:
		for _, x := range v {
			refs(x, out)
		}
	}
}

// TestSpecsAreInternallyConsistent applies the structural rules a linter
// checks beyond the JSON Schema: references resolve, operation IDs are
// unique, an AsyncAPI operation only sends or receives its own channel's
// messages, and every example matches the schema it illustrates.
func TestSpecsAreInternallyConsistent(t *testing.T) {
	t.Parallel()

	for _, path := range []string{openAPIPath, asyncAPIPath} {
		doc := loadSpec(t, path)
		var all []string
		refs(doc, &all)
		if len(all) == 0 {
			t.Errorf("%s has no references; the check below would prove nothing", path)
		}
		for _, ref := range all {
			if _, ok := resolvePointer(doc, ref); !ok {
				t.Errorf("%s: $ref %q does not resolve inside the document", path, ref)
			}
		}
	}

	openapi := loadSpec(t, openAPIPath)
	seen := map[string]string{}
	for path, item := range openapi["paths"].(map[string]any) {
		for method, op := range item.(map[string]any) {
			if !slices.Contains(httpMethods, strings.ToUpper(method)) {
				continue
			}
			id, _ := op.(map[string]any)["operationId"].(string)
			if id == "" {
				t.Errorf("openapi: %s %s has no operationId", method, path)
				continue
			}
			if other, dup := seen[id]; dup {
				t.Errorf("openapi: operationId %q is used by %s and %s %s", id, other, method, path)
			}
			seen[id] = method + " " + path
			hasSuccess := false
			for code := range op.(map[string]any)["responses"].(map[string]any) {
				if strings.HasPrefix(code, "2") {
					hasSuccess = true
				}
			}
			if !hasSuccess {
				t.Errorf("openapi: %s %s documents no success response", method, path)
			}
		}
	}

	asyncapi := loadSpec(t, asyncAPIPath)
	for name, op := range asyncapi["operations"].(map[string]any) {
		o := op.(map[string]any)
		channel := o["channel"].(map[string]any)["$ref"].(string)
		for _, m := range o["messages"].([]any) {
			ref := m.(map[string]any)["$ref"].(string)
			if !strings.HasPrefix(ref, channel+"/messages/") {
				t.Errorf("asyncapi: operation %s uses %s, which is not a message of its channel %s", name, ref, channel)
			}
		}
	}

	// Message examples against their payload schemas. AsyncAPI schemas are
	// a superset of JSON Schema draft-07.
	asJSON, err := json.Marshal(asyncapi)
	if err != nil {
		t.Fatal(err)
	}
	asyncDoc, err := jsonschema.UnmarshalJSON(bytes.NewReader(asJSON))
	if err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(offlineLoader{})
	c.DefaultDraft(jsonschema.Draft7)
	const base = "file:///asyncapi.json"
	if err := c.AddResource(base, asyncDoc); err != nil {
		t.Fatal(err)
	}
	checked := 0
	for name, msg := range asyncapi["components"].(map[string]any)["messages"].(map[string]any) {
		m := msg.(map[string]any)
		payloadRef := m["payload"].(map[string]any)["$ref"].(string)
		sch, err := c.Compile(base + payloadRef)
		if err != nil {
			t.Fatalf("asyncapi: compiling the payload of %s: %v", name, err)
		}
		examples, _ := m["examples"].([]any)
		if len(examples) == 0 {
			t.Errorf("asyncapi: message %s has no example", name)
		}
		for _, ex := range examples {
			e := ex.(map[string]any)
			if err := sch.Validate(e["payload"]); err != nil {
				t.Errorf("asyncapi: example %v of message %s does not match its schema:\n%v", e["name"], name, err)
			}
			checked++
		}
	}
	if checked == 0 {
		t.Error("asyncapi: no message example was checked")
	}
}

var httpMethods = []string{
	http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
	http.MethodPatch, http.MethodDelete, http.MethodOptions,
}

// served reports whether h serves method on path: anything but 404 (no such
// route) and 405 (route without that method). The request's context is
// already cancelled, so a streaming handler returns after its first write.
func served(h http.Handler, method, path string) bool {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(method, path, nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func sorted(s []string) []string {
	out := slices.Clone(s)
	sort.Strings(out)
	return slices.Compact(out)
}

// TestOpenAPIMatchesTheServedRoutes diffs docs/api/openapi.yaml against the
// HTTP handlers prism serves: every documented path and method is served,
// and every served path and method is documented.
func TestOpenAPIMatchesTheServedRoutes(t *testing.T) {
	t.Parallel()

	sse := sink.NewSseServerSink()
	defer sse.Close()
	health, err := stream.NewHealthServer(stream.HealthServerOptions{
		Addr:    "127.0.0.1:0", // never started: only the handler is used
		Monitor: stream.NewHealthMonitor(stream.HealthMonitorOptions{}),
	})
	if err != nil {
		t.Fatal(err)
	}
	prom, err := sink.NewPrometheus(sink.PrometheusOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer prom.Close()

	// The handlers behind each route, from the paths they declare.
	handlers := map[string][]http.Handler{}
	for _, p := range sink.SSEPaths() {
		handlers[p] = append(handlers[p], sse)
	}
	for _, p := range stream.HealthPaths() {
		handlers[p] = append(handlers[p], health.Handler())
	}
	handlers[sink.PrometheusPath] = append(handlers[sink.PrometheusPath], prom.Handler())

	doc := loadSpec(t, openAPIPath)
	paths := doc["paths"].(map[string]any)
	if got, want := sortedKeys(paths), sortedKeys(handlers); !slices.Equal(got, want) {
		t.Fatalf("openapi.yaml documents paths %v, but the handlers serve %v", got, want)
	}
	for path, hs := range handlers {
		var documented []string
		for k := range paths[path].(map[string]any) {
			if m := strings.ToUpper(k); slices.Contains(httpMethods, m) {
				documented = append(documented, m)
			}
		}
		documented = sorted(documented)
		for _, h := range hs {
			var implemented []string
			for _, m := range httpMethods {
				if served(h, m, path) {
					implemented = append(implemented, m)
				}
			}
			if implemented = sorted(implemented); !slices.Equal(documented, implemented) {
				t.Errorf("%s: openapi.yaml documents %v, the %T handler serves %v", path, documented, h, implemented)
			}
		}
	}

	// The declared paths are the handlers' whole surface: anything else is
	// a 404. (The metrics server answers on any path by design.)
	for _, h := range []http.Handler{sse, health.Handler()} {
		if served(h, http.MethodGet, "/not-a-route") {
			t.Errorf("the %T handler serves /not-a-route, which no path list declares", h)
		}
	}
}

// TestAsyncAPIMatchesTheServedRoutes diffs the channel addresses of
// docs/api/asyncapi.yaml, per server, against the paths the SSE and
// WebSocket handlers serve.
func TestAsyncAPIMatchesTheServedRoutes(t *testing.T) {
	t.Parallel()

	sse := sink.NewSseServerSink()
	defer sse.Close()
	ws := sink.NewWebSocketServerSink()
	defer ws.Close()
	want := map[string][]string{"sse": sorted(sink.SSEPaths()), "ws": sorted(sink.WebSocketPaths())}
	handlers := map[string]http.Handler{"sse": sse, "ws": ws}

	doc := loadSpec(t, asyncAPIPath)
	if got := sortedKeys(doc["servers"].(map[string]any)); !slices.Equal(got, sortedKeys(want)) {
		t.Fatalf("asyncapi.yaml declares servers %v, want %v", got, sortedKeys(want))
	}
	got := map[string][]string{}
	for name, ch := range doc["channels"].(map[string]any) {
		c := ch.(map[string]any)
		address, _ := c["address"].(string)
		servers, _ := c["servers"].([]any)
		if address == "" || len(servers) == 0 {
			t.Errorf("channel %s must name its address and its servers", name)
			continue
		}
		for _, s := range servers {
			server := strings.TrimPrefix(s.(map[string]any)["$ref"].(string), "#/servers/")
			got[server] = append(got[server], address)
		}
	}
	for server, paths := range want {
		if g := sorted(got[server]); !slices.Equal(g, paths) {
			t.Errorf("asyncapi.yaml gives the %s server channels at %v, but its handler serves %v", server, g, paths)
		}
		for _, p := range paths {
			if !served(handlers[server], http.MethodGet, p) {
				t.Errorf("the %s handler does not serve %s, which it declares", server, p)
			}
		}
		if served(handlers[server], http.MethodGet, "/not-a-route") {
			t.Errorf("the %s handler serves /not-a-route, which it does not declare", server)
		}
	}
}
