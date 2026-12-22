package sink

import (
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// asyncAPISchemas returns components.schemas of docs/api/asyncapi.yaml.
func asyncAPISchemas(t *testing.T) map[string]any {
	t.Helper()
	data, err := os.ReadFile("../../docs/api/asyncapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	return doc["components"].(map[string]any)["schemas"].(map[string]any)
}

func schemaProperties(t *testing.T, schemas map[string]any, name string) []string {
	t.Helper()
	props := schemas[name].(map[string]any)["properties"].(map[string]any)
	out := make([]string, 0, len(props))
	for k := range props {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// jsonFields lists the JSON member names of a struct type.
func jsonFields(v any) []string {
	var out []string
	rt := reflect.TypeOf(v)
	for i := range rt.NumField() {
		name, _, _ := strings.Cut(rt.Field(i).Tag.Get("json"), ",")
		if name != "" && name != "-" {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// TestAsyncAPISchemasMatchTheWireTypes keeps the message schemas of
// docs/api/asyncapi.yaml in step with what the SSE and WebSocket sinks
// actually encode and decode: the members of an event record, and of a
// WebSocket subscription request.
func TestAsyncAPISchemasMatchTheWireTypes(t *testing.T) {
	t.Parallel()

	schemas := asyncAPISchemas(t)
	tests := []struct {
		schema string
		wire   any
	}{
		{"EventRecord", eventLine{}},
		{"SpecParam", specParamLine{}},
		{"SubscriptionRequest", wsSubscriptionRequest{}},
	}
	for _, tt := range tests {
		got, want := schemaProperties(t, schemas, tt.schema), jsonFields(tt.wire)
		if !slices.Equal(got, want) {
			t.Errorf("asyncapi.yaml %s has members %v, but %T encodes %v", tt.schema, got, tt.wire, want)
		}
	}
}

// TestAsyncAPISubscriptionActionsAreAccepted checks every action the spec
// lists is one the WebSocket sink applies, and that the reply's action is
// one the spec lists for replies.
func TestAsyncAPISubscriptionActionsAreAccepted(t *testing.T) {
	t.Parallel()

	schemas := asyncAPISchemas(t)
	enum := func(schema, prop string) []string {
		var out []string
		p := schemas[schema].(map[string]any)["properties"].(map[string]any)[prop].(map[string]any)
		for _, v := range p["enum"].([]any) {
			out = append(out, v.(string))
		}
		return out
	}
	replies := enum("SubscriptionReply", "action")
	for _, action := range enum("SubscriptionRequest", "action") {
		subs := &subscriptions{contracts: map[string]bool{}, topics: map[string]bool{}}
		reply := subs.apply(wsSubscriptionRequest{Action: action, Contract: "CABC"})
		if msg, failed := reply["error"]; failed {
			t.Errorf("action %q is in the spec but the sink refuses it: %v", action, msg)
			continue
		}
		if got, _ := reply["action"].(string); !slices.Contains(replies, got) {
			t.Errorf("action %q replies with action %q, which SubscriptionReply does not list (%v)", action, got, replies)
		}
	}
}
