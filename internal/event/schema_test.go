package event

import (
	"encoding/json"
	"testing"
)

func TestSchemaReferences(t *testing.T) {
	schema, err := CompileSchema(json.RawMessage(`{"$defs":{"word":{"type":"string"}},"$ref":"#/$defs/word"}`))
	if err != nil || ValidatePayload(schema, json.RawMessage(`"example"`)) != nil {
		t.Fatalf("an internal schema reference should work: %v", err)
	}

	for _, ref := range []string{"file:///tmp/meteor-private.json", "http://127.0.0.1/schema.json"} {
		if _, err := CompileSchema(json.RawMessage(`{"$ref":"` + ref + `"}`)); err == nil {
			t.Fatalf("allowed external reference %s", ref)
		}
	}
}
