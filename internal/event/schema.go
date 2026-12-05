package event

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed message-received.v1.json
var messageSchema []byte

const maxCachedSchemas = 256
const maxCachedSchemaBytes = 64 << 10

var compiledSchemas = struct {
	sync.RWMutex
	values map[string]*jsonschema.Schema
	keys   [maxCachedSchemas]string
	next   int
}{values: make(map[string]*jsonschema.Schema, maxCachedSchemas)}

func FixtureSchema() json.RawMessage { return bytes.Clone(messageSchema) }

func CompileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	if len(raw) > maxCachedSchemaBytes {
		return compileSchema(raw)
	}
	compiledSchemas.RLock()
	schema := compiledSchemas.values[string(raw)]
	compiledSchemas.RUnlock()
	if schema != nil {
		return schema, nil
	}

	schema, err := compileSchema(raw)
	if err != nil {
		return nil, err
	}
	key := string(raw)
	compiledSchemas.Lock()
	defer compiledSchemas.Unlock()
	if existing := compiledSchemas.values[key]; existing != nil {
		return existing, nil
	}
	slot := compiledSchemas.next
	delete(compiledSchemas.values, compiledSchemas.keys[slot])
	compiledSchemas.keys[slot] = key
	compiledSchemas.values[key] = schema
	compiledSchemas.next = (slot + 1) % maxCachedSchemas
	return schema, nil
}

func compileSchema(raw json.RawMessage) (*jsonschema.Schema, error) {
	const url = "https://schemas.meteor.invalid/event.json"
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	// Bundled metaschemas and local references work without file or network access.
	compiler.UseLoader(jsonschema.SchemeURLLoader{})
	if err := compiler.AddResource(url, document); err != nil {
		return nil, err
	}
	return compiler.Compile(url)
}

func ValidatePayload(schema *jsonschema.Schema, raw json.RawMessage) error {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("decode payload: %w", err)
	}
	return schema.Validate(value)
}
