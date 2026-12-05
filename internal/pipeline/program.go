package pipeline

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"

	"projectmeteor/internal/event"
)

type Filter struct {
	Field  string  `json:"field"`
	Equals *string `json:"equals"`
}

// Program always executes schema validation, filter, mapping and routing in that order.
type Program struct {
	Filter    *Filter           `json:"filter,omitempty"`
	Map       map[string]string `json:"map,omitempty"` // Output field to input field.
	Routes    []string          `json:"routes"`
	Aggregate *AggregateSpec    `json:"aggregate,omitempty"`
}

func Parse(raw []byte) (Program, error) {
	var program Program
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&program) != nil || decoder.Decode(&struct{}{}) != io.EOF {
		return Program{}, errors.New("supply one program with filter, map, and routes fields")
	}

	if program.Filter != nil && (!event.ValidID(program.Filter.Field) || program.Filter.Equals == nil || len(*program.Filter.Equals) > 1024) {
		return Program{}, errors.New("filter requires a field name and a string equals value of at most 1024 bytes")
	}

	if len(program.Map) > 32 {
		return Program{}, errors.New("map supports up to 32 fields")
	}

	for output, input := range program.Map {
		if !event.ValidID(output) || !event.ValidID(input) {
			return Program{}, errors.New("map entries must use valid output and input field names")
		}
	}

	if len(program.Routes) > 16 || (len(program.Routes) == 0 && program.Aggregate == nil) {
		return Program{}, errors.New("supply up to 16 routes and at least one route or an aggregation")
	}

	if program.Aggregate != nil && !program.Aggregate.Valid() {
		return Program{}, errors.New("aggregation needs a key field, optional numeric value field, and lateness from 0 to 3600 seconds")
	}

	seen := make(map[string]bool, len(program.Routes))
	for _, route := range program.Routes {
		if !event.ValidID(route) || seen[route] {
			return Program{}, errors.New("route names must be valid and unique")
		}
		seen[route] = true
	}
	return program, nil
}
