// Package mcpschema builds MCP tool definitions whose JSON schemas treat
// json.RawMessage as "any JSON value" (the default inference would describe it
// as an array of bytes and reject objects).
package mcpschema

import (
	"encoding/json"
	"reflect"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

var opts = &jsonschema.ForOptions{TypeSchemas: map[reflect.Type]*jsonschema.Schema{
	reflect.TypeFor[json.RawMessage](): {},
}}

// Tool returns a tool with input (and, unless Out is any, output) schemas inferred with RawMessage support.
func Tool[In, Out any](name, description string) *mcp.Tool {
	t := &mcp.Tool{Name: name, Description: description}
	in, err := jsonschema.For[In](opts)
	if err != nil {
		panic(err)
	}
	t.InputSchema = in
	if reflect.TypeFor[Out]() != reflect.TypeFor[any]() {
		out, err := jsonschema.For[Out](opts)
		if err != nil {
			panic(err)
		}
		t.OutputSchema = out
	}
	return t
}
