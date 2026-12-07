package contracts

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

//go:embed schemas/pack.schema.json schemas/common.schema.json
var packSchemas embed.FS

var packSchema = sync.OnceValues(compilePackSchema)

// ValidatePackManifest applies the embedded v1 schema to one JSON document.
// It rejects duplicate keys so every declared pin has one unambiguous digest.
func ValidatePackManifest(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	value, err := decodeManifestValue(decoder, 0)
	if err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fmt.Errorf("expected one JSON manifest object")
	}
	schema, err := packSchema()
	if err != nil {
		return err
	}
	return schema.Validate(value)
}

func compilePackSchema() (*jsonschema.Schema, error) {
	const baseURL = "https://nagare.dev/contracts/v1/"
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat = true
	compiler.LoadURL = func(resource string) (io.ReadCloser, error) {
		return nil, fmt.Errorf("unavailable local schema resource %q", resource)
	}
	for _, name := range []string{"common.schema.json", "pack.schema.json"} {
		data, err := packSchemas.ReadFile("schemas/" + name)
		if err != nil {
			return nil, err
		}
		if err := compiler.AddResource(baseURL+name, bytes.NewReader(data)); err != nil {
			return nil, err
		}
	}
	return compiler.Compile(baseURL + "pack.schema.json")
}

func decodeManifestValue(decoder *json.Decoder, depth int) (any, error) {
	if depth > 64 {
		return nil, fmt.Errorf("manifest exceeds the maximum JSON depth of 64")
	}
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		object := make(map[string]any)
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			name, ok := key.(string)
			if !ok {
				return nil, fmt.Errorf("expected a JSON object field name")
			}
			if _, ok := object[name]; ok {
				return nil, fmt.Errorf("duplicate manifest key %q", name)
			}
			object[name], err = decodeManifestValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
		}
		_, err := decoder.Token()
		return object, err
	case json.Delim('['):
		array := []any{}
		for decoder.More() {
			value, err := decodeManifestValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		_, err := decoder.Token()
		return array, err
	default:
		if number, ok := token.(json.Number); ok && !boundedManifestNumber(number.String()) {
			return nil, fmt.Errorf("manifest number exceeds supported precision or exponent")
		}
		return token, nil
	}
}

func boundedManifestNumber(text string) bool {
	if len(text) > 256 {
		return false
	}
	if index := strings.IndexAny(text, "eE"); index >= 0 {
		exponent, err := strconv.Atoi(text[index+1:])
		return err == nil && exponent >= -1024 && exponent <= 1024
	}
	return true
}
