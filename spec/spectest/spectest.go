// Package spectest checks Go code against the protocol files in spec/, so
// the files stay the contract: tests validate the messages and responses
// dgw produces against them.
package spectest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Dir is the spec directory.
func Dir() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Dir(filepath.Dir(file))
}

var (
	mu       sync.Mutex
	compiler *jsonschema.Compiler
	schemas  = map[string]*jsonschema.Schema{}
)

// Schema compiles a schema by its path under spec/, with an optional JSON
// pointer: "control/reply.schema.json" or
// "http.openapi.json#/components/schemas/Guild".
func Schema(ref string) (*jsonschema.Schema, error) {
	mu.Lock()
	defer mu.Unlock()
	if s, ok := schemas[ref]; ok {
		return s, nil
	}
	if compiler == nil {
		compiler = jsonschema.NewCompiler()
		compiler.DefaultDraft(jsonschema.Draft2020)
		compiler.UseLoader(loader{})
	}
	s, err := compiler.Compile(url(ref))
	if err != nil {
		return nil, err
	}
	schemas[ref] = s
	return s, nil
}

// url maps a spec path to the URL the files' $ids use.
func url(ref string) string {
	return "https://github.com/oriel-beck/dgw/spec/" + ref
}

// loader reads the spec files from disk for their $id URLs.
type loader struct{}

func (loader) Load(u string) (any, error) {
	path := strings.TrimPrefix(u, "https://github.com/oriel-beck/dgw/spec/")
	f, err := os.Open(filepath.Join(Dir(), filepath.FromSlash(path)))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return jsonschema.UnmarshalJSON(f)
}

// Validate fails t unless data matches the schema at ref.
func Validate(t testing.TB, ref string, data []byte) {
	t.Helper()
	if err := Check(ref, data); err != nil {
		t.Fatal(err)
	}
}

// Check returns an error unless data matches the schema at ref. Unlike
// Validate, it can be used from any goroutine.
func Check(ref string, data []byte) error {
	s, err := Schema(ref)
	if err != nil {
		return fmt.Errorf("schema %s: %w", ref, err)
	}
	v, err := jsonschema.UnmarshalJSON(strings.NewReader(string(data)))
	if err != nil {
		return fmt.Errorf("%s: not JSON: %w\n%s", ref, err, data)
	}
	if err := s.Validate(v); err != nil {
		return fmt.Errorf("%s does not match the spec: %v\n%s", ref, err, data)
	}
	return nil
}

// ErrorCode is one entry of errors.json.
type ErrorCode struct {
	Where   []string `json:"where"`
	Status  int      `json:"status"`
	Meaning string   `json:"meaning"`
}

// ErrorCodes reads errors.json.
func ErrorCodes(t testing.TB) map[string]ErrorCode {
	t.Helper()
	var f struct {
		Codes map[string]ErrorCode `json:"codes"`
	}
	ReadJSON(t, "errors.json", &f)
	return f.Codes
}

// ReadJSON decodes a spec file.
func ReadJSON(t testing.TB, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(Dir(), filepath.FromSlash(path)))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}
