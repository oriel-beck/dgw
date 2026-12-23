package spec_test

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/oriel-beck/dgw/spec/spectest"
)

func unmarshal(s string) (any, error) { return jsonschema.UnmarshalJSON(strings.NewReader(s)) }

// Every schema compiles.
func TestSchemasCompile(t *testing.T) {
	for _, ref := range []string{
		"control/request.schema.json", "control/reply.schema.json", "status.schema.json",
		"gateway.schema.json#/$defs/fromDgw", "gateway.schema.json#/$defs/toDgw",
		"http.openapi.json#/components/schemas/Guild", "http.openapi.json#/components/schemas/Self",
		"http.openapi.json#/components/schemas/Readiness", "http.openapi.json#/components/schemas/Error",
		"http.openapi.json#/components/schemas/LocalError", "http.openapi.json#/components/schemas/Local429",
	} {
		if _, err := spectest.Schema(ref); err != nil {
			t.Errorf("%s: %v", ref, err)
		}
	}
}

// Requests the schema must accept or refuse.
func TestRequestSchema(t *testing.T) {
	s, err := spectest.Schema("control/request.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		body string
		ok   bool
	}{
		{`{"type":"register","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"},"joinKey":"k","intents":["GUILDS"]}`, true},
		{`{"type":"register","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"},"joinKey":"k","intents":513,"events":["MESSAGE_CREATE"],"mode":"shared","ordering":"guild","partitions":4,"queue":{"messageTtlSeconds":60}}`, true},
		{`{"type":"register","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"},"intents":["GUILDS"]}`, false}, // no join key
		{`{"type":"register","v":1,"service":"bot","instanceId":"i1","joinKey":"k","intents":["GUILDS"]}`, false},       // no token
		{`{"type":"register","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"},"joinKey":"k"}`, false},
		{`{"type":"register","v":1,"service":"Bot.Name","instanceId":"i1","bot":{"token":"t"},"joinKey":"k","intents":[]}`, false},
		{`{"type":"register","v":2,"service":"bot","instanceId":"i1","bot":{"token":"t"},"joinKey":"k","intents":[]}`, false},
		{`{"type":"heartbeat","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}}`, true},
		{`{"type":"heartbeat","v":1,"service":"bot","instanceId":"i1"}`, false},
		{`{"type":"heartbeat","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"}}`, false},                                                          // the token only joins
		{`{"type":"heartbeat","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","token":"t"}}`, false}, // both
		{`{"type":"heartbeat","v":1,"service":"bot","instanceId":"i1","bot":{"key":"not-a-key"}}`, false},
		{`{"type":"register","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"intents":["GUILDS"]}`, true}, // later instances
		{`{"type":"rotate_credentials","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"joinKey":"k"}`, true},
		{`{"type":"rotate_credentials","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}}`, false},
		{`{"type":"unregister","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"removeService":true}`, true},
		{`{"type":"unregister","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"removeBot":true}`, true},
		{`{"type":"rotate_credentials","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"},"joinKey":"k"}`, true},
		{`{"type":"rotate_credentials","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"}}`, false},
		{`{"type":"command","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"op":3,"d":{"status":"online","activities":[],"since":null,"afk":false}}`, true},
		{`{"type":"command","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"op":8,"d":{"guild_id":"4194304","query":"","limit":0}}`, true},
		{`{"type":"command","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"op":8,"d":{"guild_id":"4194304"}}`, false},
		{`{"type":"command","v":1,"service":"bot","instanceId":"i1","bot":{"key":"dgwk_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},"op":2,"d":{}}`, false},
		{`{"type":"dance","v":1,"service":"bot","instanceId":"i1","bot":{"token":"t"}}`, false},
	} {
		v, _ := unmarshal(c.body)
		if err := s.Validate(v); (err == nil) != c.ok {
			t.Errorf("%s: valid=%v, want %v (%v)", c.body, err == nil, c.ok, err)
		}
	}
}

// errors.json lists exactly the codes dgw's code sends, and the reply
// schema and the TypeScript client agree on the control ones.
func TestErrorCodes(t *testing.T) {
	codes := spectest.ErrorCodes(t)
	used := map[string]bool{}
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`Code\w+\s*=\s*"([A-Z_]+)"`),
		regexp.MustCompile(`"code":\s*"([A-Z_]+)"`),
		regexp.MustCompile(`stateError\(w, [^,]+, "([A-Z_]+)"`),
	}
	root := filepath.Join(spectest.Dir(), "..", "internal")
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, re := range patterns {
			for _, m := range re.FindAllStringSubmatch(string(b), -1) {
				used[m[1]] = true
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for c := range used {
		if _, ok := codes[c]; !ok {
			t.Errorf("code %s is sent but not in errors.json", c)
		}
	}
	var control []string
	for c, e := range codes {
		if !used[c] {
			t.Errorf("errors.json lists %s, which nothing sends", c)
		}
		if slices.Contains(e.Where, "control") {
			control = append(control, c)
		}
	}
	sort.Strings(control)

	var reply struct {
		Properties struct {
			Code struct {
				Enum []string `json:"enum"`
			} `json:"code"`
		} `json:"properties"`
	}
	spectest.ReadJSON(t, "control/reply.schema.json", &reply)
	enum := slices.Sorted(slices.Values(reply.Properties.Code.Enum))
	if !slices.Equal(enum, control) {
		t.Errorf("reply.schema.json codes %v, errors.json control codes %v", enum, control)
	}

	ts, err := os.ReadFile(filepath.Join(spectest.Dir(), "..", "clients", "typescript", "src", "protocol.ts"))
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile(`(?s)export type RejectCode =(.*?);`).FindStringSubmatch(string(ts))
	if block == nil {
		t.Fatal("no RejectCode in protocol.ts")
	}
	var tsCodes []string
	for _, m := range regexp.MustCompile(`'([A-Z_]+)'`).FindAllStringSubmatch(block[1], -1) {
		tsCodes = append(tsCodes, m[1])
	}
	sort.Strings(tsCodes)
	if !slices.Equal(tsCodes, control) {
		t.Errorf("TypeScript RejectCode %v, errors.json control codes %v", tsCodes, control)
	}
}
