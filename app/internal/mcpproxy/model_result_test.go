package mcpproxy

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// Every content type the SDK decodes, each with a private _meta key beside ui.
const resultWithPrivateMeta = `{
"_meta":{"ui":{"resourceUri":"ui://example/view"},"private":1,"ui/resourceUri":"ui://example/legacy"},
"content":[
{"type":"text","text":"t","_meta":{"private":1,"ui":{"x":1}},"annotations":{"priority":1}},
{"type":"image","mimeType":"image/png","data":"aGk=","_meta":{"private":1}},
{"type":"audio","mimeType":"audio/wav","data":"aGk=","_meta":{"private":1}},
{"type":"resource_link","uri":"https://example.com/a","name":"a","_meta":{"private":1}},
{"type":"resource","_meta":{"private":1},"resource":{"uri":"https://example.com/b","text":"b","_meta":{"private":1}}},
{"type":"tool_use","id":"1","name":"n","input":{"a":1},"_meta":{"private":1}},
{"type":"tool_result","toolUseId":"1","content":[{"type":"text","text":"in","_meta":{"private":1}}],"_meta":{"private":1}}],
"structuredContent":{"private":"kept","_meta":{"private":"kept"}},"isError":true}`

func TestModelResultDropsPrivateMetaAtEveryLevelFromACopy(t *testing.T) {
	var upstream mcp.CallToolResult
	if err := json.Unmarshal([]byte(resultWithPrivateMeta), &upstream); err != nil {
		t.Fatal(err)
	}
	before, _ := json.Marshal(&upstream)
	got, _ := json.Marshal(modelResult(&upstream))
	if after, _ := json.Marshal(&upstream); string(after) != string(before) {
		t.Fatalf("the upstream's result was changed in place: %s", after)
	}
	var want mcp.CallToolResult
	if err := json.Unmarshal([]byte(strings.NewReplacer(
		`,"private":1,"ui/resourceUri":"ui://example/legacy"`, ``, `{"private":1,"ui"`, `{"ui"`,
		`"_meta":{"private":1},`, ``, `,"_meta":{"private":1}`, ``,
	).Replace(resultWithPrivateMeta)), &want); err != nil {
		t.Fatal(err)
	}
	wanted, _ := json.Marshal(&want)
	if string(got) != string(wanted) {
		t.Fatalf("model result\n got %s\nwant %s", got, wanted)
	}
	if empty, _ := json.Marshal(modelResult(&mcp.CallToolResult{Content: []mcp.Content{}})); string(empty) != `{"content":[]}` {
		t.Fatalf("empty result = %s", empty)
	}
}

// Invoke is the safe way in, so a new caller of it needs to know no rule.
func TestInvokeRefusesACardOnlyToolBeforeTheUpstream(t *testing.T) {
	service, upstream := newBoardConnection(t)
	tools, err := service.Tools(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range tools {
		_, isError, err := tl.Invoke(context.Background(), json.RawMessage(`{}`))
		if tl.Name() != "air__refresh_board" {
			if err != nil || isError {
				t.Errorf("%s: %v", tl.Name(), err)
			}
			continue
		}
		var invalid *tool.InvalidInputError
		if !errors.As(err, &invalid) || !strings.Contains(invalid.Message, "card only") {
			t.Errorf("card-only tool: %v", err)
		}
	}
	upstream.mu.Lock()
	defer upstream.mu.Unlock()
	if len(upstream.calls) != 1 || upstream.calls[0] != "show_board" {
		t.Fatalf("upstream calls = %v", upstream.calls)
	}
}
