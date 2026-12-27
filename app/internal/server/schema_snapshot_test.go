package server

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/query"
)

// updateSchemaGoldens regenerates the testdata/schemas/*.input_schema.json
// files from the live MCP server. Run `go test ./internal/server/ -update`
// after intentional schema changes; otherwise this test acts as a
// regression guard against accidental drift in tool input schemas.
var updateSchemaGoldens = flag.Bool("update", false, "regenerate input-schema golden files")

// mcpSnapshotTools is the list of tool names we want byte-identical MCP
// InputSchemas for across refactors. CLI-only tools (e.g. sql) are checked
// from the HTTP API side via
// apiSnapshotTools in mux_api_test.go.
var mcpSnapshotTools = []string{
	"readme",
	"query",
	"search",
	"schema_overview",
	"describe_table",
	"propose_mutation",
	"propose_mutation_help",
	"withdraw_mutation",
	"record_browser_change",
	"mutation_review_status",
	"show_approval_token",
	"approval_token_review_status",
}

func TestMCPToolInputSchemasMatchGolden(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]query.RawResult{}}
	mutationSvc := mutations.NewService(fakeMutationStore{request: mutations.Request{ID: "snapshot"}}, mutations.Config{BaseURL: "https://snapshot.example.test"})
	srv := NewMCPServerWithMutations(runner, query.Options{MaxRows: 5, MaxFieldChars: 100}, mutationSvc)

	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = srv.Run(ctx, serverTransport) }()

	client := mcp.NewClient(&mcp.Implementation{Name: "snapshot-client", Version: "0.1.0"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("client connect failed: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })

	tools, err := session.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		t.Fatalf("ListTools failed: %v", err)
	}

	byName := map[string]*mcp.Tool{}
	for _, tl := range tools.Tools {
		byName[tl.Name] = tl
	}

	for _, name := range mcpSnapshotTools {
		tl, ok := byName[name]
		if !ok {
			t.Fatalf("tool %q not exposed; got %v", name, byName)
		}
		got, err := json.MarshalIndent(tl.InputSchema, "", "  ")
		if err != nil {
			t.Fatalf("marshal %s input schema: %v", name, err)
		}
		path := filepath.Join("testdata", "schemas", name+".input_schema.json")
		if *updateSchemaGoldens {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := os.WriteFile(path, append(got, '\n'), 0o644); err != nil {
				t.Fatalf("write golden: %v", err)
			}
			continue
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read golden %s: %v (run with -update to create it)", path, err)
		}
		gotWithNL := append(got, '\n')
		if string(gotWithNL) != string(want) {
			t.Fatalf("input schema for %s drifted.\n--- want ---\n%s\n--- got ---\n%s", name, want, gotWithNL)
		}
	}

	// Every tool's _meta, in one golden: which tools an MCP Apps host renders
	// with a view (_meta.ui.resourceUri) and which it hides from the model
	// (_meta.ui.visibility), so adding or dropping one is a reviewed change.
	metas := map[string]any{}
	for _, tl := range tools.Tools {
		if len(tl.Meta) > 0 {
			metas[tl.Name] = tl.Meta
		}
	}
	got, err := json.MarshalIndent(metas, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	path := filepath.Join("testdata", "schemas", "mcp_tool_meta.json")
	if *updateSchemaGoldens {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden %s: %v (run with -update to create it)", path, err)
	}
	if string(got) != string(want) {
		t.Fatalf("tool _meta drifted.\n--- want ---\n%s\n--- got ---\n%s", want, got)
	}
}

func TestMCPDoesNotListCLIOnlyTools(t *testing.T) {
	t.Parallel()
	runner := fakeRunner{results: map[string]query.RawResult{}}
	srv := NewMCPServer(runner, query.Options{MaxRows: 5, MaxFieldChars: 100})

	serverTransport, clientTransport := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = srv.Run(ctx, serverTransport) }()

	client := mcp.NewClient(&mcp.Implementation{Name: "snapshot-client", Version: "0.1.0"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("client connect failed: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })

	tools, err := session.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		t.Fatalf("ListTools failed: %v", err)
	}
	byName := map[string]bool{}
	for _, tl := range tools.Tools {
		byName[tl.Name] = true
	}
	for _, name := range cliOnlyToolNames {
		if byName[name] {
			t.Fatalf("CLI-only tool %q must not be exposed on MCP: %#v", name, byName)
		}
	}
}
