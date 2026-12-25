package query

import (
	"context"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// Every AI-conversation events table shares marts_ai_conversations.events'
// synonyms, so each gives that table's answers under its own name.
func TestTheAIConversationEventTablesGiveTheSameAnswers(t *testing.T) {
	const mart = "marts_ai_conversations.events"
	columns := []string{"source", "session_id", "event_uuid", "device", "seq", "occurred_at", "text", "tool_input_json", "tool_result_json", "ingested_at"}
	message := func(relation, missing string) string {
		sql := "SELECT e." + missing + " FROM " + relation + " e"
		runner := &schemaRunner{columns: map[string][]string{relation: columns}, fails: map[string]error{sql: missingColumn(sql, "e."+missing, 1)}}
		return NewService(runner, Options{}).ExecuteFull(context.Background(), "q", sql, "csv").Error
	}
	tables := 0
	for relation, synonyms := range warehouse.ColumnSynonyms {
		if _, shared := synonyms["turn_index"]; !shared || relation == mart {
			continue
		}
		tables++
		for missing := range warehouse.ColumnSynonyms[mart] {
			want := strings.ReplaceAll(message(mart, missing), mart, relation)
			if got := message(relation, missing); got == "" || got != want {
				t.Errorf("%s.%s\n got  %s\n want %s", relation, missing, got, want)
			}
		}
	}
	if tables != 10 {
		t.Errorf("%d tables share the block, want 10", tables)
	}
}

// Each of these names one fact its table stores under another name, so the
// error suggests that column first and the statement runs with it.
func TestAWrongNameForTheSameFactIsSuggestedAndCorrected(t *testing.T) {
	for _, c := range []struct {
		relation, missing, want string
		columns                 []string
	}{
		{"base_slack.messages", "ts_utc", "message_datetime", []string{"message_ts", "message_datetime", "synced_at"}},
		{"base_slack.users", "username", "name", []string{"user_id", "name", "real_name", "display_name"}},
		{"base_slack.conversations", "kind", "conversation_type", []string{"conversation_id", "conversation_type", "name"}},
		{"base_slack.conversations", "type", "conversation_type", []string{"conversation_id", "conversation_type", "name"}},
		{"base_slack.conversations", "channel_type", "conversation_type", []string{"conversation_id", "conversation_type", "name"}},
		{"base_gmail.messages", "sender_email", "from_address", []string{"message_id", "from_address", "to_addresses"}},
		{"base_gmail.attachments", "size_bytes", "size", []string{"attachment_id", "filename", "size"}},
		{"timeline.events", "event_type", "kind", []string{"event_id", "source", "kind", "title"}},
		{"marts_voice_memos.recordings", "started_at", "recorded_at", []string{"recording_id", "recorded_at", "meeting_start_at"}},
		{"base_google_drive.files", "title", "name", []string{"file_id", "name", "folder_path"}},
		{"base_browser_history.visits", "visit_time", "visited_at", []string{"visit_id", "visited_at", "exported_at"}},
		{"base_whoop_private.documents", "document_type", "kind", []string{"kind", "doc_key", "collected_at"}},
		{"base_whoop_private.documents", "doc_type", "kind", []string{"kind", "doc_key", "collected_at"}},
		{"marts_finance.transactions", "account_mask", "mask", []string{"account_id", "account", "account_name", "mask"}},
		{"marts_finance.accounts", "account_name", "name", []string{"account_id", "account", "name", "mask"}},
		{"base_plaid.accounts", "account_name", "name", []string{"account", "account_id", "name", "official_name"}},
		{"ops.upstream_mutation_operations", "operation_index", "request_index", []string{"id", "request_id", "request_index", "operation"}},
		{"ops.upstream_mutation_operations", "op_index", "request_index", []string{"id", "request_id", "request_index", "operation"}},
		{"marts_ops.table_freshness", "schema_name", "table_schema", []string{"table_id", "table_schema", "table_name"}},
		{"marts_ops.table_freshness", "relation_name", "table_name", []string{"table_id", "table_schema", "table_name"}},
	} {
		asked := "SELECT " + c.missing + " FROM " + c.relation
		runner := &schemaRunner{columns: map[string][]string{c.relation: c.columns}, fails: map[string]error{asked: missingColumn(asked, c.missing, 1)}}
		svc := NewService(runner, Options{})
		if resp := svc.ExecuteFullCorrected(context.Background(), "q", asked, "csv"); resp.CorrectedSQL != "SELECT "+c.want+" FROM "+c.relation {
			t.Errorf("%s: corrected to %q, error %s", asked, resp.CorrectedSQL, resp.Error)
		}
		if resp := svc.ExecuteFull(context.Background(), "q", asked, "csv"); !strings.Contains(resp.Error, "(did you mean "+c.relation+"."+c.want) {
			t.Errorf("%s: %s", asked, resp.Error)
		}
	}
}

// Each of these shares a word with a column that holds another fact, or could
// mean two columns: it is neither suggested nor corrected, and the error still
// lists the columns there are.
func TestALookAlikeOfAnotherFactIsNotSuggested(t *testing.T) {
	for _, c := range []struct {
		relation, missing string
		columns           []string
	}{
		{"timeline.events", "text", []string{"occurred_at", "title", "snippet", "search_text"}},
		{"base_slack.messages", "conversation_type", []string{"conversation_id", "message_datetime", "type", "subtype"}},
		{"base_google_drive.files", "owner_name", []string{"file_id", "name", "owners_json"}},
		{"marts_contacts.contact_points", "kind", []string{"source_kind", "point_type", "point_value"}},
	} {
		asked := "SELECT " + c.missing + " FROM " + c.relation
		runner := &schemaRunner{columns: map[string][]string{c.relation: c.columns}, fails: map[string]error{asked: missingColumn(asked, c.missing, 1)}}
		resp := NewService(runner, Options{}).ExecuteFullCorrected(context.Background(), "q", asked, "csv")
		if resp.CorrectedSQL != "" || strings.Contains(resp.Error, "did you mean") || !strings.Contains(resp.Error, "columns on "+c.relation+": "+strings.Join(c.columns, ", ")) {
			t.Errorf("%s: corrected to %q, error %s", asked, resp.CorrectedSQL, resp.Error)
		}
	}
}
