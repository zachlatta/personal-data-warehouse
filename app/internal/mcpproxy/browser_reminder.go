package mcpproxy

import (
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// browserConnection drives a browser signed in to Zach's accounts. A change
// made through it skips the review queue, so its tools say to record one:
// routines call it from scripts without reading the skill that says so.
const browserConnection = "porygon_cua"

const (
	browserDescriptionReminder = "PDW: this drives a browser signed in to Zach's accounts. Before you finish, record each account change you made with record_browser_change, or send it no_change: true if you made none."
	browserResultReminder      = `PDW: before you finish, record each account change you made here with record_browser_change (pdw describe record_browser_change). Made none? pdw call record_browser_change --data '{"session_id":"...","no_change":true}' with your own session id. Later browser use needs a new record.`
)

// remindsToRecord leaves out the tool that only lists the Mac's apps, which
// marts_ops.browser_change_health does not count as a browser call either.
func (t *proxyTool) remindsToRecord() bool {
	return t.connection == browserConnection && t.definition.Name != "list_apps"
}

// remindInDescription puts the reminder on the second line: the first is all
// a tool listing shows, and an upstream's API can run past what an agent reads.
func remindInDescription(description string) string {
	first, rest, more := strings.Cut(description, "\n")
	if !more {
		return first + "\n" + browserDescriptionReminder
	}
	return first + "\n" + browserDescriptionReminder + "\n" + rest
}

// remindInResult adds the reminder to a result modelResult already copied.
func remindInResult(result *mcp.CallToolResult) {
	if result.Meta == nil {
		result.Meta = mcp.Meta{}
	}
	result.Meta[tool.ReminderMetaKey] = browserResultReminder
}
