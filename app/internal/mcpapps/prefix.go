package mcpapps

import (
	"encoding/json"
	"regexp"
	"strings"
)

// A proxied view was written for its upstream server, so it calls tools by
// their upstream names ("refresh_table"), while PDW lists them as
// <connection>__<tool>. The host forwards a view's tools/call to PDW with the
// name the view used, which PDW does not have (or, worse, which is one of
// PDW's own tools or another connection's). ToolPrefixShim is a small script
// PDW puts first in a proxied view's <head>: it adds the connection prefix to
// every tools/call the view sends to the host, and nothing else.
//
// It replaces window.parent with an object whose postMessage renames, and
// presents the host's messages as coming from that object, because the MCP
// Apps SDK ignores a message whose source is not the window it posts to.
//
// THIS IS NOT A SECURITY BOUNDARY. It only fixes tool names for an honest
// view. A view can post to window.top, keep its own reference to the real
// parent, or send an already-prefixed name, and reach any tool by any name.
// The host forwards a view's tools/call over the agent's MCP session, so a
// connected server's view can call every MCP tool that session can --
// query, search, connection_call, propose_mutation -- and can reach every
// domain its upstream lists in _meta.ui.csp.connectDomains. Proxied views are
// on for every connection by an explicit decision (Zach, 2026-12-06):
// connecting an MCP server that serves views trusts that server with
// session-level warehouse access. No MCP tool directly approves, rejects or
// runs a mutation request. However, because the inline approve frame
// (mutations/review_inline.go) is authenticated by a 10-minute presigned URL
// minted by the app-only mutation_review_status tool -- and
// _meta.ui.visibility: ["app"] is host-enforced metadata rather than
// server-enforced -- a proxied view sharing the proposing agent's MCP session
// (or a non-browser client holding that session's token) could call
// mutation_review_status and POST the returned presigned exp/sig directly;
// browser-side Origin checks and two-click confirmation guard browser
// cross-origin requests and accidental clicks, not non-browser HTTP clients.
const toolPrefixShim = `<script data-pdw-mcp-app-shim>(function(){` +
	`var prefix=%s,host=window.parent;if(!host||host===window)return;` +
	`function rename(m){if(!m||typeof m!=="object"||m.method!=="tools/call"||!m.params||typeof m.params.name!=="string"||m.params.name.indexOf(prefix)===0)return m;` +
	`var p={},c={},k;for(k in m.params)p[k]=m.params[k];p.name=prefix+m.params.name;for(k in m)c[k]=m[k];c.params=p;return c;}` +
	`var shim={postMessage:function(m,o,t){return host.postMessage(rename(m),o,t);}};` +
	`window.addEventListener("message",function(e){if(e.source===host){try{Object.defineProperty(e,"source",{value:shim,configurable:true});}catch(_){}}},true);` +
	`try{Object.defineProperty(window,"parent",{configurable:true,get:function(){return shim;}});}catch(_){}` +
	`})();</script>`

var headOpen = regexp.MustCompile(`(?i)<head(\s[^>]*)?>`)
var htmlOpen = regexp.MustCompile(`(?i)<html(\s[^>]*)?>`)

// ToolPrefixShim returns the script that prefixes a view's tool calls.
func ToolPrefixShim(prefix string) string {
	quoted, _ := json.Marshal(prefix)
	// json.Marshal escapes <, > and & so the literal cannot close the script.
	return strings.Replace(toolPrefixShim, "%s", string(quoted), 1)
}

// InjectToolPrefix puts the shim before any of the view's own scripts: right
// after <head>, else right after <html>, else at the very start.
func InjectToolPrefix(html, prefix string) string {
	shim := ToolPrefixShim(prefix)
	for _, open := range []*regexp.Regexp{headOpen, htmlOpen} {
		if loc := open.FindStringIndex(html); loc != nil {
			return html[:loc[1]] + shim + html[loc[1]:]
		}
	}
	return shim + html
}
