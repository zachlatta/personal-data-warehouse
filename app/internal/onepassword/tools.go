package onepassword

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mcpapps"
	"github.com/zachlatta/personal-data-warehouse/app/internal/mutations"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// Tools returns the 1Password agent tools when the caller in ctx is allowed at
// least one enabled 1Password connection. Returning nil otherwise keeps
// tools/list uncluttered when no 1Password connection is shared with a client.
func (s *Service) Tools(ctx context.Context) ([]tool.Tool, error) {
	if s == nil || s.store == nil {
		return nil, nil
	}
	allowedConns, err := s.allowedConnections(ctx)
	if err != nil {
		return nil, err
	}
	if len(allowedConns) == 0 {
		return nil, nil
	}
	var requestMeta mcp.Meta
	if s.hasReviewUI {
		requestMeta = mcpapps.ToolMeta(mutations.ReviewAppURI)
	}
	return []tool.Tool{
		&tool.Typed[SearchInput, SearchOutput]{
			NameStr:  "onepassword_search",
			TitleStr: "Search 1Password Items (Metadata Only)",
			DescriptionStr: "List or search 1Password item metadata (vault, item_id, title, category, website URLs, tags) from a connected 1Password Service Account. " +
				"Returns metadata only — never passwords, OTP codes, or secret fields. " +
				"Use query or url to find a login, then call onepassword_request_credential to request human approval before retrieving the secret.",
			SurfacesField:     tool.SurfaceAll,
			SuppressLogOutput: true,
			Handle:            s.SearchItems,
		},
		&tool.Typed[RequestCredentialInput, RequestCredentialOutput]{
			NameStr:  "onepassword_request_credential",
			TitleStr: "Request 1Password Credential Approval",
			DescriptionStr: "Submit a human-reviewed request in PDW Mutation Review to retrieve one specific 1Password login/item (verified live from 1Password metadata). " +
				"Requires vault_id and item_id from onepassword_search plus a clear reason. " +
				"Never returns secrets directly; wait for Zach to approve, then call onepassword_get_credential with the returned request_id.",
			SurfacesField:     tool.SurfaceAll,
			MetaField:         requestMeta,
			SuppressLogOutput: true,
			Handle:            s.RequestCredential,
		},
		&tool.Typed[GetCredentialInput, GetCredentialOutput]{
			NameStr:  "onepassword_get_credential",
			TitleStr: "Retrieve Approved 1Password Credential",
			DescriptionStr: "Retrieve an explicitly human-approved onepassword_request_credential item. " +
				"Bound to the original requester, valid for 10 minutes after approval, and strictly one-time use. " +
				"Non-secret metadata (username, title, websites) is returned directly; all secret values (password, otp_code, notes, custom fields) are base64-JSON encoded in credential.credential_secret (credential_secret_encoding: \"base64_json\") so PDW's transcript redaction masks them automatically. " +
				"Decode in memory when logging in and never print or echo decoded secrets.",
			SurfacesField:     tool.SurfaceAll,
			SuppressLogOutput: true,
			Handle:            s.GetCredential,
		},
	}, nil
}
