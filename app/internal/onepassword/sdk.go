package onepassword

import (
	"context"
	"errors"
	"strings"

	op "github.com/1password/onepassword-sdk-go"
	"github.com/zachlatta/personal-data-warehouse/app/internal/buildinfo"
)

// VaultClient is the minimal read-only surface PDW uses against 1Password.
// Tests supply a fake ClientFactory so no live 1Password token is ever needed.
type VaultClient interface {
	ListVaults(ctx context.Context) ([]Vault, error)
	ListItems(ctx context.Context, vaultID string) ([]ItemOverview, error)
	GetItem(ctx context.Context, vaultID, itemID string) (ItemCredential, error)
}

// ClientFactory builds a VaultClient authenticated with a 1Password Service Account token.
type ClientFactory func(ctx context.Context, serviceAccountToken string) (VaultClient, error)

type sdkClient struct {
	client *op.Client
	token  string
}

// NewSDKClient authenticates to 1Password using the official pure-Go WASM SDK
// and a Service Account token. No external daemon or op CLI binary is required.
func NewSDKClient(ctx context.Context, serviceAccountToken string) (VaultClient, error) {
	if strings.TrimSpace(serviceAccountToken) == "" {
		return nil, errors.New("1Password service account token is required")
	}
	version := buildinfo.GitSHA()
	if version == "" {
		version = "dev"
	}
	client, err := op.NewClient(
		ctx,
		op.WithServiceAccountToken(serviceAccountToken),
		op.WithIntegrationInfo("personal-data-warehouse", version),
	)
	if err != nil {
		return nil, errors.New(redactError(err, serviceAccountToken))
	}
	return &sdkClient{client: client, token: serviceAccountToken}, nil
}

func (c *sdkClient) ListVaults(ctx context.Context) ([]Vault, error) {
	vaults, err := c.client.Vaults().List(ctx)
	if err != nil {
		return nil, errors.New(redactError(err, c.token))
	}
	out := make([]Vault, 0, len(vaults))
	for _, v := range vaults {
		out = append(out, Vault{
			ID:              v.ID,
			Title:           v.Title,
			Description:     v.Description,
			ActiveItemCount: v.ActiveItemCount,
		})
	}
	return out, nil
}

func (c *sdkClient) ListItems(ctx context.Context, vaultID string) ([]ItemOverview, error) {
	items, err := c.client.Items().List(ctx, vaultID)
	if err != nil {
		return nil, errors.New(redactError(err, c.token))
	}
	out := make([]ItemOverview, 0, len(items))
	for _, item := range items {
		if item.State == op.ItemStateArchived {
			continue
		}
		websites := make([]Website, 0, len(item.Websites))
		for _, w := range item.Websites {
			if strings.TrimSpace(w.URL) != "" {
				websites = append(websites, Website{URL: w.URL, Label: w.Label})
			}
		}
		out = append(out, ItemOverview{
			ID:        item.ID,
			VaultID:   item.VaultID,
			Title:     item.Title,
			Category:  string(item.Category),
			Websites:  websites,
			Tags:      append([]string(nil), item.Tags...),
			UpdatedAt: item.UpdatedAt,
		})
	}
	return out, nil
}

func (c *sdkClient) GetItem(ctx context.Context, vaultID, itemID string) (ItemCredential, error) {
	item, err := c.client.Items().Get(ctx, vaultID, itemID)
	if err != nil {
		return ItemCredential{}, errors.New(redactError(err, c.token))
	}
	return itemToCredential(item), nil
}

func itemToCredential(item op.Item) ItemCredential {
	sections := make(map[string]string, len(item.Sections))
	for _, s := range item.Sections {
		sections[s.ID] = s.Title
	}
	websites := make([]Website, 0, len(item.Websites))
	for _, w := range item.Websites {
		if strings.TrimSpace(w.URL) != "" {
			websites = append(websites, Website{URL: w.URL, Label: w.Label})
		}
	}
	cred := ItemCredential{
		ID:       item.ID,
		VaultID:  item.VaultID,
		Title:    item.Title,
		Category: string(item.Category),
		Notes:    item.Notes,
		Websites: websites,
		Tags:     append([]string(nil), item.Tags...),
	}
	for _, f := range item.Fields {
		sectionTitle := ""
		if f.SectionID != nil {
			sectionTitle = sections[*f.SectionID]
		}
		value := f.Value
		fieldType := string(f.FieldType)

		// For OTP fields, surface the live computed code rather than the raw
		// otpauth:// seed so the agent gets only a short-lived code.
		if f.FieldType == op.ItemFieldTypeTOTP {
			if f.Details != nil {
				if otp := f.Details.OTP(); otp != nil && otp.Code != nil && *otp.Code != "" {
					value = *otp.Code
					if cred.OTPCode == "" {
						cred.OTPCode = *otp.Code
					}
				} else {
					// Never leak the raw TOTP seed if code computation failed.
					value = ""
				}
			} else {
				value = ""
			}
			if value == "" {
				continue
			}
		}

		lowerID := strings.ToLower(strings.TrimSpace(f.ID))
		lowerTitle := strings.ToLower(strings.TrimSpace(f.Title))
		switch {
		case cred.Username == "" && (lowerID == "username" || lowerTitle == "username"):
			cred.Username = value
			continue
		case cred.Password == "" && (lowerID == "password" || lowerTitle == "password"):
			cred.Password = value
			continue
		case f.FieldType == op.ItemFieldTypeTOTP && cred.OTPCode == value:
			continue
		}
		if value != "" {
			cred.Fields = append(cred.Fields, CredentialField{
				ID:      f.ID,
				Title:   f.Title,
				Section: sectionTitle,
				Type:    fieldType,
				Value:   value,
			})
		}
	}
	return cred
}

const maxErrorLen = 240

// redactError strips any secret value and trims an upstream SDK error to a
// safe, bounded message suitable for UI status and logs.
func redactError(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	for _, s := range secrets {
		if s != "" {
			msg = strings.ReplaceAll(msg, s, "[REDACTED]")
		}
	}
	msg = strings.Join(strings.Fields(msg), " ")
	if len(msg) > maxErrorLen {
		msg = msg[:maxErrorLen] + "…"
	}
	if msg == "" {
		return "1Password request failed"
	}
	return msg
}
