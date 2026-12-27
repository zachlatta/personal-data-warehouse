package redaction

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/onepassword"
)

func TestProseLabelledCredentials(t *testing.T) {
	t.Parallel()
	// Assemble synthetic secrets at test time so no token-shaped literal sits
	// verbatim in the test source.
	key43 := strings.Join([]string{"Ab3dEf7890Gh12", "Ij34Kl56Mn78Op", "90Qr12St34Uv56W"}, "")
	if len(key43) != 43 {
		t.Fatalf("expected 43-char synthetic key, got %d", len(key43))
	}
	key32 := strings.Join([]string{"Xy9aBc12De34Fg56", "Hi78Jk90Lm12No34"}, "")
	if len(key32) != 32 {
		t.Fatalf("expected 32-char synthetic key, got %d", len(key32))
	}
	key24 := strings.Join([]string{"Zk12Mn34Op56", "Qr78St90Uv12"}, "")
	if len(key24) != 24 {
		t.Fatalf("expected 24-char synthetic key, got %d", len(key24))
	}
	hex32 := strings.Join([]string{"a1b2c3d4e5f60718", "293a4b5c6d7e8f90"}, "")
	sha40 := strings.Join([]string{"0123456789abcdef0123", "456789abcdef01234567"}, "")
	sha64 := strings.Join([]string{"0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210"}, "")

	t.Run("masks prose-labelled secrets", func(t *testing.T) {
		cases := []struct {
			name   string
			input  string
			secret string
		}{
			{
				name:   "production api key to use (43 chars)",
				input:  "add a source with this production api key to use " + key43,
				secret: key43,
			},
			{
				name:   "the api key is (32 chars)",
				input:  "the api key is " + key32,
				secret: key32,
			},
			{
				name:   "access key for prod (24 chars)",
				input:  "here is the access key for prod " + key24 + ".",
				secret: key24,
			},
			{
				name:   "quoted token here",
				input:  "use this secret token here `" + key32 + "` for testing",
				secret: key32,
			},
			{
				name:   "32-char hex api secret key",
				input:  "API secret key - " + hex32 + " for webhook",
				secret: hex32,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := redactCredentials(tc.input)
				want := strings.Replace(tc.input, tc.secret, credentialMarker("labelled", tc.secret), 1)
				if got != want {
					t.Fatalf("got %q, want %q", got, want)
				}
				if redactCredentials(got) != got {
					t.Fatalf("masking is not idempotent: %q", got)
				}
			})
		}
	})

	t.Run("preserves non-secret prose and lookalikes", func(t *testing.T) {
		unchanged := []struct {
			name  string
			input string
		}{
			{"short hex commit sha", "api key commit 1a2b3c4d"},
			{"bare short commit sha", "commit 1a2b3c4d"},
			{"uuid after api key", "the api key is 550e8400-e29b-41d4-a716-446655440000"},
			{"max tokens counter", "max tokens 4096"},
			{"next token short", "next token abc"},
			{"next token long", "next token " + key32},
			{"page token long", "page token is " + key32},
			{"csrf token long", "csrf token to use " + key32},
			{"url after api key", "the api key is at https://example.test/keys/" + key32},
			{"file path after api key", "the api key is in /etc/secrets/" + key32},
			{"ordinary prose after api key", "api key rotation is overdue"},
			{"ordinary long word without digits", "the api key is supercalifragilisticexpialidocious"},
			{"more than 6 words away", "the api key is stored in a safe vault over there " + key32},
			{"across sentence boundary", "rotate the api key. Then inspect " + key32},
			{"40-char git commit sha", "the api key commit " + sha40 + " was reverted"},
			{"64-char sha256 digest", "password verified SHA-256 " + sha64 + " ok"},
			{"hyphenated branch slug", "account token breaks on branch `wf-factory-task-repo-project-a1b2c3d4e5f6`."},
			{"docker container name", "secret on app-web (`app-web-8555c9d2e1f4a3b6c7d8`)"},
			{"coolify 24-char app id", "api key on Coolify app a1b2c3d4e5f6g7h8i9j0k1l2 (literal)"},
			{"request id", "secret dry_req_id req_24d8eec91e145caa0123456789abcdef"},
			{"pdw call snake_case tool name", "stored secret via stdin (`pdw call mcp_server__tool_read_item_v2 --data @-`)"},
			{"across newline boundary", "rotate the api key\n" + key43},
			{"all-caps env var label", "MY_SERVICE_API_KEY and " + key32},
			{"compound word label 1Password", "store it in 1Password and use " + key32},
			{"hyphen-prefixed label", "generic-api-key " + key32},
		}
		for _, tc := range unchanged {
			t.Run(tc.name, func(t *testing.T) {
				if got := redactCredentials(tc.input); got != tc.input {
					t.Fatalf("expected unchanged %q, got %q", tc.input, got)
				}
			})
		}
	})

	t.Run("idempotent when two secret-shaped tokens follow a prose label", func(t *testing.T) {
		cases := []struct {
			name  string
			input string
		}{
			{"adjacent tokens", "the api key is " + key32 + " " + key43},
			{"separated by filler word", "api key " + key32 + " is " + key43},
			{"quoted marker before second token", "use this secret token `" + key32 + "` and `" + key24 + "`"},
			{"wrapped marker before second token", "API secret key - \"" + hex32 + "\" / " + key32},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				pass1 := redactCredentials(tc.input)
				if pass1 == tc.input {
					t.Fatalf("expected first pass to redact %q", tc.input)
				}
				pass2 := redactCredentials(pass1)
				if pass2 != pass1 {
					t.Fatalf("not idempotent:\npass1: %q\npass2: %q", pass1, pass2)
				}
				if n := credentialCount(pass1); n != 0 {
					t.Fatalf("expected credentialCount(pass1) == 0, got %d for %q", n, pass1)
				}
			})
		}
	})
}

func TestOnePasswordGetCredentialOutputIsFullyRedacted(t *testing.T) {
	t.Parallel()
	delivered, err := onepassword.DeliverCredential(onepassword.ItemCredential{
		ID:         "item-portal",
		VaultID:    "vault-personal",
		VaultTitle: "Personal",
		Title:      "Example Portal",
		Category:   "LOGIN",
		Username:   "user@example.com",
		Password:   "correct horse battery staple",
		OTPCode:    "123456",
		Notes:      "Recovery PIN: 9876\nBackup code: abcd-efgh",
		Websites:   []onepassword.Website{{URL: "https://portal.example.com"}},
		Fields: []onepassword.CredentialField{
			{ID: "sec1", Title: "Security answer", Type: "CONCEALED", Value: "Fluffy"},
		},
	})
	if err != nil {
		t.Fatalf("DeliverCredential: %v", err)
	}
	out := onepassword.GetCredentialOutput{
		RequestID:  "req-123",
		Status:     "retrieved",
		Connection: "personal",
		Credential: delivered,
	}
	compact, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal compact: %v", err)
	}
	pretty, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatalf("marshal pretty: %v", err)
	}
	wrapped, err := json.Marshal(map[string]any{
		"role":    "tool",
		"content": string(pretty),
	})
	if err != nil {
		t.Fatalf("marshal wrapped: %v", err)
	}

	secrets := []string{
		delivered.CredentialSecret,
		"correct horse battery staple",
		"123456",
		"9876",
		"abcd-efgh",
		"Fluffy",
	}
	preserved := []string{
		"user@example.com",
		"Example Portal",
		"vault-personal",
		"https://portal.example.com",
	}

	for name, raw := range map[string]string{
		"compact": string(compact),
		"pretty":  string(pretty),
		"wrapped": string(wrapped),
	} {
		t.Run(name, func(t *testing.T) {
			redacted := redactCredentials(raw)
			if !strings.Contains(redacted, "[REDACTED:secret:") {
				t.Fatalf("expected secret redaction marker in %s", redacted)
			}
			for _, secret := range secrets {
				if strings.Contains(redacted, secret) {
					t.Fatalf("secret %q survived redaction in %s", secret, redacted)
				}
			}
			for _, keep := range preserved {
				if !strings.Contains(redacted, keep) {
					t.Fatalf("non-secret metadata %q was unexpectedly lost in %s", keep, redacted)
				}
			}
		})
	}
}

func TestContainsSecretMatchesWhatIsRedacted(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]bool{
		"Changed the delivery date to 2030-02-03 for $35": false,
		"paid with 4111 1111 1111 1111":                   true,
		"used ghp_" + strings.Repeat("a1B2", 9):           true,
	} {
		if got := ContainsSecret(text); got != want {
			t.Errorf("ContainsSecret(%q) = %v, want %v", text, got, want)
		}
	}
}
