package server

import (
	"strings"
	"testing"
)

func TestProseLabelledCredentials(t *testing.T) {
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
		}
		for _, tc := range unchanged {
			t.Run(tc.name, func(t *testing.T) {
				if got := redactCredentials(tc.input); got != tc.input {
					t.Fatalf("expected unchanged %q, got %q", tc.input, got)
				}
			})
		}
	})
}
