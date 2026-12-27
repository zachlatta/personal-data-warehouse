package muse

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

func TestHomeInventoryNamesLayoutsAndNeverCredentialsOrContent(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	outside := t.TempDir()
	write(t, outside, "elsewhere.db", []byte("x"))
	write(t, home, ".store/sessions/"+missingSessionID+".db", []byte("private words"))
	write(t, home, ".store/sessions/9a000000-0000-4000-8000-000000000002.db", []byte("more"))
	for _, secret := range []string{
		".ssh/id_rsa", ".config/pdw/config.json", ".env", ".aws/config", ".store/auth_token.json",
		"config/service.pem", "workspace/.hatch-browser/Cookies", ".store/vault/items.db",
	} {
		write(t, home, secret, []byte("hunter2"))
	}
	if err := os.Symlink(outside, filepath.Join(home, "link")); err != nil {
		t.Fatal(err)
	}
	file, err := homeInventoryFile(home)
	if err != nil {
		t.Fatal(err)
	}
	var got homeInventory
	if err := json.Unmarshal(file.Content, &got); err != nil {
		t.Fatal(err)
	}
	byLayout := map[string]inventoryLayout{}
	for _, layout := range got.Layouts {
		byLayout[layout.Layout] = layout
	}
	moved := byLayout[".store/sessions/<id>.db"]
	if len(byLayout) != 2 || moved.Files != 2 || moved.Bytes != 17 || moved.Largest != 13 || moved.NewestAt.IsZero() {
		t.Fatalf("layouts = %+v", got.Layouts)
	}
	if got.WithheldNames != 5 {
		t.Fatalf("withheld = %d, want 5", got.WithheldNames)
	}
	for _, leak := range []string{"private words", "hunter2", "token", "elsewhere", outside, home, missingSessionID, "pem", ".ssh"} {
		if strings.Contains(string(file.Content), leak) {
			t.Fatalf("inventory leaks %q: %s", leak, file.Content)
		}
	}
}

func TestCredentialNamesAreWithheldAndSessionNamesAreNot(t *testing.T) {
	t.Parallel()
	for _, name := range []string{
		"auth.json", "auth-profiles.json", "claude_auth.db", "id_dsa", "id_ed25519.pub", ".pypirc", "service-account.json",
		"service_account_prod.json", "authorized_keys", "known_hosts", "credentials", "creds.yml", "gcp-key.json", "keys.db",
		"signing.p8", "prod.env", ".env.local", "_netrc", ".yarnrc.yml", ".s3cfg", ".boto", "vault.kdbx", "kubeconfig", "rclone.conf",
		"access_key.txt", "client_secret.json", "refresh-token", "login.keytab", "Cookies", ".git-credentials",
		"hosts.yml", "login.json", ".bash_history", "cert.crt",
	} {
		if !credentialNameRe.MatchString(name) {
			t.Errorf("%q would be published", name)
		}
	}
	for _, name := range []string{
		"sessions.db", "session.jsonl", "agents.sqlite", "transcripts", "authors.md", "keyboard.json", "hatch.db-wal", "monkey.png", "chat.parquet",
	} {
		if credentialNameRe.MatchString(name) {
			t.Errorf("%q would be withheld", name)
		}
	}
}

func TestInventoryIsPublishedOnlyWhileTranscriptsAreMissing(t *testing.T) {
	t.Parallel()
	home := museHome(t)
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	run := func(want int) map[string]bool {
		t.Helper()
		before := len(app.Calls())
		if code, last := runMuseLastLine(t, []string{"--home", home}, home, cfg); code != want {
			t.Fatalf("code=%d last=%q, want %d", code, last, want)
		}
		return shippedFiles(app, before)
	}
	if _, sent := run(0)[InventoryPath]; sent {
		t.Fatal("inventory sent while transcripts are there")
	}
	rename(t, filepath.Join(home, "agents"), filepath.Join(home, ".store"))
	if deleted, sent := run(common.ExitFailure)[InventoryPath]; !sent || deleted {
		t.Fatal("inventory not sent when transcripts vanished")
	}
	rename(t, filepath.Join(home, ".store"), filepath.Join(home, "agents"))
	if deleted, sent := run(0)[InventoryPath]; !sent || !deleted {
		t.Fatal("inventory not withdrawn once transcripts are back")
	}
}
