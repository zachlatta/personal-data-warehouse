package muse

import (
	"encoding/json"
	"io/fs"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// When a run finds no transcripts, it also publishes what the Muse home holds,
// as one generated base_muse.files record. The failed run's error has room for
// three file layouts; this has room for all of them, so the warehouse can say
// whether session data moved to another directory, extension or database. It is
// names, sizes and times only: no file is opened, nothing outside the home is
// looked at, links are not followed, and anything named like a credential is
// counted without its name.

// InventoryPath is where the inventory lives in base_muse.files.path.
const InventoryPath = GeneratedDir + "/home-inventory.json"

// InventoryFormat names the layout for readers.
const InventoryFormat = "pdw.muse.home_inventory.v1"

// inventoryMaxLayouts keeps the record far below the inline text cap. Layouts
// written most recently come first, so a live session store is never cut.
const inventoryMaxLayouts = 2000

// inventorySkippedDirs are left out whole, beside layoutSkippedDirs: Meta's
// static files and this uploader's own state.
var inventorySkippedDirs = map[string]bool{"docs": true, "assets": true, ".local/state/pdw": true}

// credentialNameRe errs towards withholding. It leaves "session" alone: that is
// what the inventory is for.
var credentialNameRe = regexp.MustCompile(`(?i)` + strings.Join([]string{
	`secret|credential|creds|token|passw|passphrase|vault|cookie|keychain|keyring|keystore|wallet|bearer|jwt`,
	`oauth|authori[sz]|authenticat|(^|[^a-z])auth([^a-z]|$)`,
	`(api|private|access|ssh|signing|encryption|host)[-_.]?keys?|(^|[^a-z])keys?(\.|$)|known_hosts`,
	`id_(rsa|dsa|ecdsa|ed25519)|service[-_.]?account|kubeconfig|rclone`,
	`(^|[^a-z])(logins?([^a-z]|$)|hosts\.ya?ml$)|^\.(bash|zsh|sh|python|node_repl|psql|mysql|sqlite)_history`,
	`\.(pem|crt|cer|key|p8|p12|pfx|jks|ppk|asc|gpg|kdbx|keytab|env)$`,
	`^[._](env|netrc|npmrc|yarnrc|pypirc|pgpass|my\.cnf|boto|s3cfg|terraformrc|aws|azure|gcloud|kube|docker|gnupg|ssh|git-credentials)`,
}, "|"))

type inventoryLayout struct {
	// Layout is the path with its ids and numbers replaced.
	Layout   string    `json:"layout"`
	Files    int       `json:"files"`
	Bytes    int64     `json:"bytes"`
	Largest  int64     `json:"largest_bytes"`
	NewestAt time.Time `json:"newest_modified_at"`
}

type homeInventory struct {
	Format  string            `json:"format"`
	Layouts []inventoryLayout `json:"layouts"`
	// LayoutsOmitted were older than every layout listed.
	LayoutsOmitted int `json:"layouts_omitted"`
	// WithheldNames counts entries named like a credential.
	WithheldNames int `json:"withheld_names"`
	// Unreadable are directories this user cannot list.
	Unreadable []string `json:"unreadable_directories"`
}

func homeInventoryFile(home string) (GeneratedFile, error) {
	inventory := homeInventory{Format: InventoryFormat, Layouts: []inventoryLayout{}, Unreadable: []string{}}
	layouts := map[string]*inventoryLayout{}
	unreadable := map[string]bool{}
	_ = filepath.WalkDir(home, func(path string, d fs.DirEntry, err error) error {
		rel, relErr := filepath.Rel(home, path)
		if relErr != nil || (path == home && err == nil) {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if err != nil {
			unreadable[layoutShape(rel)] = true
			return nil
		}
		if d.IsDir() && (inventorySkippedDirs[rel] || layoutSkippedDirs[rel] || skippedDirs[rel] || skippedAnywhere[d.Name()]) {
			return filepath.SkipDir
		}
		if credentialNameRe.MatchString(d.Name()) {
			inventory.WithheldNames++
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		shape := layoutShape(rel)
		if !info.Mode().IsRegular() {
			shape += " (" + info.Mode().Type().String() + ")"
		}
		layout := layouts[shape]
		if layout == nil {
			layout = &inventoryLayout{Layout: shape}
			layouts[shape] = layout
		}
		layout.Files++
		layout.Bytes += info.Size()
		layout.Largest = max(layout.Largest, info.Size())
		if at := info.ModTime().UTC(); at.After(layout.NewestAt) {
			layout.NewestAt = at
		}
		return nil
	})
	for _, layout := range layouts {
		inventory.Layouts = append(inventory.Layouts, *layout)
	}
	sort.Slice(inventory.Layouts, func(i, j int) bool {
		a, b := inventory.Layouts[i], inventory.Layouts[j]
		if !a.NewestAt.Equal(b.NewestAt) {
			return a.NewestAt.After(b.NewestAt)
		}
		return a.Layout < b.Layout
	})
	if extra := len(inventory.Layouts) - inventoryMaxLayouts; extra > 0 {
		inventory.Layouts, inventory.LayoutsOmitted = inventory.Layouts[:inventoryMaxLayouts], extra
	}
	for shape := range unreadable {
		inventory.Unreadable = append(inventory.Unreadable, shape)
	}
	sort.Strings(inventory.Unreadable)
	content, err := json.Marshal(inventory)
	if err != nil {
		return GeneratedFile{}, err
	}
	return GeneratedFile{Path: InventoryPath, MimeType: "application/json", Content: content}, nil
}
