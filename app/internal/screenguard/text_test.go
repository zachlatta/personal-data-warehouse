package screenguard

import (
	"bytes"
	"compress/gzip"
	"image"
	"slices"
	"strings"
	"testing"
)

// Every value in this file is invented.

// column lays lines out as one column of a phone screen, top to bottom.
func column(lines ...string) []Segment {
	var out []Segment
	for i, line := range lines {
		out = append(out, Segment{Text: line, Box: image.Rect(40, 100+i*70, 40+18*len(line), 140+i*70)})
	}
	return out
}

func unplaced(lines ...string) []Segment {
	var out []Segment
	for _, line := range lines {
		out = append(out, Segment{Text: line})
	}
	return out
}

func TestScanFindsPasswords(t *testing.T) {
	t.Parallel()
	for name, segments := range map[string][]Segment{
		"beside its label":               column("Wi-Fi network: ExampleGuest", "Password: maple-otter-42"),
		"one plain word after a colon":   column("Password: marigoldtree"),
		"after 'is'":                     column("The password is Tr0ub4dor today"),
		"with no colon":                  column("login admin password plum7orchard"),
		"in the field below its label":   column("Example Portal", "Password", "plum7!Orchard", "Sign in"),
		"below, with a copy button":      column("Password", "plum7!Orchard Copy"),
		"below, with no positions":       unplaced("Username", "user@example.com", "Password", "plum7!Orchard"),
		"a temporary passcode":           column("Your passcode: 48Qzt9"),
		"beside a join link":             column("https://example.zoom.us/j/48291537604?pwd=aB3dE6gH9jK2", "Password: plum7Orchard"),
		"in any other link":              column("https://example.test/login?pwd=plum7Orchard9"),
		"three hyphenated words":         column("Wi-Fi password", "otter-maple-canoe"),
		"in a URL's credentials":         column("postgres://worker:plum7orchard9@db.internal.test/app"),
		"in a field marked secure":       {{Text: "plum7orchard", Secure: true}},
		"label misread with a space":     column("Pass word: plum7orchard"),
		"to the right, across the table": {{Text: "Password", Box: image.Rect(40, 100, 200, 140)}, {Text: "plum7!Orchard", Box: image.Rect(700, 102, 960, 141)}},
	} {
		if got := Scan(segments); !slices.Contains(got, Password) {
			t.Errorf("%s: kinds = %v, want a password", name, got)
		}
	}
}

func TestScanFindsTokens(t *testing.T) {
	t.Parallel()
	github := "ghp_" + strings.Repeat("aB3dE6gH9j", 4)
	for name, segments := range map[string][]Segment{
		"a known format":           column("export GH=" + github),
		"a labelled value":         column("API key: 9f8e7d6c5b4a39281706abcdef"),
		"in the field below":       column("Secret key", "Zx9mQ2pL7vK4tR8wN3bC6yH1"),
		"in a link that signs in":  column("https://app.example.test/open?token=Zx9mQ2pL7vK4"),
		"a bearer header":          column("Authorization: Bearer Zx9mQ2pL7vK4tR8wN3bC6yH1"),
		"beside its label, no box": unplaced("Access token", "Zx9mQ2pL7vK4tR8wN3bC6yH1"),
	} {
		if got := Scan(segments); !slices.Contains(got, Token) {
			t.Errorf("%s: kinds = %v, want a token", name, got)
		}
	}
}

func TestScanFindsLoginCodes(t *testing.T) {
	t.Parallel()
	for name, segments := range map[string][]Segment{
		"in one sentence":          column("Your verification code is 482915. Do not share it."),
		"after a colon":            column("Your Example code: 482915"),
		"before the words":         column("482915 is your Example login code"),
		"grouped":                  column("Use the code 482 915 to sign in"),
		"prefixed":                 column("G-482915 is your verification code"),
		"alone, below":             column("Enter this code to sign in", "482915", "Expires in 10 minutes"),
		"far below, large":         {{Text: "Your sign-in code", Box: image.Rect(60, 400, 420, 440)}, {Text: "482915", Box: image.Rect(60, 560, 520, 680)}},
		"one box per digit":        column("Enter your verification code", "4", "8", "2", "9", "1", "5")[:1:1],
		"letters and digits":       column("Your login code is: K7Q2-9XWD"),
		"with no positions":        unplaced("One-time code", "482915"),
		"wrapped to the next line": column("Your Example verification code is", "482915. This code expires soon."),
		"an authenticator's list":  column("Example Authenticator", "Example (user@example.com)", "482 915"),
	} {
		if name == "one box per digit" {
			for i, digit := range strings.Split("482915", "") {
				segments = append(segments, Segment{Text: digit, Box: image.Rect(60+i*90, 180, 90+i*90, 220)})
			}
		}
		if got := Scan(segments); !slices.Contains(got, LoginCode) {
			t.Errorf("%s: kinds = %v, want a login code", name, got)
		}
	}
}

func TestScanFindsPrivateWindows(t *testing.T) {
	t.Parallel()
	for _, line := range []string{"You've gone Incognito", "You’ve gone Incognito", "New Incognito Tab", "Example Domain - Example Browser (Incognito)", "InPrivate browsing"} {
		if got := Scan(column(line)); !slices.Equal(got, []Kind{PrivateBrowsing}) {
			t.Errorf("%q: kinds = %v", line, got)
		}
	}
}

// A screen about passwords is not a screen that shows one.
func TestScanLeavesOrdinaryScreensAlone(t *testing.T) {
	t.Parallel()
	for name, segments := range map[string][]Segment{
		"nothing":                      nil,
		"a sign-in form":               column("Sign in to Example", "Email", "user@example.com", "Password", "Forgot password?", "Continue"),
		"a masked field":               column("Password", "••••••••••", "Show"),
		"a mask read as text":          column("Password", "eeeeeeeeee"),
		"a rule":                       column("Password: required", "Password is incorrect", "Password must have 8 characters"),
		"prose":                        column("How to choose a password manager in 2026", "Your password was changed on 12/03/2026"),
		"code":                         column("password = os.environ[\"DB_PASSWORD\"]", "password: str", "token = self.token", "def login(password: string)"),
		"a placeholder":                column("PASSWORD=<your password>", "API_KEY=changeme", "token: [REDACTED:token:abc123]"),
		"an account's address":         column("Password", "user@example.com"),
		"a mail link after password":   column("Password", "mailto:user@example.com"),
		"an id after password":         column("Password", "7b1e4c2a-90d3-4f5e-8a61-2c3d4e5f6a7b"),
		"an id cut short":              column("Password", "7b1e4c2a-90d3"),
		"a branch after a token label": column("Rename the token", "release-notes-for-the-example-portal-2026", "Secret", "release-notes-example-portal-7b1e4c2a90d3"),
		"a channel after password":     column("Example app password (user@example.com)", "#general"),
		"an empty field's hint":        {{Text: "Enter your password", Secure: true}},
		"a number far from the words":  column("The old login code is gone and the test server moved with it" + strings.Repeat(", and the rest of the plan stays as it was", 3) + ", as ticket 482915 says"),
		"a link after password":        column("Reset your password:", "https://example.com/reset"),
		"a commit":                     column("token cache fixed in 3f2a9c81d4e5b6a7980123456789abcdef012345"),
		"a masked secure field":        {{Text: "••••••••", Secure: true}},
		"an empty secure field":        {{Text: "", Secure: true}},
		"a field the capture masked":   {{Text: "[redacted: secure field]", Secure: true}},
		"a video call's join link":     column("https://example.zoom.us/j/48291537604?pwd=aB3dE6gH9jK2mN5pQ8rS1tU4", "48291537604?pwd=aB3dE6gH9jK2mN5pQ8rS1tU4", "pwd=aB3dE6gH9jK2mN5pQ8rS1tU4vW7x.1"),
		"a promotion":                  column("Use code SAVE2026 at checkout", "Promo code: SPRING25"),
		"a zip code":                   column("Zip code", "12345"),
		"a year by a code word":        column("Security code", "2026"),
		"a card's own label":           column("Security code", "CVV"),
		"a phone's last digits":        column("Enter the code we sent to the number ending in 4821"),
		"an order":                     column("Your order 4829153 has shipped", "Tracking code: 92748999"),
		"an error":                     column("Process finished with exit code 1", "Error code: 50043"),
		"prose about a private window": column("Screen captures skip Incognito windows", "Open an incognito window to test this"),
		"a clock and a price":          column("Your code review is ready", "12:45", "$1,250"),
		"a dashed tax id":              column("Taxpayer Identification Number", "512"+"-34-"+"5678"),
		"a wide-gap tax id":            column("SSN", "512"+strings.Repeat(" ", 24)+"34"+strings.Repeat(" ", 24)+"5678"),
		"a 1password share link":       column("Shared item", "https://share.1password.com/s#"+"fakeSHARE0fake_"+"Share1FAKEsh2Fake-Sha3Xy"),
	} {
		if got := Scan(segments); len(got) > 0 {
			t.Errorf("%s: kinds = %v, want none", name, got)
		}
	}
}

func gzipped(t *testing.T, text string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write([]byte(text)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestScanTreeReadsEveryDevicesTree(t *testing.T) {
	t.Parallel()
	android := func(field string) string {
		return `<?xml version='1.0' encoding='UTF-8' standalone='yes' ?><hierarchy rotation="0">` +
			`<node text="" bounds="[0,0][1080,2410]"><node text="Password" bounds="[60,800][300,850]"/>` + field + `</node></hierarchy>`
	}
	mac := func(role, value string) string {
		return `{"displays":[[0,0,1440,900]],"apps":[{"name":"Example","windows":[{"role":"AXWindow","children":[` +
			`{"role":"AXStaticText","value":"Password","frame":[100,200,80,20]},` +
			`{"role":"` + role + `","value":"` + value + `","frame":[100,226,300,28]}]}]}]}`
	}
	for name, tc := range map[string]struct {
		tree []byte
		want []Kind
	}{
		"the phone, a revealed password":     {gzipped(t, android(`<node text="plum7!Orchard" password="false" bounds="[60,870][900,960]"/>`)), []Kind{Password}},
		"the phone, a secure field in clear": {gzipped(t, android(`<node text="plumorchard" password="true" bounds="[60,1870][900,1960]"/>`)), []Kind{Password}},
		"the phone, a masked password":       {gzipped(t, android(`<node text="••••••••" password="true" bounds="[60,870][900,960]"/>`)), nil},
		"the Mac, a revealed password":       {gzipped(t, mac("AXTextField", "plum7!Orchard")), []Kind{Password}},
		"the Mac, a masked password":         {gzipped(t, mac("AXSecureTextField", "••••••••")), nil},
		"the iPhone, plain JSON":             {[]byte(`[{"caption":"Your verification code is 482915"}]`), []Kind{LoginCode}},
		"the Mac, a window's own strings": {gzipped(t, `{"apps":[{"name":"Example","windows":[{"role":"AXWindow","identifier":"window-48291537","title":"build-4829153","frame":[0,0,1440,900],"children":[`+
			`{"role":"AXStaticText","value":"Forgot password","frame":[100,200,120,20]},{"role":"AXStaticText","value":"Your sign-in code","frame":[100,300,120,20]}]}]}]}`), nil},
		"an empty tree":    {nil, nil},
		"a tree cut short": {gzipped(t, mac("AXTextField", "x"))[:40], []Kind{Unreadable}},
		"not a tree":       {[]byte("tree"), []Kind{Unreadable}},
	} {
		if got := ScanTree(tc.tree); !slices.Equal(got, tc.want) {
			t.Errorf("%s: kinds = %v, want %v", name, got, tc.want)
		}
	}
}
