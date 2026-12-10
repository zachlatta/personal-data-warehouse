package feedshelf

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/leotaku/mobi/pdb"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feed"
)

func wordsHTML(n int, marker string) string {
	var b strings.Builder
	b.WriteString("<article><h2>Section</h2><p>")
	b.WriteString(marker)
	for i := 1; i < n; i++ {
		b.WriteString(" word")
	}
	b.WriteString("</p><img src=\"https://example.com/pic.jpg\" alt=\"pic\"/><p>End &amp; fin.<br>Next line.</p></article>")
	return b.String()
}

func TestSelectSkipsSeenShortAndFailedKeepsOrderAndCapsAtFive(t *testing.T) {
	seenAt := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	items := []feed.Item{
		{
			ItemID: "other:1", Source: "hn", Title: "Wrong source", URL: "https://example.com/other",
		},
		{
			ItemID: "picks:seen-resurfaced", Source: "picks", Title: "Seen Resurfaced", URL: "https://example.com/seen1",
			Resurfaced: true,
		},
		{
			ItemID: "picks:seen-impr", Source: "picks", Title: "Seen Impressions", URL: "https://example.com/seen2",
			Engagement: feed.Engagement{Impressions: 1, FirstSeenAt: &seenAt},
		},
		{
			ItemID: "picks:xpost", Source: "picks", Title: "An X post", URL: "https://x.com/user/status/1234567890",
		},
		{
			ItemID: "picks:video", Source: "picks", Title: "A YouTube video", URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		},
		{
			ItemID: "picks:1", Source: "picks", Title: "First Long Read", Site: "first.test", URL: "https://first.test/1",
			Metadata: map[string]any{"why": "Deep dive on compilers"},
		},
		{
			ItemID: "picks:short", Source: "picks", Title: "Too Short", Site: "short.test", URL: "https://short.test/1",
		},
		{
			ItemID: "picks:fail", Source: "picks", Title: "Broken Reader", Site: "fail.test", URL: "https://fail.test/1",
		},
		{
			ItemID: "picks:2", Source: "picks", Title: "Second Long Read", Site: "second.test", URL: "https://second.test/2",
			Metadata: map[string]any{"why": "Hardware teardown"},
		},
		{
			ItemID: "picks:3", Source: "picks", Title: "Third Long Read", Site: "third.test", URL: "https://third.test/3",
		},
		{
			ItemID: "picks:4", Source: "picks", Title: "Fourth Long Read", Site: "fourth.test", URL: "https://fourth.test/4",
		},
		{
			ItemID: "picks:5", Source: "picks", Title: "Fifth Long Read", Site: "fifth.test", URL: "https://fifth.test/5",
		},
		{
			ItemID: "picks:6", Source: "picks", Title: "Sixth Should Be Capped", Site: "sixth.test", URL: "https://sixth.test/6",
		},
	}

	fetched := []string{}
	fetcher := func(_ context.Context, rawURL string) (*feed.Article, error) {
		fetched = append(fetched, rawURL)
		switch rawURL {
		case "https://short.test/1":
			return &feed.Article{URL: rawURL, Title: "Too Short", Words: 599, HTML: wordsHTML(599, "short")}, nil
		case "https://fail.test/1":
			return nil, errors.New("422: no readable article")
		default:
			return &feed.Article{URL: rawURL, Title: "Fetched " + rawURL, Words: 900, HTML: wordsHTML(900, rawURL)}, nil
		}
	}

	selected, skipped := Select(context.Background(), items, fetcher, SelectOptions{
		Source:      "picks",
		MinWords:    600,
		MaxArticles: 5,
	})

	if len(selected) != 5 {
		t.Fatalf("selected %d articles, want 5 (skipped=%v)", len(selected), skipped)
	}
	wantIDs := []string{"picks:1", "picks:2", "picks:3", "picks:4", "picks:5"}
	for i, want := range wantIDs {
		if selected[i].Item.ItemID != want {
			t.Fatalf("selected[%d].ItemID = %q, want %q", i, selected[i].Item.ItemID, want)
		}
	}
	for _, u := range fetched {
		if strings.Contains(u, "seen") || strings.Contains(u, "other") || strings.Contains(u, "x.com") || strings.Contains(u, "youtube.com") || strings.Contains(u, "sixth") {
			t.Fatalf("unexpected fetch for %q", u)
		}
	}
}

// The shelf reads a card as an article by the same rule the phone and the push
// check use (feed.ReadsAsArticle), not a looser host list of its own.
func TestSelectUsesThePhonesArticleRule(t *testing.T) {
	items := []feed.Item{
		{ItemID: "picks:channel", Source: "picks", Title: "Channel page", URL: "https://www.youtube.com/@somechannel"},
		{ItemID: "picks:gif", Source: "picks", Title: "One gif", URL: "https://gif.test/post",
			Media: []feed.Media{{Type: "gif", URL: "https://gif.test/a.gif"}}},
		{ItemID: "picks:reel", Source: "picks", Title: "A reel", URL: "https://www.instagram.com/reel/AbCdEf123/"},
	}
	fetched := map[string]bool{}
	fetcher := func(_ context.Context, rawURL string) (*feed.Article, error) {
		fetched[rawURL] = true
		return &feed.Article{URL: rawURL, Words: 900, HTML: wordsHTML(900, rawURL)}, nil
	}
	selected, skipped := Select(context.Background(), items, fetcher, SelectOptions{Source: "picks", MinWords: 600, MaxArticles: 5})
	if len(selected) != 1 || selected[0].Item.ItemID != "picks:channel" {
		t.Fatalf("selected = %v, want only picks:channel (skipped=%v)", selected, skipped)
	}
	for _, s := range skipped {
		if s.Reason != "not_article" {
			t.Fatalf("skipped %s for %q, want not_article", s.ItemID, s.Reason)
		}
	}
	if len(fetched) != 1 {
		t.Fatalf("fetched %v, want only the channel page", fetched)
	}
}

func TestWriteAZW3ProducesValidContainerAndContentsListsFiveTitles(t *testing.T) {
	now := time.Date(2026, 12, 10, 18, 0, 0, 0, time.UTC)
	entries := make([]Entry, 5)
	for i := range entries {
		n := i + 1
		entries[i] = Entry{
			Item: feed.Item{
				ItemID: fmt.Sprintf("picks:https://example.com/%d", n),
				Source: "picks",
				Title:  fmt.Sprintf("Article Title %d & Notes", n),
				Site:   fmt.Sprintf("site%d.example", n),
				URL:    fmt.Sprintf("https://example.com/%d", n),
				Metadata: map[string]any{
					"why": fmt.Sprintf("Why line for article %d", n),
				},
			},
			Article: &feed.Article{
				URL:    fmt.Sprintf("https://example.com/%d", n),
				Title:  fmt.Sprintf("Article Title %d & Notes", n),
				Byline: fmt.Sprintf("Author %d", n),
				Site:   fmt.Sprintf("site%d.example", n),
				Words:  800 + n*100,
				HTML:   wordsHTML(800+n*100, fmt.Sprintf("UNIQUE_BODY_MARKER_%d", n)),
			},
		}
	}

	var buf bytes.Buffer
	title := DocumentTitle(now)
	if title != "Feed: Thu Dec 10" {
		t.Fatalf("title = %q, want %q", title, "Feed: Thu Dec 10")
	}
	if err := WriteAZW3(&buf, title, now, entries); err != nil {
		t.Fatalf("WriteAZW3: %v", err)
	}
	raw := buf.Bytes()
	if len(raw) < 128 {
		t.Fatalf("output too small: %d bytes", len(raw))
	}
	// Verify PalmDB BOOKMOBI magic at offset 60..68.
	if got := string(raw[60:68]); got != "BOOKMOBI" {
		t.Fatalf("PalmDB type/creator = %q, want BOOKMOBI", got)
	}

	// Parse PalmDB container with pdb.ReadDatabase.
	db, err := pdb.ReadDatabase(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("pdb.ReadDatabase: %v", err)
	}
	if len(db.Records) < 5 {
		t.Fatalf("too few PDB records: %d", len(db.Records))
	}

	// Verify Record 0 has MOBI header and extract TextRecordCount & TextLength.
	var rec0 bytes.Buffer
	if err := db.Records[0].Write(&rec0); err != nil {
		t.Fatalf("read record 0: %v", err)
	}
	r0 := rec0.Bytes()
	if len(r0) < 32 || string(r0[16:20]) != "MOBI" {
		t.Fatalf("record 0 missing MOBI magic")
	}
	textLen := binary.BigEndian.Uint32(r0[4:8])
	textRecordCount := int(binary.BigEndian.Uint16(r0[8:10]))
	if textRecordCount == 0 || textRecordCount >= len(db.Records) {
		t.Fatalf("invalid textRecordCount=%d (records=%d)", textRecordCount, len(db.Records))
	}

	// Reconstruct the KF8 text payload (each text record may have trailing multibyte/overlap data;
	// TextLength bytes of uncompressed text + CSS).
	var textBuf bytes.Buffer
	for i := 1; i <= textRecordCount; i++ {
		var rbuf bytes.Buffer
		if err := db.Records[i].Write(&rbuf); err != nil {
			t.Fatalf("read text record %d: %v", i, err)
		}
		b := rbuf.Bytes()
		// Strip KF8 trailing entry bytes if present (last byte holds trailing data size when extra flags set).
		if len(b) > 4096 {
			b = b[:4096]
		}
		textBuf.Write(b)
	}
	fullText := textBuf.String()
	if uint32(len(fullText)) > textLen {
		fullText = fullText[:textLen]
	}

	// Split out the KF8 chunks: each chunk in leotaku/mobi is a skeleton XHTML
	// document (ending with </html>) immediately followed by the chunk body
	// fragment that KF8 splices into <body aid="...">. The final chunk is
	// followed by the CSS flow.
	parts := strings.Split(fullText, `<?xml version="1.0" encoding="UTF-8"?>`)
	var bodies []string
	for i, p := range parts[1:] {
		head, rest, ok := strings.Cut(p, "</html>")
		if !ok {
			t.Fatalf("chunk %d missing </html>", i)
		}
		// Validate skeleton XML.
		skel := `<?xml version="1.0" encoding="UTF-8"?>` + head + "</html>"
		dec := xml.NewDecoder(strings.NewReader(skel))
		for {
			if _, err := dec.Token(); err == io.EOF {
				break
			} else if err != nil {
				t.Fatalf("chunk %d invalid skeleton XHTML: %v\n%s", i, err, skel)
			}
		}
		// Trim CSS flow appended after the last chunk body.
		if i == len(parts[1:])-1 {
			if cssIdx := strings.Index(rest, "body { font-family:"); cssIdx >= 0 {
				rest = rest[:cssIdx]
			}
		}
		// Validate chunk body as well-formed XHTML fragment.
		wrapped := "<body>" + rest + "</body>"
		dec = xml.NewDecoder(strings.NewReader(wrapped))
		for {
			if _, err := dec.Token(); err == io.EOF {
				break
			} else if err != nil {
				t.Fatalf("chunk %d invalid body XHTML: %v\n%s", i, err, wrapped)
			}
		}
		bodies = append(bodies, rest)
	}
	if len(bodies) != 6 {
		t.Fatalf("parsed %d KF8 chapter chunks, want 6 (1 contents + 5 articles)", len(bodies))
	}

	// Chapter 0 is the Contents page and must list all 5 titles, sites, word counts, and why lines.
	contents := bodies[0]
	for i := 1; i <= 5; i++ {
		for _, want := range []string{
			fmt.Sprintf("Article Title %d &amp; Notes", i),
			fmt.Sprintf("site%d.example", i),
			fmt.Sprintf("%d words", 800+i*100),
			fmt.Sprintf("Why line for article %d", i),
		} {
			if !strings.Contains(contents, want) {
				t.Fatalf("contents page missing %q:\n%s", want, contents)
			}
		}
	}

	// Chapters 1..5 hold each article's metadata and text, with <img> stripped.
	for i := 1; i <= 5; i++ {
		chap := bodies[i]
		for _, want := range []string{
			fmt.Sprintf("Article Title %d &amp; Notes", i),
			fmt.Sprintf("site%d.example", i),
			fmt.Sprintf("%d words", 800+i*100),
			fmt.Sprintf("Why line for article %d", i),
			fmt.Sprintf("UNIQUE_BODY_MARKER_%d", i),
		} {
			if !strings.Contains(chap, want) {
				t.Fatalf("chapter %d missing %q", i, want)
			}
		}
		if strings.Contains(chap, "<img") {
			t.Fatalf("chapter %d still contains <img> tag", i)
		}
	}
}

func TestPruneKeepsSevenNewestShelfDocsAndPreservesOtherFiles(t *testing.T) {
	dir := t.TempDir()
	// Create 10 shelf docs + sidecars for oldest, plus unrelated books.
	dates := []string{
		"2026-12-01", "2026-12-02", "2026-12-03", "2026-12-04", "2026-12-05",
		"2026-12-06", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10",
	}
	for _, d := range dates {
		name := ShelfFilename(mustDate(t, d))
		if err := os.WriteFile(filepath.Join(dir, name), []byte("book"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, strings.TrimSuffix(name, ".azw3")+".sdr"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	otherFiles := []string{"Dune.azw3", "Notes.pdf", "pdw-feed-shelf-custom.azw3", "other.mobi"}
	for _, name := range otherFiles {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("keep"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	removed, err := Prune(dir, 7)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if len(removed) != 3 {
		t.Fatalf("removed %d files (%v), want 3", len(removed), removed)
	}
	// Oldest 3 (Dec 01, 02, 03) and their .sdr dirs should be gone.
	for _, d := range dates[:3] {
		name := ShelfFilename(mustDate(t, d))
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("%s should have been deleted", name)
		}
		if _, err := os.Stat(filepath.Join(dir, strings.TrimSuffix(name, ".azw3")+".sdr")); !os.IsNotExist(err) {
			t.Fatalf("%s.sdr should have been deleted", name)
		}
	}
	// Newest 7 (Dec 04..10) should remain.
	for _, d := range dates[3:] {
		name := ShelfFilename(mustDate(t, d))
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("%s should have been kept: %v", name, err)
		}
	}
	// Unrelated files must remain untouched.
	for _, name := range otherFiles {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("non-shelf file %s should have been kept: %v", name, err)
		}
	}
}

func TestBuildShelfEventPayloadAndDoesNotMarkSeen(t *testing.T) {
	now := time.Date(2026, 12, 10, 18, 0, 0, 0, time.UTC)
	ids := []string{"picks:https://a.test/1", "picks:https://b.test/2"}
	ev := BuildShelfEvent(now, "pdw-feed-shelf-2026-12-10.azw3", "Feed: Thu Dec 10", ids)
	if ev.Type != "ui" {
		t.Fatalf("ev.Type = %q, want ui", ev.Type)
	}
	if ev.ItemID != "" {
		t.Fatalf("ev.ItemID = %q, want empty (cardless ui event must not mark cards seen)", ev.ItemID)
	}
	if ev.Metadata["action"] != "kindle_shelf" {
		t.Fatalf("action = %v, want kindle_shelf", ev.Metadata["action"])
	}
	if ev.Metadata["document"] != "pdw-feed-shelf-2026-12-10.azw3" {
		t.Fatalf("document = %v", ev.Metadata["document"])
	}
	gotIDs, ok := ev.Metadata["item_ids"].([]string)
	if !ok || len(gotIDs) != 2 || gotIDs[0] != ids[0] || gotIDs[1] != ids[1] {
		t.Fatalf("item_ids = %#v, want %#v", ev.Metadata["item_ids"], ids)
	}
	if err := feed.ValidateEvent(&ev, now); err != nil {
		t.Fatalf("ValidateEvent: %v", err)
	}
}

func TestEveningUTCFormatsAsPreviousDayInNewYork(t *testing.T) {
	loc, err := LoadLocation("")
	if err != nil {
		t.Fatalf("LoadLocation default: %v", err)
	}
	utcEvening := time.Date(2026, 12, 11, 1, 0, 0, 0, time.UTC) // 8pm EST on Thu Dec 10
	local := utcEvening.In(loc)
	if got := DocumentTitle(local); got != "Feed: Thu Dec 10" {
		t.Fatalf("DocumentTitle(%s) = %q, want %q", utcEvening, got, "Feed: Thu Dec 10")
	}
	if got := ShelfFilename(local); got != "pdw-feed-shelf-2026-12-10.azw3" {
		t.Fatalf("ShelfFilename(%s) = %q, want %q", utcEvening, got, "pdw-feed-shelf-2026-12-10.azw3")
	}
}

func mustDate(t *testing.T, s string) time.Time {
	t.Helper()
	d, err := time.Parse("2006-01-02", s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
