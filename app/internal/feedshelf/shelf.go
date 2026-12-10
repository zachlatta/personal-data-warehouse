// Package feedshelf builds a daily Kindle-ready AZW3 document from the Feed's
// top unseen long-read cards, prunes older shelf documents, and emits a
// cardless feed UI event without marking cards seen.
package feedshelf

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
	_ "time/tzdata"

	"github.com/leotaku/mobi"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feed"
	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
	"golang.org/x/text/language"
)

const (
	DefaultSource      = "picks"
	DefaultMinWords    = 600
	DefaultMaxArticles = 5
	DefaultKeepDocs    = 7
	DefaultDevice      = "kindle"
	DefaultDir         = "/mnt/us/documents"
	DefaultTimezone    = "America/New_York"

	shelfFilePrefix = "pdw-feed-shelf-"
	shelfFileExt    = ".azw3"
)

var shelfFileRe = regexp.MustCompile(`^pdw-feed-shelf-\d{4}-\d{2}-\d{2}\.azw3$`)

// ArticleFetcher fetches one URL's readable article (typically GET /api/feed/article).
type ArticleFetcher func(ctx context.Context, rawURL string) (*feed.Article, error)

// SelectOptions controls which feed cards are included on the shelf.
type SelectOptions struct {
	Source      string
	MinWords    int
	MaxArticles int
}

// Entry is one selected card paired with its fetched readable article.
type Entry struct {
	Item    feed.Item
	Article *feed.Article
}

// Skipped records why a candidate card was left off the shelf.
type Skipped struct {
	ItemID string `json:"item_id"`
	Title  string `json:"title,omitempty"`
	URL    string `json:"url,omitempty"`
	Reason string `json:"reason"`
}

// LoadLocation resolves an IANA timezone name, defaulting to DefaultTimezone
// ("America/New_York"). Embedded time/tzdata ensures this works on devices such
// as the Kindle that lack system zoneinfo files.
func LoadLocation(tz string) (*time.Location, error) {
	name := strings.TrimSpace(tz)
	if name == "" {
		name = DefaultTimezone
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("invalid timezone %q: %w", name, err)
	}
	return loc, nil
}

// DocumentTitle formats the Kindle document title for a given date,
// e.g. "Feed: Thu Dec 10".
func DocumentTitle(now time.Time) string {
	return "Feed: " + now.Format("Mon Jan 2")
}

// ShelfFilename returns the distinct shelf filename for a given date,
// e.g. "pdw-feed-shelf-2026-12-10.azw3".
func ShelfFilename(now time.Time) string {
	return shelfFilePrefix + now.Format("2006-01-02") + shelfFileExt
}

// Select walks Feed items in served order, keeping unseen cards from the target
// source whose readable article has at least MinWords words, up to MaxArticles.
func Select(ctx context.Context, items []feed.Item, fetch ArticleFetcher, opts SelectOptions) ([]Entry, []Skipped) {
	source := strings.ToLower(strings.TrimSpace(opts.Source))
	if source == "" {
		source = DefaultSource
	}
	minWords := opts.MinWords
	if minWords <= 0 {
		minWords = DefaultMinWords
	}
	maxArticles := opts.MaxArticles
	if maxArticles <= 0 {
		maxArticles = DefaultMaxArticles
	}

	var selected []Entry
	var skipped []Skipped
	for _, item := range items {
		if len(selected) >= maxArticles {
			break
		}
		if strings.ToLower(strings.TrimSpace(item.Source)) != source {
			continue
		}
		if isSeenOrInactive(item) {
			skipped = append(skipped, Skipped{ItemID: item.ItemID, Title: item.Title, URL: item.URL, Reason: "seen"})
			continue
		}
		rawURL := strings.TrimSpace(item.URL)
		if !isReadableArticleCandidate(item, rawURL) {
			skipped = append(skipped, Skipped{ItemID: item.ItemID, Title: item.Title, URL: rawURL, Reason: "not_article"})
			continue
		}
		article, err := fetch(ctx, rawURL)
		if err != nil {
			skipped = append(skipped, Skipped{ItemID: item.ItemID, Title: item.Title, URL: rawURL, Reason: "reader_error: " + err.Error()})
			continue
		}
		if article == nil || article.Words < minWords {
			words := 0
			if article != nil {
				words = article.Words
			}
			skipped = append(skipped, Skipped{ItemID: item.ItemID, Title: item.Title, URL: rawURL, Reason: fmt.Sprintf("short (%d words)", words)})
			continue
		}
		selected = append(selected, Entry{Item: item, Article: article})
	}
	return selected, skipped
}

func isSeenOrInactive(item feed.Item) bool {
	if item.Resurfaced || item.RemovedAt != nil || item.Engagement.Dismissed {
		return true
	}
	if item.Engagement.Impressions > 0 || item.Engagement.FirstSeenAt != nil {
		return true
	}
	return false
}

func isReadableArticleCandidate(item feed.Item, rawURL string) bool {
	lower := strings.ToLower(rawURL)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		return false
	}
	if item.Embed != nil && item.Embed.Type == feed.EmbedTypeXPost {
		return false
	}
	if _, ok := feed.XStatusID(rawURL); ok {
		return false
	}
	if isVideoURL(rawURL) {
		return false
	}
	if len(item.Media) == 1 && item.Media[0].Type != "image" {
		return false
	}
	return true
}

func isVideoURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	host = strings.TrimPrefix(host, "www.")
	host = strings.TrimPrefix(host, "m.")
	host = strings.TrimPrefix(host, "music.")
	switch host {
	case "youtu.be", "youtube.com", "youtube-nocookie.com", "vimeo.com", "player.vimeo.com", "tiktok.com":
		return true
	case "instagram.com":
		return strings.Contains(u.Path, "/reel/") || strings.Contains(u.Path, "/reels/") || strings.Contains(u.Path, "/tv/")
	}
	return false
}

const shelfCSS = `
body { font-family: serif; line-height: 1.45; margin: 0; padding: 0; }
h1 { font-size: 1.45em; line-height: 1.2; margin: 0 0 0.4em 0; }
h2 { font-size: 1.2em; line-height: 1.25; margin: 1.1em 0 0.35em 0; }
h3 { font-size: 1.05em; line-height: 1.3; margin: 0.9em 0 0.3em 0; }
p { margin: 0 0 0.7em 0; text-indent: 0; }
.meta { font-size: 0.85em; color: #444; margin: 0 0 0.75em 0; }
.why { border-left: 3px solid #666; padding: 0.3em 0 0.3em 0.7em; margin: 0.5em 0 0.9em 0; font-style: italic; }
.toc-item { margin: 0 0 0.85em 0; }
.toc-title { font-weight: bold; }
.toc-meta { font-size: 0.85em; color: #444; }
.toc-why { font-style: italic; margin-top: 0.15em; }
blockquote { border-left: 2px solid #888; padding-left: 0.75em; margin: 0.7em 0; }
pre, code { font-family: monospace; font-size: 0.88em; }
pre { white-space: pre-wrap; margin: 0.7em 0; }
hr { border: 0; border-top: 1px solid #999; margin: 0.9em 0; }
`

// WriteAZW3 writes a reflowable KF8/AZW3 document containing a contents page and
// one chapter per selected article.
func WriteAZW3(w io.Writer, title string, now time.Time, entries []Entry) error {
	if len(entries) == 0 {
		return errors.New("cannot write shelf document with zero articles")
	}
	title = strings.TrimSpace(title)
	if title == "" {
		title = DocumentTitle(now)
	}

	chapters := make([]mobi.Chapter, 0, len(entries)+1)
	chapters = append(chapters, mobi.Chapter{
		Title:  "Contents",
		Chunks: mobi.Chunks(buildContentsXHTML(title, entries)),
	})
	for _, entry := range entries {
		chapTitle := entryTitle(entry)
		chapters = append(chapters, mobi.Chapter{
			Title:  chapTitle,
			Chunks: mobi.Chunks(buildArticleXHTML(entry)),
		})
	}

	book := mobi.Book{
		Title:         title,
		Authors:       []string{"PDW Feed"},
		Publisher:     "Personal Data Warehouse",
		CreatedDate:   now,
		PublishedDate: now,
		DocType:       "EBOK",
		Language:      language.English,
		Chapters:      chapters,
		CSSFlows:      []string{shelfCSS},
		UniqueID:      bookUniqueID(title, entries),
	}
	db := book.Realize()
	return db.Write(w)
}

func bookUniqueID(title string, entries []Entry) uint32 {
	h := sha256.New()
	_, _ = io.WriteString(h, title)
	for _, e := range entries {
		_, _ = io.WriteString(h, "\n"+e.Item.ItemID)
	}
	sum := h.Sum(nil)
	id := binary.BigEndian.Uint32(sum[:4])
	if id == 0 {
		return 1
	}
	return id
}

func entryTitle(e Entry) string {
	if t := strings.TrimSpace(e.Item.Title); t != "" {
		return t
	}
	if e.Article != nil && strings.TrimSpace(e.Article.Title) != "" {
		return strings.TrimSpace(e.Article.Title)
	}
	return strings.TrimSpace(e.Item.URL)
}

func entrySite(e Entry) string {
	if s := strings.TrimSpace(e.Item.Site); s != "" {
		return s
	}
	if e.Article != nil && strings.TrimSpace(e.Article.Site) != "" {
		return strings.TrimSpace(e.Article.Site)
	}
	if u, err := url.Parse(e.Item.URL); err == nil {
		return strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
	}
	return ""
}

func entryWhy(e Entry) string {
	if e.Item.Metadata == nil {
		return ""
	}
	if v, ok := e.Item.Metadata["why"].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func buildContentsXHTML(title string, entries []Entry) string {
	var b strings.Builder
	b.WriteString("<h1>")
	writeXMLEscaped(&b, title)
	b.WriteString("</h1>\n")
	fmt.Fprintf(&b, "<p class=\"meta\">%d long reads from your Feed</p>\n", len(entries))
	b.WriteString("<ol class=\"toc\">\n")
	for _, e := range entries {
		b.WriteString("<li class=\"toc-item\"><div class=\"toc-title\">")
		writeXMLEscaped(&b, entryTitle(e))
		b.WriteString("</div>")
		metaParts := []string{}
		if site := entrySite(e); site != "" {
			metaParts = append(metaParts, site)
		}
		if e.Article != nil && e.Article.Words > 0 {
			metaParts = append(metaParts, fmt.Sprintf("%d words", e.Article.Words))
		}
		if len(metaParts) > 0 {
			b.WriteString("<div class=\"toc-meta\">")
			writeXMLEscaped(&b, strings.Join(metaParts, " · "))
			b.WriteString("</div>")
		}
		if why := entryWhy(e); why != "" {
			b.WriteString("<div class=\"toc-why\">")
			writeXMLEscaped(&b, why)
			b.WriteString("</div>")
		}
		b.WriteString("</li>\n")
	}
	b.WriteString("</ol>\n")
	return b.String()
}

func buildArticleXHTML(e Entry) string {
	var b strings.Builder
	b.WriteString("<h1>")
	writeXMLEscaped(&b, entryTitle(e))
	b.WriteString("</h1>\n")

	metaParts := []string{}
	if site := entrySite(e); site != "" {
		metaParts = append(metaParts, site)
	}
	author := strings.TrimSpace(e.Item.Author)
	if author == "" && e.Article != nil {
		author = strings.TrimSpace(e.Article.Byline)
	}
	if author != "" {
		metaParts = append(metaParts, author)
	}
	if e.Article != nil && e.Article.Words > 0 {
		metaParts = append(metaParts, fmt.Sprintf("%d words", e.Article.Words))
	}
	if len(metaParts) > 0 {
		b.WriteString("<p class=\"meta\">")
		writeXMLEscaped(&b, strings.Join(metaParts, " · "))
		b.WriteString("</p>\n")
	}
	if why := entryWhy(e); why != "" {
		b.WriteString("<blockquote class=\"why\">")
		writeXMLEscaped(&b, why)
		b.WriteString("</blockquote>\n")
	}
	b.WriteString("<hr/>\n")
	if e.Article != nil {
		b.WriteString(htmlToXHTML(e.Article.HTML))
	}
	return b.String()
}

var droppedXHTML = map[atom.Atom]bool{
	atom.Script: true, atom.Style: true, atom.Noscript: true, atom.Template: true,
	atom.Iframe: true, atom.Object: true, atom.Embed: true, atom.Applet: true,
	atom.Form: true, atom.Input: true, atom.Button: true, atom.Select: true, atom.Textarea: true,
	atom.Svg: true, atom.Math: true, atom.Img: true, atom.Picture: true, atom.Source: true,
	atom.Video: true, atom.Audio: true, atom.Canvas: true, atom.Map: true, atom.Area: true,
	atom.Link: true, atom.Meta: true, atom.Base: true,
}

var keptXHTML = map[atom.Atom]bool{
	atom.P: true, atom.Div: true, atom.Section: true, atom.Article: true,
	atom.H1: true, atom.H2: true, atom.H3: true, atom.H4: true, atom.H5: true, atom.H6: true,
	atom.Ul: true, atom.Ol: true, atom.Li: true, atom.Dl: true, atom.Dt: true, atom.Dd: true,
	atom.Blockquote: true, atom.Pre: true, atom.Code: true,
	atom.Em: true, atom.I: true, atom.Strong: true, atom.B: true, atom.U: true,
	atom.S: true, atom.Del: true, atom.Ins: true, atom.Sup: true, atom.Sub: true,
	atom.Small: true, atom.Mark: true, atom.Cite: true, atom.Q: true, atom.Abbr: true,
	atom.Span: true, atom.A: true,
	atom.Table: true, atom.Thead: true, atom.Tbody: true, atom.Tfoot: true,
	atom.Tr: true, atom.Th: true, atom.Td: true, atom.Caption: true,
	atom.Figcaption: true, atom.Br: true, atom.Hr: true,
}

var voidXHTML = map[atom.Atom]bool{
	atom.Br: true, atom.Hr: true,
}

// htmlToXHTML parses an HTML fragment and emits well-formed XHTML suitable for
// KF8, dropping images, scripts, and unsupported markup.
func htmlToXHTML(raw string) string {
	ctx := &html.Node{Type: html.ElementNode, Data: "body", DataAtom: atom.Body}
	nodes, err := html.ParseFragment(strings.NewReader(raw), ctx)
	if err != nil {
		var b strings.Builder
		b.WriteString("<p>")
		writeXMLEscaped(&b, raw)
		b.WriteString("</p>")
		return b.String()
	}
	var b strings.Builder
	for _, n := range nodes {
		renderXHTML(&b, n)
	}
	return b.String()
}

func renderXHTML(b *strings.Builder, n *html.Node) {
	switch n.Type {
	case html.TextNode:
		writeXMLEscaped(b, n.Data)
	case html.ElementNode:
		if droppedXHTML[n.DataAtom] {
			return
		}
		if voidXHTML[n.DataAtom] {
			b.WriteString("<" + n.DataAtom.String() + "/>")
			return
		}
		if !keptXHTML[n.DataAtom] {
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				renderXHTML(b, c)
			}
			return
		}
		tag := n.DataAtom.String()
		b.WriteString("<" + tag)
		for _, a := range n.Attr {
			if a.Namespace != "" {
				continue
			}
			key := strings.ToLower(a.Key)
			switch {
			case tag == "a" && key == "href" && isSafeHref(a.Val):
				b.WriteString(` href="`)
				writeXMLEscaped(b, strings.TrimSpace(a.Val))
				b.WriteByte('"')
			case (tag == "td" || tag == "th") && (key == "colspan" || key == "rowspan"):
				b.WriteString(" " + key + `="`)
				writeXMLEscaped(b, strings.TrimSpace(a.Val))
				b.WriteByte('"')
			case tag == "ol" && key == "start":
				b.WriteString(` start="`)
				writeXMLEscaped(b, strings.TrimSpace(a.Val))
				b.WriteByte('"')
			}
		}
		b.WriteByte('>')
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			renderXHTML(b, c)
		}
		b.WriteString("</" + tag + ">")
	}
}

func isSafeHref(raw string) bool {
	v := strings.TrimSpace(raw)
	u, err := url.Parse(v)
	if err != nil {
		return false
	}
	switch strings.ToLower(u.Scheme) {
	case "http", "https", "mailto":
		return true
	}
	return false
}

func writeXMLEscaped(b *strings.Builder, s string) {
	for _, r := range s {
		switch r {
		case '&':
			b.WriteString("&amp;")
		case '<':
			b.WriteString("&lt;")
		case '>':
			b.WriteString("&gt;")
		case '"':
			b.WriteString("&quot;")
		case '\'':
			b.WriteString("&#39;")
		default:
			// Strip XML 1.0 illegal control characters.
			if r == '\t' || r == '\n' || r == '\r' || (r >= 0x20 && r <= 0xD7FF) || (r >= 0xE000 && r <= 0xFFFD) || (r >= 0x10000 && r <= 0x10FFFF) {
				b.WriteRune(r)
			}
		}
	}
}

// WriteFileAtomic writes the AZW3 book to dir/filename via a sibling temp file
// and atomic rename so the Kindle scanner never sees a half-written book.
func WriteFileAtomic(dir, filename, title string, now time.Time, entries []Entry) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create output directory: %w", err)
	}
	dst := filepath.Join(dir, filename)
	tmp, err := os.CreateTemp(dir, ".pdw-feed-shelf-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp shelf file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := WriteAZW3(tmp, title, now, entries); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return "", fmt.Errorf("sync shelf file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return "", fmt.Errorf("close shelf file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		return "", fmt.Errorf("chmod shelf file: %w", err)
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return "", fmt.Errorf("rename shelf file: %w", err)
	}
	cleanup = false
	return dst, nil
}

// Prune keeps the keep newest shelf documents matching pdw-feed-shelf-YYYY-MM-DD.azw3
// in dir and deletes only older matching shelf documents (and their matching .sdr
// sidecar folders if present). Other files in dir are never touched.
func Prune(dir string, keep int) ([]string, error) {
	if keep <= 0 {
		keep = DefaultKeepDocs
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var shelfFiles []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if shelfFileRe.MatchString(name) {
			shelfFiles = append(shelfFiles, name)
		}
	}
	if len(shelfFiles) <= keep {
		return nil, nil
	}
	// YYYY-MM-DD sorts newest-first in reverse lexicographical order.
	sort.Sort(sort.Reverse(sort.StringSlice(shelfFiles)))
	toDelete := shelfFiles[keep:]
	var removed []string
	for _, name := range toDelete {
		full := filepath.Join(dir, name)
		if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
			return removed, fmt.Errorf("remove old shelf doc %s: %w", name, err)
		}
		removed = append(removed, name)
		sdr := filepath.Join(dir, strings.TrimSuffix(name, shelfFileExt)+".sdr")
		if info, err := os.Stat(sdr); err == nil && info.IsDir() {
			_ = os.RemoveAll(sdr)
		}
	}
	return removed, nil
}

// BuildShelfEvent constructs the cardless ui event logged when a shelf document
// is written. Because Type is "ui" and ItemID is empty, it never marks cards seen.
func BuildShelfEvent(now time.Time, document, title string, itemIDs []string) feed.Event {
	h := sha256.New()
	_, _ = io.WriteString(h, document+"\n"+now.UTC().Format(time.RFC3339Nano)+"\n"+strings.Join(itemIDs, ","))
	shortHash := hex.EncodeToString(h.Sum(nil))[:12]
	idsCopy := append([]string(nil), itemIDs...)
	return feed.Event{
		EventID:    fmt.Sprintf("kindle-shelf-%s-%s", now.Format("2006-01-02"), shortHash),
		Type:       "ui",
		OccurredAt: now.UTC(),
		Metadata: map[string]any{
			"action":   "kindle_shelf",
			"item_ids": idsCopy,
			"document": document,
			"title":    title,
			"count":    len(idsCopy),
		},
	}
}
