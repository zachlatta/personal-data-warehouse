package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/cliclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feed"
	"github.com/zachlatta/personal-data-warehouse/app/internal/feedshelf"
)

// feedShelfNow is swapped in tests for deterministic dates and filenames.
var feedShelfNow = time.Now

type shelfOutputItem struct {
	ItemID string `json:"item_id"`
	Title  string `json:"title"`
	Site   string `json:"site,omitempty"`
	URL    string `json:"url"`
	Words  int    `json:"words"`
	Why    string `json:"why,omitempty"`
}

type shelfOutput struct {
	Title       string              `json:"title"`
	Document    string              `json:"document"`
	Path        string              `json:"path,omitempty"`
	DryRun      bool                `json:"dry_run,omitempty"`
	Count       int                 `json:"count"`
	Items       []shelfOutputItem   `json:"items"`
	Skipped     []feedshelf.Skipped `json:"skipped,omitempty"`
	Pruned      []string            `json:"pruned,omitempty"`
	EventLogged bool                `json:"event_logged"`
	EventID     string              `json:"event_id,omitempty"`
}

func runFeedShelf(
	client *cliclient.Client,
	fs *flag.FlagSet,
	parse func() error,
	output *string,
	stdout, stderr io.Writer,
	getenv func(string) string,
) int {
	var (
		dir         string
		source      string
		minWords    int
		maxArticles int
		keep        int
		device      string
		tz          string
		dryRun      bool
		noEvent     bool
	)
	fs.StringVar(&dir, "dir", feedshelf.DefaultDir, "output directory for shelf documents")
	fs.StringVar(&source, "source", feedshelf.DefaultSource, "feed source")
	fs.IntVar(&minWords, "min-words", feedshelf.DefaultMinWords, "minimum article word count")
	fs.IntVar(&maxArticles, "max-articles", feedshelf.DefaultMaxArticles, "maximum articles per document")
	fs.IntVar(&keep, "keep", feedshelf.DefaultKeepDocs, "newest shelf documents to keep")
	fs.StringVar(&device, "device", feedshelf.DefaultDevice, "device name recorded on the ui event")
	fs.StringVar(&tz, "tz", "", "IANA timezone for document title and filename date (default $PDW_TZ or America/New_York)")
	fs.BoolVar(&dryRun, "dry-run", false, "select and fetch without writing, pruning or logging an event")
	fs.BoolVar(&noEvent, "no-event", false, "write the document without posting the kindle_shelf feed event")

	fail := func(code int, err error) int {
		fmt.Fprintf(stderr, "pdw feed shelf: %v\n", err)
		return code
	}
	if err := parse(); err != nil {
		return fail(2, err)
	}
	if fs.NArg() > 0 {
		return fail(2, fmt.Errorf("unexpected argument %q", fs.Arg(0)))
	}
	if minWords <= 0 {
		return fail(2, errors.New("--min-words must be positive"))
	}
	if maxArticles <= 0 {
		return fail(2, errors.New("--max-articles must be positive"))
	}
	if keep <= 0 {
		return fail(2, errors.New("--keep must be positive"))
	}
	if strings.TrimSpace(tz) == "" && getenv != nil {
		tz = getenv("PDW_TZ")
	}
	loc, err := feedshelf.LoadLocation(tz)
	if err != nil {
		return fail(2, err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	listReq, err := json.Marshal(map[string]any{"view": "feed", "limit": 200})
	if err != nil {
		return fail(1, err)
	}
	listRaw, err := client.CallTool(ctx, "feed_list", listReq)
	if err != nil {
		return fail(1, formatShelfAPIError(err))
	}
	var listResp struct {
		Items []feed.Item `json:"items"`
	}
	if err := json.Unmarshal(listRaw, &listResp); err != nil {
		return fail(1, fmt.Errorf("decode feed_list response: %w", err))
	}

	fetchArticle := func(fetchCtx context.Context, rawURL string) (*feed.Article, error) {
		reqCtx, reqCancel := context.WithTimeout(fetchCtx, 20*time.Second)
		defer reqCancel()
		raw, err := client.Request(reqCtx, http.MethodGet, "/api/feed/article?url="+url.QueryEscape(rawURL), nil)
		if err != nil {
			return nil, formatShelfAPIError(err)
		}
		var a feed.Article
		if err := json.Unmarshal(raw, &a); err != nil {
			return nil, fmt.Errorf("decode article: %w", err)
		}
		return &a, nil
	}

	selected, skipped := feedshelf.Select(ctx, listResp.Items, fetchArticle, feedshelf.SelectOptions{
		Source:      source,
		MinWords:    minWords,
		MaxArticles: maxArticles,
	})

	now := feedShelfNow().In(loc)
	title := feedshelf.DocumentTitle(now)
	filename := feedshelf.ShelfFilename(now)

	out := shelfOutput{
		Title:    title,
		Document: filename,
		DryRun:   dryRun,
		Count:    len(selected),
		Items:    make([]shelfOutputItem, 0, len(selected)),
		Skipped:  skipped,
	}
	itemIDs := make([]string, 0, len(selected))
	for _, entry := range selected {
		itemIDs = append(itemIDs, entry.Item.ItemID)
		why, _ := entry.Item.Metadata["why"].(string)
		site := strings.TrimSpace(entry.Item.Site)
		if site == "" && entry.Article != nil {
			site = strings.TrimSpace(entry.Article.Site)
		}
		itemTitle := strings.TrimSpace(entry.Item.Title)
		if itemTitle == "" && entry.Article != nil {
			itemTitle = strings.TrimSpace(entry.Article.Title)
		}
		out.Items = append(out.Items, shelfOutputItem{
			ItemID: entry.Item.ItemID,
			Title:  itemTitle,
			Site:   site,
			URL:    entry.Item.URL,
			Words:  entry.Article.Words,
			Why:    strings.TrimSpace(why),
		})
	}

	if len(selected) > 0 && !dryRun {
		writtenPath, err := feedshelf.WriteFileAtomic(dir, filename, title, now, selected)
		if err != nil {
			return fail(1, err)
		}
		out.Path = writtenPath

		pruned, err := feedshelf.Prune(dir, keep)
		if err != nil {
			return fail(1, err)
		}
		out.Pruned = pruned

		if !noEvent {
			ev := feedshelf.BuildShelfEvent(now, filename, title, itemIDs)
			payload := map[string]any{
				"device": strings.TrimSpace(device),
				"events": []feed.Event{ev},
			}
			if _, err := client.Request(ctx, http.MethodPost, "/api/feed/events", payload); err != nil {
				return fail(1, fmt.Errorf("log kindle_shelf event (document written to %s): %w", writtenPath, formatShelfAPIError(err)))
			}
			out.EventLogged = true
			out.EventID = ev.EventID
		}
	}

	if *output == "json" {
		raw, err := json.Marshal(out)
		if err != nil {
			return fail(1, err)
		}
		var pretty bytes.Buffer
		if json.Indent(&pretty, raw, "", "  ") == nil {
			fmt.Fprintln(stdout, pretty.String())
		} else {
			fmt.Fprintln(stdout, string(raw))
		}
		return 0
	}

	printShelfText(stdout, out)
	return 0
}

func formatShelfAPIError(err error) error {
	var apiErr *cliclient.APIError
	if errors.As(err, &apiErr) {
		return errors.New(apiErr.Message)
	}
	return err
}

func printShelfText(w io.Writer, out shelfOutput) {
	if out.Count == 0 {
		fmt.Fprintf(w, "no qualifying articles for %s (skipped %d)\n", out.Title, len(out.Skipped))
		return
	}
	if out.DryRun {
		fmt.Fprintf(w, "dry-run %s (%s): %d articles\n", out.Title, out.Document, out.Count)
	} else {
		fmt.Fprintf(w, "wrote %s (%s): %d articles\n", out.Path, out.Title, out.Count)
	}
	for i, it := range out.Items {
		fmt.Fprintf(w, "  %d. %s (%s, %d words)\n", i+1, it.Title, it.Site, it.Words)
	}
	if len(out.Pruned) > 0 {
		fmt.Fprintf(w, "pruned %d old shelf docs: %s\n", len(out.Pruned), strings.Join(out.Pruned, ", "))
	}
	if out.EventLogged {
		fmt.Fprintf(w, "logged ui kindle_shelf event %s\n", out.EventID)
	}
}
