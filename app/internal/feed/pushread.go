package feed

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// A pushed card's article is checked as it lands, not when the phone first
// asks for it (of the 40 cards cached for offline reading, one answered 422
// "the page answered HTTP 403" and nothing said so).
// Each created card, or one whose url changed, that the phone would read as
// an article (not an X post, not a video) goes through the shared
// ArticleReader, whose 6-hour cache the phone then reads from; its result
// carries reader: "ok (<words> words)" or the reader's error. The check never
// fails the push and never holds it past pushReadTimeout.

// ArticleCheck reads one url's article; Register sets the app's shared
// ArticleReader.Read. nil checks nothing.
type ArticleCheck func(ctx context.Context, url string) (*Article, error)

const (
	pushReadConcurrency = 4
	pushReadTimeout     = articleTimeout
	readerTimeout       = "timeout"
)

// pushReadable is whether the phone reads this card's url as an article: the
// same rule as the phone's articleUrl and cardVideo (mobile/src/features/feed/
// article.ts, video.ts).
func pushReadable(item normalized) bool {
	return ReadsAsArticle(item.URL, item.Embed, item.Media)
}

// ReadsAsArticle is whether the phone reads a card with this url, embed and
// media as an article (not an X post, not a video): the rule the push check
// and the Kindle shelf (internal/feedshelf) share.
func ReadsAsArticle(rawURL string, embed *Embed, media []Media) bool {
	u := strings.TrimSpace(rawURL)
	lower := strings.ToLower(u)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		return false
	}
	if embed != nil && embed.Type == EmbedTypeXPost {
		return false
	}
	if _, ok := XStatusID(u); ok {
		return false
	}
	return !cardIsVideo(u, media)
}

// cardIsVideo mirrors the phone's cardVideo: a video page with at most one
// photo beside it, or a card whose one media item is a video or gif.
func cardIsVideo(pageURL string, media []Media) bool {
	moving := 0
	for _, m := range media {
		if m.Type != "image" {
			moving++
		}
	}
	if isVideoPage(pageURL) && moving == 0 && len(media) <= 1 {
		return true
	}
	return len(media) == 1 && media[0].Type != "image"
}

var (
	youTubeIDRe   = regexp.MustCompile(`^[A-Za-z0-9_-]{11}$`)
	youTubePathRe = regexp.MustCompile(`^/(?:shorts|embed|live|v)/([^/?#]+)`)
	vimeoRe       = regexp.MustCompile(`^/(\d{5,})(?:/|$)`)
	vimeoPlayerRe = regexp.MustCompile(`^/video/(\d{5,})`)
	tikTokRe      = regexp.MustCompile(`^/(?:@[^/]+/video|embed(?:/v2)?|player/v1)/(\d{15,21})(?:/|$)`)
	instagramRe   = regexp.MustCompile(`^/(?:[A-Za-z0-9._]+/)?(reels?|tv)/([A-Za-z0-9_-]{5,})(?:/|$)`)
)

// isVideoPage is a YouTube, Vimeo or TikTok video, or an Instagram reel (a
// /p/ post is photos), as the phone's videoSource reads them.
func isVideoPage(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	trimmed := func(prefixes ...string) string {
		for _, p := range prefixes {
			if rest, ok := strings.CutPrefix(host, p+"."); ok {
				return rest
			}
		}
		return host
	}
	switch h := trimmed("www", "m", "music"); h {
	case "youtu.be":
		id, _, _ := strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
		return youTubeIDRe.MatchString(id)
	case "youtube.com", "youtube-nocookie.com":
		if u.Path == "/watch" {
			return youTubeIDRe.MatchString(u.Query().Get("v"))
		}
		m := youTubePathRe.FindStringSubmatch(u.Path)
		return m != nil && youTubeIDRe.MatchString(m[1])
	}
	switch trimmed("www") {
	case "vimeo.com":
		return vimeoRe.MatchString(u.Path)
	case "player.vimeo.com":
		return vimeoPlayerRe.MatchString(u.Path)
	}
	switch trimmed("www", "m") {
	case "tiktok.com":
		return tikTokRe.MatchString(u.Path)
	case "instagram.com":
		return instagramRe.MatchString(u.Path)
	}
	return false
}

// readerNote is the reader field: the article's length, or why it is not one.
func readerNote(a *Article, err error) string {
	var netErr net.Error
	switch {
	case err == nil && a != nil:
		return fmt.Sprintf("ok (%d words)", a.Words)
	case err == nil:
		return ErrNotArticle.Error()
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return readerTimeout
	}
	return err.Error()
}

// checkPushedArticles reads each non-empty url, pushReadConcurrency at a
// time, and returns one note per url ("" where none was asked). It returns
// by timeout whatever the reads do: a read still running, or a url still
// waiting for a slot, is "timeout". A read left running finishes in the
// background and fills the reader's cache.
func checkPushedArticles(ctx context.Context, read ArticleCheck, urls []string, timeout time.Duration) []string {
	notes := make([]string, len(urls))
	if read == nil {
		return notes
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	type answer struct {
		i    int
		note string
	}
	answers := make(chan answer, len(urls)) // buffered: a late read never blocks
	slots := make(chan struct{}, pushReadConcurrency)
	pending := 0
	for i, u := range urls {
		if u == "" {
			continue
		}
		pending++
		go func() {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				answers <- answer{i, readerTimeout}
				return
			}
			defer func() { <-slots }()
			a, err := read(ctx, u)
			answers <- answer{i, readerNote(a, err)}
		}()
	}
	for ; pending > 0; pending-- {
		select {
		case a := <-answers:
			notes[a.i] = a.note
		case <-ctx.Done():
			for i, u := range urls {
				if u != "" && notes[i] == "" {
					notes[i] = readerTimeout
				}
			}
			return notes
		}
	}
	return notes
}
