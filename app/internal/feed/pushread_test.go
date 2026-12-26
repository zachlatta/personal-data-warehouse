package feed

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestPushReadableSkipsXPostsAndVideos(t *testing.T) {
	cases := []struct {
		name string
		item normalized
		want bool
	}{
		{"article", normalized{URL: "https://example.com/post"}, true},
		{"no url", normalized{Title: "a note"}, false},
		{"not http", normalized{URL: "mailto:someone@example.com"}, false},
		{"x status url", normalized{URL: "https://x.com/someone/status/123456789"}, false},
		{"twitter status url", normalized{URL: "https://twitter.com/someone/status/123456789"}, false},
		{"embedded x post", normalized{URL: "https://example.com/post", Embed: &Embed{Post: Post{Type: EmbedTypeXPost}}}, false},
		{"youtube", normalized{URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ"}, false},
		{"youtu.be", normalized{URL: "https://youtu.be/dQw4w9WgXcQ"}, false},
		{"youtube shorts", normalized{URL: "https://youtube.com/shorts/dQw4w9WgXcQ"}, false},
		{"youtube channel", normalized{URL: "https://www.youtube.com/@someone"}, true},
		{"vimeo", normalized{URL: "https://vimeo.com/76979871"}, false},
		{"tiktok", normalized{URL: "https://www.tiktok.com/@someone/video/7312345678901234567"}, false},
		{"instagram reel", normalized{URL: "https://www.instagram.com/reel/Cabcdef123/"}, false},
		{"instagram photo post", normalized{URL: "https://www.instagram.com/p/Cabcdef123/"}, true},
		{"one video in media", normalized{URL: "https://example.com/post", Media: []Media{{Type: "video", URL: "https://example.com/v.mp4"}}}, false},
		{"one gif in media", normalized{URL: "https://example.com/post", Media: []Media{{Type: "gif", URL: "https://example.com/v.mp4"}}}, false},
		{"one photo in media", normalized{URL: "https://example.com/post", Media: []Media{{Type: "image", URL: "https://example.com/a.jpg"}}}, true},
		{"a carousel with a video", normalized{URL: "https://example.com/post", Media: []Media{{Type: "image", URL: "https://example.com/a.jpg"}, {Type: "video", URL: "https://example.com/v.mp4"}}}, true},
		{"youtube url with a gallery", normalized{URL: "https://youtu.be/dQw4w9WgXcQ", Media: []Media{{Type: "image", URL: "https://example.com/a.jpg"}, {Type: "image", URL: "https://example.com/b.jpg"}}}, true},
	}
	for _, c := range cases {
		if got := pushReadable(c.item); got != c.want {
			t.Errorf("%s: pushReadable = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestReaderNoteSaysWordsOrTheReadersError(t *testing.T) {
	if got := readerNote(&Article{Words: 1234}, nil); got != "ok (1234 words)" {
		t.Fatalf("article: %q", got)
	}
	if got := readerNote(nil, fmt.Errorf("the page answered HTTP 403")); got != "the page answered HTTP 403" {
		t.Fatalf("error: %q", got)
	}
	if got := readerNote(nil, fmt.Errorf("%w (it is application/pdf)", ErrNotArticle)); got != "no readable article on this page (it is application/pdf)" {
		t.Fatalf("not an article: %q", got)
	}
	if got := readerNote(nil, fmt.Errorf("fetching the page: %w", context.DeadlineExceeded)); got != "timeout" {
		t.Fatalf("deadline: %q", got)
	}
}

func TestCheckPushedArticlesReadsOnlyTheUrlsItIsGiven(t *testing.T) {
	var mu sync.Mutex
	var asked []string
	read := func(_ context.Context, u string) (*Article, error) {
		mu.Lock()
		asked = append(asked, u)
		mu.Unlock()
		if u == "https://example.com/wall" {
			return nil, fmt.Errorf("%w (it is application/pdf)", ErrNotArticle)
		}
		return &Article{Words: 812}, nil
	}
	notes := checkPushedArticles(context.Background(), read, []string{"https://example.com/a", "", "https://example.com/wall"}, time.Second)
	want := []string{"ok (812 words)", "", "no readable article on this page (it is application/pdf)"}
	for i := range want {
		if notes[i] != want[i] {
			t.Fatalf("notes[%d] = %q, want %q (all %q)", i, notes[i], want[i], notes)
		}
	}
	if len(asked) != 2 {
		t.Fatalf("asked %v; the empty url must not be read", asked)
	}
}

func TestCheckPushedArticlesReadsAtMostFourAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var running, peak atomic.Int32
		read := func(_ context.Context, _ string) (*Article, error) {
			n := running.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			running.Add(-1)
			return &Article{Words: 100}, nil
		}
		urls := make([]string, 12)
		for i := range urls {
			urls[i] = fmt.Sprintf("https://example.com/%d", i)
		}
		notes := checkPushedArticles(context.Background(), read, urls, 5*time.Second)
		for i, n := range notes {
			if n != "ok (100 words)" {
				t.Fatalf("notes[%d] = %q", i, n)
			}
		}
		if got := peak.Load(); got != pushReadConcurrency || pushReadConcurrency != 4 {
			t.Fatalf("peak concurrent reads %d, cap %d; want 4", got, pushReadConcurrency)
		}
	})
}

// The bubble's clock moves only while every goroutine waits, so a busy machine
// can neither time out the fast read nor stretch the wait.
//
// A page that never answers must not hold the push past the timeout, and a
// card still waiting for a slot reports timeout too.
func TestCheckPushedArticlesReportsTimeoutWithoutWaitingForTheRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		read := func(_ context.Context, u string) (*Article, error) {
			if u == "https://example.com/fast" {
				return &Article{Words: 300}, nil
			}
			<-release // ignores ctx, as the shared reader's fetch does
			return &Article{Words: 1}, nil
		}
		// Four reads fit the four slots: the fast one answers, the hung ones time out.
		urls := []string{"https://example.com/fast", "https://example.com/hang/0", "https://example.com/hang/1", "https://example.com/hang/2"}
		started := time.Now()
		notes := checkPushedArticles(context.Background(), read, urls, 50*time.Millisecond)
		if elapsed := time.Since(started); elapsed != 50*time.Millisecond {
			t.Fatalf("took %s with a 50ms timeout", elapsed)
		}
		if notes[0] != "ok (300 words)" {
			t.Fatalf("fast read: %q", notes[0])
		}
		for i, n := range notes[1:] {
			if n != "timeout" {
				t.Fatalf("notes[%d] = %q, want timeout", i+1, n)
			}
		}

		// Seven hung reads: three never get a slot and time out waiting for one.
		urls = nil
		for i := range 7 {
			urls = append(urls, fmt.Sprintf("https://example.com/hang/more/%d", i))
		}
		started = time.Now()
		notes = checkPushedArticles(context.Background(), read, urls, 50*time.Millisecond)
		if elapsed := time.Since(started); elapsed != 50*time.Millisecond {
			t.Fatalf("took %s with a 50ms timeout", elapsed)
		}
		for i, n := range notes {
			if n != "timeout" {
				t.Fatalf("notes[%d] = %q, want timeout", i, n)
			}
		}
	})
}
