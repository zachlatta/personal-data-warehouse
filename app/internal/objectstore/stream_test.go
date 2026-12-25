package objectstore

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

type doerFunc func(*http.Request) (*http.Response, error)

func (f doerFunc) Do(r *http.Request) (*http.Response, error) { return f(r) }

func TestSlackOpenObjectReportsRateLimits(t *testing.T) {
	limited := func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": []string{"30"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
	}
	fake := slackFakeWithFile("tok", slackTestFileID, slackTestFile())
	for name, doer := range map[string]doerFunc{
		"files.info": limited,
		"download": func(r *http.Request) (*http.Response, error) {
			if strings.HasSuffix(r.URL.Path, "/files.info") {
				return fake.Do(r)
			}
			return limited(r)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := NewSlackFileStore(SlackFileStoreOptions{Tokens: []string{"tok"}, HTTPClient: doer})
			_, err := store.OpenObject(context.Background(), StoredObject{StorageFileID: slackTestFileID})
			got, ok := errors.AsType[*RateLimitedError](err)
			if !ok || got.RetryAfter != "30" {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

func TestSlackHTMLFileIsToldFromTheLoginPageBySize(t *testing.T) {
	page := "<html>notes</html>"
	for name, tc := range map[string]struct {
		mimetype string
		size     int64
		ok       bool
	}{
		"html file, exact size": {"text/html", int64(len(page)), true},
		"canvas, exact size":    {"application/vnd.slack-docs", int64(len(page)), true},
		"html file, wrong size": {"text/html", 999, false},
		"image answered html":   {"image/png", int64(len(page)), false},
	} {
		t.Run(name, func(t *testing.T) {
			file := slackTestFile()
			file.Mimetype, file.Size = tc.mimetype, tc.size
			fake := slackFakeWithFile("tok", slackTestFileID, file)
			store := NewSlackFileStore(SlackFileStoreOptions{Tokens: []string{"tok"}, HTTPClient: doerFunc(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/files.info") {
					return fake.Do(r)
				}
				return &http.Response{StatusCode: 200, ContentLength: int64(len(page)), Header: http.Header{"Content-Type": []string{"text/html"}}, Body: io.NopCloser(strings.NewReader(page))}, nil
			})})
			stream, err := store.OpenObject(context.Background(), StoredObject{StorageFileID: slackTestFileID})
			if (err == nil) != tc.ok || (err != nil && !errors.Is(err, ErrNotFileContent)) {
				t.Fatalf("err = %v", err)
			}
			if err == nil {
				stream.Body.Close()
			}
		})
	}
}

func TestDriveOpenObjectRetriesBeforeTheFirstByteAndMapsRateLimits(t *testing.T) {
	fake := &driveFake{
		fileByID:  map[string]driveFile{"D1": {ID: "D1", Size: "5", MimeType: "text/plain"}},
		mediaByID: map[string][]byte{"D1": []byte("hello")},
	}
	attempts, failures, status := 0, 1, http.StatusServiceUnavailable
	store := NewGoogleDriveStore(GoogleDriveOptions{MaxAttempts: 3, HTTPClient: doerFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Get("alt") == "media" {
			attempts++
			if attempts <= failures {
				return rawResp(status, nil)
			}
		}
		return fake.Do(r)
	})})
	stream, err := store.OpenObject(context.Background(), StoredObject{StorageFileID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(stream.Body)
	stream.Body.Close()
	if string(body) != "hello" || attempts != 2 {
		t.Fatalf("body %q after %d attempts", body, attempts)
	}

	attempts, failures, status = 0, 99, http.StatusTooManyRequests
	_, err = store.OpenObject(context.Background(), StoredObject{StorageFileID: "D1"})
	if _, ok := errors.AsType[*RateLimitedError](err); !ok {
		t.Fatalf("err = %v", err)
	}
}

func TestSlackOpenObjectUsesTheDownloadAddressUnderTheSameHostPolicy(t *testing.T) {
	view := "https://files.slack.com/files-pri/T01-" + slackTestFileID + "/paper.pdf"
	for name, tc := range map[string]struct {
		download string
		ok       bool
	}{
		"allowed host": {"https://files.slack.com/files-pri/T01-" + slackTestFileID + "/download/paper.pdf", true},
		"other host":   {"https://external.example/paper.pdf", false},
	} {
		t.Run(name, func(t *testing.T) {
			var fetched []string
			store := NewSlackFileStore(SlackFileStoreOptions{Tokens: []string{"tok"}, HTTPClient: doerFunc(func(r *http.Request) (*http.Response, error) {
				if strings.HasSuffix(r.URL.Path, "/files.info") {
					return slackJSONResponse(map[string]any{"ok": true, "file": map[string]any{
						"id": slackTestFileID, "mimetype": "application/pdf", "size": 4, "url_private": view, "url_private_download": tc.download,
					}}), nil
				}
				fetched = append(fetched, r.URL.String())
				return &http.Response{StatusCode: 200, ContentLength: 4, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("%PDF"))}, nil
			})})
			stream, err := store.OpenObject(context.Background(), StoredObject{StorageFileID: slackTestFileID})
			if tc.ok {
				if err != nil || len(fetched) != 1 || fetched[0] != tc.download {
					t.Fatalf("err %v, fetched %v", err, fetched)
				}
				stream.Body.Close()
				return
			}
			if !errors.Is(err, ErrPolicyBlocked) || len(fetched) != 0 {
				t.Fatalf("err %v, fetched %v", err, fetched)
			}
		})
	}
}
