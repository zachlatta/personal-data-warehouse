package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
)

// streamingFakeStore serves a body it never holds, or fails to open.
type streamingFakeStore struct {
	fakeObjectStore
	body    io.Reader
	size    int64
	openErr error
}

func (s *streamingFakeStore) OpenObject(context.Context, objectstore.StoredObject) (*objectstore.ObjectStream, error) {
	if s.openErr != nil {
		return nil, s.openErr
	}
	return &objectstore.ObjectStream{Body: io.NopCloser(s.body), SizeBytes: s.size}, nil
}

func signedRequest(ctx context.Context, t *testing.T, base, bearer string) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+signedObjectPath("fid", objectsTestNow.Add(time.Hour)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	return req
}

func TestLargeObjectNeedsABearerAndStreams(t *testing.T) {
	newStore := func() *streamingFakeStore {
		return &streamingFakeStore{
			fakeObjectStore: fakeObjectStore{meta: objectstore.ObjectMetadata{ContentType: "video/mp4", SizeBytes: 2048}},
			body:            strings.NewReader(strings.Repeat("x", 2048)), size: 2048,
		}
	}
	for name, tc := range map[string]struct {
		bearer string
		want   int
	}{
		"link alone":   {"", http.StatusRequestEntityTooLarge},
		"wrong bearer": {"test:not-the-secret", http.StatusUnauthorized},
		"valid bearer": {"test:" + objectsTestSecret, http.StatusOK},
	} {
		t.Run(name, func(t *testing.T) {
			store := newStore()
			rec := httptest.NewRecorder()
			objectsTestHandler(store, 1024).ServeHTTP(rec, signedRequest(t.Context(), t, "", tc.bearer))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
			}
			if store.getCalled {
				t.Fatal("a streamable object was read into memory")
			}
			if tc.want == http.StatusOK && rec.Body.Len() != 2048 {
				t.Fatalf("body = %d bytes", rec.Body.Len())
			}
		})
	}
}

func TestOnlyOneLargeObjectStreamsAtOnce(t *testing.T) {
	reader, writer := io.Pipe()
	store := &streamingFakeStore{
		fakeObjectStore: fakeObjectStore{meta: objectstore.ObjectMetadata{SizeBytes: 4096}},
		body:            reader, size: 4096,
	}
	srv := httptest.NewServer(objectsTestHandler(store, 1024))
	defer srv.Close()
	bearer := "test:" + objectsTestSecret

	done := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(signedRequest(t.Context(), t, srv.URL, bearer))
		if err == nil {
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		done <- err
	}()
	// The pipe accepts bytes only once the first download is streaming.
	if _, err := writer.Write(make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	second, err := http.DefaultClient.Do(signedRequest(t.Context(), t, srv.URL, bearer))
	if err != nil {
		t.Fatal(err)
	}
	second.Body.Close()
	if second.StatusCode != http.StatusServiceUnavailable || second.Header.Get("Retry-After") == "" {
		t.Fatalf("second = %d, Retry-After %q", second.StatusCode, second.Header.Get("Retry-After"))
	}
	if _, err := writer.Write(make([]byte, 3072)); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTruncatedUpstreamNeverLooksComplete(t *testing.T) {
	// Undeclared size, so the client has no Content-Length to compare with.
	store := &streamingFakeStore{
		body: io.MultiReader(strings.NewReader(strings.Repeat("x", 100_000)), failingReader{}), size: -1,
	}
	srv := httptest.NewServer(objectDownloadHandler(store, nil, objectsTestSigner(), 0, slog.New(slog.DiscardHandler)))
	defer srv.Close()
	resp, err := http.DefaultClient.Do(signedRequest(t.Context(), t, srv.URL, ""))
	if err != nil {
		return // aborted before the headers were flushed: also visible
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err == nil {
		t.Fatal("a truncated body read as complete")
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("upstream reset") }

func TestProviderRateLimitPassesThrough(t *testing.T) {
	store := &streamingFakeStore{openErr: &objectstore.RateLimitedError{RetryAfter: "42"}}
	rec := httptest.NewRecorder()
	objectsTestHandler(store, 1024).ServeHTTP(rec, signedRequest(t.Context(), t, "", ""))
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "42" {
		t.Fatalf("status = %d, Retry-After %q", rec.Code, rec.Header().Get("Retry-After"))
	}
}

func TestDriveRateLimitOnMetadataAnswers429(t *testing.T) {
	for name, tc := range map[string]struct {
		status, want int
		body         string
	}{
		"429":            {429, http.StatusTooManyRequests, ""},
		"403 rate limit": {403, http.StatusTooManyRequests, `{"error":{"code":403,"errors":[{"reason":"userRateLimitExceeded"}]}}`},
		"403 permission": {403, http.StatusBadGateway, `{"error":{"code":403,"errors":[{"reason":"insufficientFilePermissions"}]}}`},
	} {
		t.Run(name, func(t *testing.T) {
			drive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer drive.Close()
			store := objectstore.NewGoogleDriveStore(objectstore.GoogleDriveOptions{APIBaseURL: drive.URL, MaxAttempts: 1})
			rec := httptest.NewRecorder()
			objectsTestHandler(store, 1024).ServeHTTP(rec, signedRequest(t.Context(), t, "", ""))
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}
