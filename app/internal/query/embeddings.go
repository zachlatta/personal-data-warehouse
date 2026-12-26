package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Embeddings defaults. The dimensions default matches the pgvector column
// timeline.search_hybrid indexes, so a deployment that overrides
// SEARCH_EMBEDDINGS_DIMENSIONS must also rebuild the vector corpus.
const (
	DefaultEmbeddingsBaseURL    = "https://api.openai.com/v1"
	DefaultEmbeddingsModel      = "text-embedding-3-small"
	DefaultEmbeddingsDimensions = 512
)

const embeddingsRequestTimeout = 30 * time.Second

// embeddingsRetryPause is the wait before the one retry of a request that was
// refused, so a rate limit or a restarting server has a moment to recover.
const embeddingsRetryPause = 500 * time.Millisecond

// embeddingsHedgeDelay is how long Embed waits for its request before it
// sends a second one beside it. A normal answer takes a small fraction of
// this, so a normal search never sends two, and a late one has spent an eighth
// of C6's two seconds. A second request helps when the first is lost or its
// connection is dead. It does not overtake a busy server: TEI answers in
// arrival order, so there the size of the indexer's requests is what bounds
// the wait (_embed_requests in search_index.py).
const embeddingsHedgeDelay = 250 * time.Millisecond

// Embedder turns a query string into the embedding vector timeline.search_hybrid
// compares against. *EmbeddingsClient implements it; tests substitute fakes.
type Embedder interface {
	Model() string
	// Embed returns the single instructed query vector.
	Embed(ctx context.Context, text string) ([]float64, error)
}

// EmbeddingsOptions configures an OpenAI-compatible embeddings endpoint.
type EmbeddingsOptions struct {
	// BaseURL is the API root (the client POSTs to BaseURL + "/embeddings").
	// Empty means DefaultEmbeddingsBaseURL; setting it explicitly counts as
	// "configured" even without an API key, because self-hosted embedding
	// servers need no key.
	BaseURL string
	// APIKey is sent as a bearer token when set.
	APIKey string
	// Model defaults to DefaultEmbeddingsModel.
	Model string
	// Dimensions defaults to DefaultEmbeddingsDimensions. Wider vectors are
	// truncated and normalized. Shorter vectors are rejected.
	Dimensions int
	// QueryPrefix is prepended to every text before embedding. Instruction-
	// tuned retrieval models (Qwen3-Embedding) embed documents raw but expect
	// queries wrapped in a task instruction; this client only ever embeds
	// queries, so the prefix applies to everything it sends.
	QueryPrefix string
	// HTTPClient overrides the default 30s-timeout client (tests).
	HTTPClient *http.Client
}

// EmbeddingsClient calls an OpenAI-compatible POST /embeddings endpoint.
type EmbeddingsClient struct {
	baseURL     string
	apiKey      string
	model       string
	dimensions  int
	queryPrefix string
	httpClient  *http.Client
	// hedgeDelay defaults to embeddingsHedgeDelay. Tests override it.
	hedgeDelay time.Duration
}

// NewEmbeddingsClient returns a client, or nil when embeddings are not
// configured (no API key and no explicit base URL). Callers treat a nil client
// as "hybrid search unavailable" and fall back to keyword search.
func NewEmbeddingsClient(opts EmbeddingsOptions) *EmbeddingsClient {
	baseURL := strings.TrimSpace(opts.BaseURL)
	apiKey := strings.TrimSpace(opts.APIKey)
	if baseURL == "" && apiKey == "" {
		return nil
	}
	if baseURL == "" {
		baseURL = DefaultEmbeddingsBaseURL
	}
	model := strings.TrimSpace(opts.Model)
	if model == "" {
		model = DefaultEmbeddingsModel
	}
	dimensions := opts.Dimensions
	if dimensions <= 0 {
		dimensions = DefaultEmbeddingsDimensions
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: embeddingsRequestTimeout}
	}
	return &EmbeddingsClient{
		baseURL:     strings.TrimRight(baseURL, "/"),
		apiKey:      apiKey,
		model:       model,
		dimensions:  dimensions,
		queryPrefix: opts.QueryPrefix,
		httpClient:  httpClient,
		hedgeDelay:  embeddingsHedgeDelay,
	}
}

func (c *EmbeddingsClient) Model() string { return c.model }

// Embed returns the single instructed query vector. It sends one request, and
// at most one more: beside the first when that has not answered after
// hedgeDelay, or as a retry after an earlier transport error, 429 or 5xx.
// The first good vector wins and the other request is canceled. If both fail,
// Embed returns the first failure it received.
//
// This replaces the old instructed/raw plus content-word fanout. Re-measured
// on 2026-09-01 after the private benchmark grew to 73 live-agent-shaped cases
// (including time/source/priority scopes), one instructed ANN leg improved
// MRR, hit@1, hit@5, and found@50 while deleting three quarters of the
// sentence-query ANN work.
func (c *EmbeddingsClient) Embed(ctx context.Context, text string) ([]float64, error) {
	body, err := json.Marshal(map[string]any{
		"model":      c.model,
		"input":      []string{c.queryPrefix + text},
		"dimensions": c.dimensions,
	})
	if err != nil {
		return nil, fmt.Errorf("encode embeddings request: %w", err)
	}

	type answer struct {
		vector    []float64
		retryable bool
		err       error
	}
	// Canceling on return stops whichever request is still running. The
	// channel holds both answers, so a late sender can exit after Embed returns.
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	answers := make(chan answer, 2)
	send := func() {
		vector, retryable, err := c.embedOnce(reqCtx, body)
		answers <- answer{vector, retryable, err}
	}
	go send()
	sent, failed := 1, 0
	var firstErr error
	second := time.NewTimer(c.hedgeDelay)
	defer second.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("embeddings request failed: %w", ctx.Err())
		case <-second.C:
			sent++
			go send()
		case got := <-answers:
			if got.err == nil {
				return got.vector, nil
			}
			failed++
			if firstErr == nil {
				firstErr = got.err
			}
			if sent == 1 {
				if !got.retryable {
					return nil, got.err
				}
				second.Reset(embeddingsRetryPause)
			} else if failed == sent {
				return nil, firstErr
			}
		}
	}
}

// embeddingsStatusError is a reply the embeddings endpoint refused with.
type embeddingsStatusError struct {
	status int
	reply  string
}

func (e *embeddingsStatusError) Error() string {
	return fmt.Sprintf("embeddings endpoint returned status %d: %s", e.status, e.reply)
}

// embedOnce performs a single POST /embeddings round trip and returns the one
// vector it asked for. retryable reports whether the failure is worth one more
// attempt (transport error, rate limit or server error).
func (c *EmbeddingsClient) embedOnce(ctx context.Context, body []byte) (vector []float64, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/embeddings", bytes.NewReader(body))
	if err != nil {
		return nil, false, fmt.Errorf("build embeddings request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// Transport failures (refused/reset dials, transient tailnet blips)
		// are exactly as retryable as a 503 — returning them as terminal made
		// half an eval run fall back to keyword over momentary dial errors.
		return nil, true, fmt.Errorf("embeddings request failed: %w", err)
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, false, fmt.Errorf("read embeddings response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return nil, retryable, &embeddingsStatusError{status: resp.StatusCode, reply: truncateForError(string(respBody))}
	}
	var decoded struct {
		Data []struct {
			Embedding []float64 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(respBody, &decoded); err != nil {
		return nil, false, fmt.Errorf("decode embeddings response: %w", err)
	}
	if len(decoded.Data) != 1 {
		return nil, false, fmt.Errorf("embeddings response carried %d data entries for 1 input", len(decoded.Data))
	}
	vector, err = c.fitDimensions(decoded.Data[0].Embedding)
	return vector, false, err
}

func (c *EmbeddingsClient) fitDimensions(embedding []float64) ([]float64, error) {
	if len(embedding) < c.dimensions {
		return nil, fmt.Errorf("embeddings endpoint returned a %d-dimension vector, want %d; SEARCH_EMBEDDINGS_DIMENSIONS must match the model's output (and the pgvector column timeline.search_hybrid indexes)", len(embedding), c.dimensions)
	}
	if len(embedding) > c.dimensions {
		// Servers that ignore the `dimensions` request parameter (several
		// self-hosted backends) return the model's native width. For
		// Matryoshka-trained models prefix truncation + L2 renormalization is
		// the defined way to shorten, and the Python indexing runner does the
		// same, so query and document vectors stay in the same space.
		embedding = embedding[:c.dimensions]
		embedding = normalize(embedding)
	}
	return embedding, nil
}

func normalize(vector []float64) []float64 {
	var norm float64
	for _, value := range vector {
		norm += value * value
	}
	if norm == 0 {
		norm = 1
	} else {
		norm = math.Sqrt(norm)
	}
	normalized := make([]float64, len(vector))
	for index, value := range vector {
		normalized[index] = value / norm
	}
	return normalized
}

func truncateForError(body string) string {
	body = strings.TrimSpace(body)
	const maxChars = 300
	if len(body) > maxChars {
		return body[:maxChars] + "..."
	}
	return body
}

// VectorLiteral renders a vector in pgvector's input syntax, e.g. "[0.1,-0.2]",
// suitable for binding as the text argument timeline.search_hybrid casts to
// vector.
func VectorLiteral(vector []float64) string {
	var out strings.Builder
	out.Grow(len(vector)*10 + 2)
	out.WriteByte('[')
	for i, value := range vector {
		if i > 0 {
			out.WriteByte(',')
		}
		out.WriteString(strconv.FormatFloat(value, 'f', -1, 64))
	}
	out.WriteByte(']')
	return out.String()
}
