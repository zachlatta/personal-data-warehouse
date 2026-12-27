package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	pdwauth "github.com/zachlatta/personal-data-warehouse/app/internal/auth"
	"github.com/zachlatta/personal-data-warehouse/app/internal/objectstore"
	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

// fakeObjectStore implements objectstore.ObjectStore for the get_object tool
// test. Only the read methods the tool uses are meaningful; the rest return
// ErrNotImplemented.
type fakeObjectStore struct {
	meta       objectstore.ObjectMetadata
	content    []byte
	notFound   bool
	getCalled  bool
	metaCalled bool
}

func (f *fakeObjectStore) Backend() string { return "google_drive" }
func (f *fakeObjectStore) HasBlob(context.Context, string) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) HasMetadata(context.Context, string) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) HasObject(context.Context, string, string, string) (bool, error) {
	return false, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) Presence(context.Context, string) (objectstore.ObjectPresence, error) {
	return objectstore.ObjectPresence{}, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) PutFile(context.Context, objectstore.PutFileInput) (objectstore.StoredObject, error) {
	return objectstore.StoredObject{}, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) PutJSON(context.Context, objectstore.PutJSONInput) (objectstore.StoredObject, error) {
	return objectstore.StoredObject{}, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) GetObject(context.Context, objectstore.StoredObject) ([]byte, error) {
	f.getCalled = true
	if f.notFound {
		return nil, objectstore.ErrNotFound
	}
	return f.content, nil
}
func (f *fakeObjectStore) ObjectExists(context.Context, objectstore.StoredObject) (bool, error) {
	return !f.notFound, nil
}
func (f *fakeObjectStore) DeleteObject(context.Context, objectstore.StoredObject) error {
	return objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) GetMetadata(context.Context, objectstore.StoredObject) (objectstore.ObjectMetadata, error) {
	f.metaCalled = true
	if f.notFound {
		return objectstore.ObjectMetadata{}, objectstore.ErrNotFound
	}
	return f.meta, nil
}
func (f *fakeObjectStore) GetShareURL(context.Context, objectstore.StoredObject) (string, error) {
	return f.meta.StorageURL, nil
}
func (f *fakeObjectStore) ListObjects(context.Context, objectstore.ListQuery) ([]objectstore.ObjectListing, error) {
	return nil, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) FindObject(context.Context, objectstore.ListQuery) (*objectstore.ObjectListing, error) {
	return nil, objectstore.ErrNotImplemented
}
func (f *fakeObjectStore) MoveObject(context.Context, objectstore.StoredObject, string, map[string]string) (objectstore.StoredObject, error) {
	return objectstore.StoredObject{}, objectstore.ErrNotImplemented
}

const objectsTestBaseURL = "http://example.test"

var objectsTestNow = time.Unix(1_700_000_000, 0)

const objectsTestSecret = "0123456789abcdef0123456789abcdef"

func objectsTestSigner() *pdwauth.Service {
	return pdwauth.NewService([]byte(objectsTestSecret), func() time.Time { return objectsTestNow })
}

func invokeGetObject(t *testing.T, store objectstore.ObjectStore, in getObjectInput) getObjectOutput {
	return invokeGetObjectWithDrive(t, store, nil, in)
}

func invokeGetObjectWithDrive(t *testing.T, store objectstore.ObjectStore, driveStores map[string]objectstore.ObjectStore, in getObjectInput) getObjectOutput {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal input: %v", err)
	}
	tl := getObjectTool(store, driveStores, objectsTestSigner(), objectsTestBaseURL, time.Hour, func() time.Time { return objectsTestNow })
	out, isErr, err := tl.Invoke(context.Background(), raw)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	result, ok := out.(getObjectOutput)
	if !ok {
		t.Fatalf("unexpected output type %T", out)
	}
	if result.Error != "" && !isErr {
		t.Fatalf("error output not flagged as error: %+v", result)
	}
	return result
}

func TestGetObjectToolReturnsSignedDownloadURL(t *testing.T) {
	t.Parallel()
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid", ContentType: "audio/mp4",
			SizeBytes: 4, ContentSHA256: "sha", Filename: "memo.m4a", StorageURL: "https://drive/fid",
		},
		content: []byte("data"),
	}
	out := invokeGetObject(t, store, getObjectInput{StorageFileID: "fid", StorageKey: "k"})
	if !out.Exists || out.ContentType != "audio/mp4" || out.Filename != "memo.m4a" {
		t.Fatalf("unexpected metadata: %+v", out)
	}
	if store.getCalled {
		t.Fatal("tool must not download object content")
	}
	wantExp := objectsTestNow.Add(time.Hour)
	if out.ExpiresAt != wantExp.UTC().Format(time.RFC3339) {
		t.Fatalf("unexpected expires_at: %q", out.ExpiresAt)
	}
	if !strings.HasPrefix(out.DownloadURL, objectsTestBaseURL+"/objects/fid?") {
		t.Fatalf("unexpected download_url: %q", out.DownloadURL)
	}
	parsed, err := url.Parse(out.DownloadURL)
	if err != nil {
		t.Fatalf("parse download_url: %v", err)
	}
	if got := parsed.Query().Get("exp"); got != strconv.FormatInt(wantExp.Unix(), 10) {
		t.Fatalf("unexpected exp: %q", got)
	}
	if err := objectsTestSigner().VerifyObjectDownload("fid", "", parsed.Query().Get("exp"), parsed.Query().Get("sig")); err != nil {
		t.Fatalf("signature does not verify: %v", err)
	}
}

// The public hostname sits behind Cloudflare, which rejects Python urllib's
// default User-Agent with HTTP 403 before the app sees the request. Measured
// 2026-09-09 on a fresh link: urllib 403, curl/requests/wget/Go 200. A model
// reading a 403 concludes the link is broken, so every download_url travels
// with the hint that names the client, and the hint says the link is valid.
func TestGetObjectToolAttachesUserAgentHintToDownloadURL(t *testing.T) {
	t.Parallel()
	store := &fakeObjectStore{
		meta:    objectstore.ObjectMetadata{Backend: "google_drive", StorageFileID: "fid", ContentType: "application/pdf"},
		content: []byte("%PDF"),
	}
	out := invokeGetObject(t, store, getObjectInput{StorageFileID: "fid"})
	if out.DownloadURL == "" {
		t.Fatalf("expected a download_url: %+v", out)
	}
	for _, want := range []string{"Python-urllib", "403", "curl", "still valid"} {
		if !strings.Contains(out.Hint, want) {
			t.Fatalf("hint must mention %q: %q", want, out.Hint)
		}
	}
	if !strings.Contains(getObjectDescription, "urllib") {
		t.Fatalf("tool description must warn about urllib before the link is minted: %q", getObjectDescription)
	}
	missing := invokeGetObject(t, &fakeObjectStore{notFound: true}, getObjectInput{StorageFileID: "gone"})
	if missing.Hint != "" {
		t.Fatalf("no download_url means no download hint: %+v", missing)
	}
}

func TestGetObjectToolReportsGoogleNativeDocAsDocx(t *testing.T) {
	t.Parallel()
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "doc", ContentType: "application/vnd.google-apps.document",
			Filename: "MOU <Draft>", StorageURL: "https://drive/doc",
		},
	}
	out := invokeGetObject(t, store, getObjectInput{StorageFileID: "doc"})
	if got, want := out.ContentType, "application/vnd.openxmlformats-officedocument.wordprocessingml.document"; got != want {
		t.Fatalf("ContentType = %q, want %q", got, want)
	}
	if got, want := out.Filename, "MOU <Draft>.docx"; got != want {
		t.Fatalf("Filename = %q, want %q", got, want)
	}
}

func TestGetObjectToolRoutesDriveSourceByAccount(t *testing.T) {
	t.Parallel()
	primary := &fakeObjectStore{meta: objectstore.ObjectMetadata{Backend: "google_drive"}}
	driveStore := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "DRIVEID", ContentType: "application/pdf",
			SizeBytes: 9, Filename: "doc.pdf", StorageURL: "https://drive/DRIVEID",
		},
		content: []byte("pdfbytes"),
	}
	driveStores := map[string]objectstore.ObjectStore{"zach@hackclub.com": driveStore}

	out := invokeGetObjectWithDrive(t, primary, driveStores, getObjectInput{
		StorageFileID: "DRIVEID", StorageBackend: "google_drive_source", Account: "zach@hackclub.com",
	})
	if !out.Exists || out.Filename != "doc.pdf" {
		t.Fatalf("unexpected metadata: %+v", out)
	}
	if primary.metaCalled {
		t.Fatal("primary store must not be consulted for a drive-source file")
	}
	parsed, err := url.Parse(out.DownloadURL)
	if err != nil {
		t.Fatalf("parse download_url: %v", err)
	}
	if got := parsed.Query().Get("account"); got != "zach@hackclub.com" {
		t.Fatalf("download_url missing account: %q", out.DownloadURL)
	}
	// The link is bound to the account and verifies only with it.
	q := parsed.Query()
	if err := objectsTestSigner().VerifyObjectDownload("DRIVEID", "zach@hackclub.com", q.Get("exp"), q.Get("sig")); err != nil {
		t.Fatalf("account-bound signature does not verify: %v", err)
	}
	if err := objectsTestSigner().VerifyObjectDownload("DRIVEID", "", q.Get("exp"), q.Get("sig")); err == nil {
		t.Fatal("expected account-bound link to fail without account")
	}
}

func TestGetObjectToolDriveSourceDoesNotLeakStoreToNextInvocation(t *testing.T) {
	t.Parallel()
	primary := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid", ContentType: "text/plain",
			SizeBytes: 7, Filename: "primary.txt",
		},
	}
	driveStore := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "DRIVEID", ContentType: "text/plain",
			SizeBytes: 5, Filename: "drive.txt",
		},
	}
	tl := getObjectTool(
		primary,
		map[string]objectstore.ObjectStore{"zach@hackclub.com": driveStore},
		objectsTestSigner(),
		objectsTestBaseURL,
		time.Hour,
		func() time.Time { return objectsTestNow },
	)
	invoke := func(in getObjectInput) getObjectOutput {
		t.Helper()
		raw, err := json.Marshal(in)
		if err != nil {
			t.Fatalf("marshal input: %v", err)
		}
		out, _, err := tl.Invoke(context.Background(), raw)
		if err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		result, ok := out.(getObjectOutput)
		if !ok {
			t.Fatalf("unexpected output type %T", out)
		}
		return result
	}

	driveOut := invoke(getObjectInput{
		StorageFileID: "DRIVEID", StorageBackend: "google_drive_source", Account: "zach@hackclub.com",
	})
	if !driveOut.Exists || driveOut.Filename != "drive.txt" {
		t.Fatalf("unexpected drive output: %+v", driveOut)
	}
	if primary.metaCalled {
		t.Fatal("primary store must not be consulted for drive-source invocation")
	}

	primaryOut := invoke(getObjectInput{StorageFileID: "fid"})
	if !primaryOut.Exists || primaryOut.Filename != "primary.txt" {
		t.Fatalf("unexpected primary output after drive-source invocation: %+v", primaryOut)
	}
	if !primary.metaCalled {
		t.Fatal("primary store was not consulted for normal invocation")
	}
}

func TestGetObjectToolUnknownDriveAccount(t *testing.T) {
	t.Parallel()
	primary := &fakeObjectStore{meta: objectstore.ObjectMetadata{Backend: "google_drive"}}
	out := invokeGetObjectWithDrive(t, primary, map[string]objectstore.ObjectStore{}, getObjectInput{
		StorageFileID: "DRIVEID", StorageBackend: "google_drive_source", Account: "nobody@nowhere.com",
	})
	if out.Error == "" {
		t.Fatal("expected error for unknown drive account")
	}
}

func TestGetObjectToolReportsBackendFromMetadata(t *testing.T) {
	t.Parallel()
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "slack", StorageFileID: "F0123ABCDEF", ContentType: "image/png",
			SizeBytes: 10, Filename: "screenshot.png",
		},
	}
	out := invokeGetObject(t, store, getObjectInput{StorageFileID: "F0123ABCDEF"})
	if !out.Exists || out.Backend != "slack" {
		t.Fatalf("unexpected output: %+v", out)
	}
	if !strings.HasPrefix(out.DownloadURL, objectsTestBaseURL+"/objects/F0123ABCDEF?") {
		t.Fatalf("unexpected download_url: %q", out.DownloadURL)
	}
}

func TestGetObjectToolMissingObject(t *testing.T) {
	t.Parallel()
	out := invokeGetObject(t, &fakeObjectStore{notFound: true}, getObjectInput{StorageFileID: "gone"})
	if out.Exists {
		t.Fatalf("expected exists=false: %+v", out)
	}
	if out.DownloadURL != "" {
		t.Fatalf("expected no download_url for missing object: %+v", out)
	}
}

func TestGetObjectToolRequiresFileID(t *testing.T) {
	t.Parallel()
	out := invokeGetObject(t, &fakeObjectStore{}, getObjectInput{})
	if out.Error == "" {
		t.Fatalf("expected error for missing storage_file_id")
	}
}

func TestGetObjectAnswersAMutationRequestIDWithItsStatusQuery(t *testing.T) {
	t.Parallel()
	tl := getObjectTool(nil, nil, objectsTestSigner(), objectsTestBaseURL, time.Hour, func() time.Time { return objectsTestNow })
	_, _, err := tl.Invoke(context.Background(), json.RawMessage(`{"storage_file_id":"req_example"}`))
	if err == nil || !strings.Contains(err.Error(), "WHERE id = 'req_example'") {
		t.Fatal(err)
	}
}

func TestGetObjectToolBlocksExternalSlackFileAndDoesNotMintDownloadURL(t *testing.T) {
	t.Parallel()
	const fileID = "F0123ABCDEF"
	fake := &slackAPIFake{
		fileID:     fileID,
		urlPrivate: "https://external.example/secret-doc.pdf",
		isExternal: true,
		mode:       "external",
		content:    []byte("should-never-fetch"),
	}
	slackStore := objectstore.NewSlackFileStore(objectstore.SlackFileStoreOptions{
		Tokens:     []string{"tok"},
		HTTPClient: fake,
	})
	store := objectstore.WithSlackFiles(&fakeObjectStore{notFound: true}, slackStore)
	out := invokeGetObject(t, store, getObjectInput{StorageFileID: fileID})
	if out.Error == "" || !strings.Contains(out.Error, "blocked:external") {
		t.Fatalf("expected blocked:external error, got %+v", out)
	}
	if out.DownloadURL != "" {
		t.Fatalf("must not mint download_url for blocked Slack file: %+v", out)
	}
	if strings.Contains(out.Error, "external.example") {
		t.Fatalf("error leaked host/URL: %q", out.Error)
	}
	if fake.downloadCalls != 0 {
		t.Fatalf("downloadCalls = %d, want 0", fake.downloadCalls)
	}
}

func invokeGetObjectMCP(t *testing.T, store objectstore.ObjectStore, in getObjectInput) getObjectOutput {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal input: %v", err)
	}
	tl := getObjectTool(store, nil, objectsTestSigner(), objectsTestBaseURL, time.Hour, func() time.Time { return objectsTestNow })
	out, isErr, err := tl.Invoke(tool.WithMCPContext(context.Background()), raw)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	result, ok := out.(getObjectOutput)
	if !ok {
		t.Fatalf("unexpected output type %T", out)
	}
	if result.Error != "" && !isErr {
		t.Fatalf("error output not flagged as error: %+v", result)
	}
	return result
}

func makeTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := range h {
		for x := range w {
			img.SetRGBA(x, y, color.RGBA{R: uint8(x % 256), G: uint8(y % 256), B: 128, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestGetObjectToolInlineReturnsMCPImageContentForPNG(t *testing.T) {
	t.Parallel()
	pngBytes := makeTestPNG(t, 64, 48)
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid-png", ContentType: "image/png",
			SizeBytes: int64(len(pngBytes)), ContentSHA256: "sha-png", Filename: "shot.png",
		},
		content: pngBytes,
	}
	out := invokeGetObjectMCP(t, store, getObjectInput{StorageFileID: "fid-png", Inline: true})
	if out.Error != "" || !store.getCalled {
		t.Fatalf("expected inline fetch, got out=%+v getCalled=%v", out, store.getCalled)
	}
	res := out.MCPCallToolResult(false)
	if len(res.Content) != 2 {
		t.Fatalf("expected 2 MCP content blocks (text + image), got %d", len(res.Content))
	}
	img, ok := res.Content[1].(*mcp.ImageContent)
	if !ok {
		t.Fatalf("second block is %T, want *mcp.ImageContent", res.Content[1])
	}
	if img.MIMEType != "image/png" || !bytes.Equal(img.Data, pngBytes) {
		t.Fatalf("unexpected image content: mime=%q len=%d", img.MIMEType, len(img.Data))
	}
}

func TestGetObjectToolInlineDownscalesLargePNGToJPEG(t *testing.T) {
	t.Parallel()
	pngBytes := makeTestPNG(t, 2400, 1200)
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid-big-png", ContentType: "image/png",
			SizeBytes: int64(len(pngBytes)), ContentSHA256: "sha-big", Filename: "retina.png",
		},
		content: pngBytes,
	}
	out := invokeGetObjectMCP(t, store, getObjectInput{StorageFileID: "fid-big-png", Inline: true})
	if out.Error != "" || !store.getCalled {
		t.Fatalf("expected inline fetch, got out=%+v", out)
	}
	res := out.MCPCallToolResult(false)
	if len(res.Content) != 2 {
		t.Fatalf("expected 2 MCP content blocks, got %d", len(res.Content))
	}
	imgBlock, ok := res.Content[1].(*mcp.ImageContent)
	if !ok {
		t.Fatalf("second block is %T, want *mcp.ImageContent", res.Content[1])
	}
	if imgBlock.MIMEType != "image/jpeg" {
		t.Fatalf("expected resized image/jpeg, got %q", imgBlock.MIMEType)
	}
	cfg, err := jpeg.DecodeConfig(bytes.NewReader(imgBlock.Data))
	if err != nil {
		t.Fatalf("decode resized jpeg: %v", err)
	}
	if cfg.Width != maxInlineImageEdge || cfg.Height != maxInlineImageEdge/2 {
		t.Fatalf("expected %dx%d, got %dx%d", maxInlineImageEdge, maxInlineImageEdge/2, cfg.Width, cfg.Height)
	}
}

func TestGetObjectToolInlineIgnoredOverHTTPCLI(t *testing.T) {
	t.Parallel()
	pngBytes := makeTestPNG(t, 32, 32)
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid-http", ContentType: "image/png",
			SizeBytes: int64(len(pngBytes)), ContentSHA256: "sha-http", Filename: "shot.png",
		},
		content: pngBytes,
	}
	out := invokeGetObject(t, store, getObjectInput{StorageFileID: "fid-http", Inline: true})
	if store.getCalled {
		t.Fatal("HTTP/CLI invocation must not fetch object bytes when inline=true")
	}
	if !strings.Contains(out.Hint, "--save") {
		t.Fatalf("expected --save hint on HTTP/CLI inline, got %q", out.Hint)
	}
}

func TestGetObjectToolInlineHEICReturnsPreviewHintNotImageContent(t *testing.T) {
	t.Parallel()
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid-heic", ContentType: "image/heic",
			SizeBytes: 500000, ContentSHA256: "sha-heic", Filename: "frame.heic",
		},
		content: []byte("heic"),
	}
	out := invokeGetObjectMCP(t, store, getObjectInput{StorageFileID: "fid-heic", Inline: true})
	if out.Error != "" || store.getCalled {
		t.Fatalf("HEIC inline should not fetch bytes, got out=%+v getCalled=%v", out, store.getCalled)
	}
	if !strings.Contains(out.Hint, "preview_storage_file_id") || !strings.Contains(out.Hint, "--save") {
		t.Fatalf("expected preview_storage_file_id and --save hint for HEIC, got %q", out.Hint)
	}
	res := out.MCPCallToolResult(false)
	if len(res.Content) != 1 {
		t.Fatalf("expected 1 MCP content block for HEIC, got %d", len(res.Content))
	}
}

// makePNGHeaderOnly constructs a valid PNG signature + IHDR chunk with the
// given dimensions (~33 bytes) so image.DecodeConfig reads the dimensions
// without allocating a huge image in the test.
func makePNGHeaderOnly(w, h uint32) []byte {
	var buf bytes.Buffer
	buf.Write([]byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	var ihdr [13]byte
	binary.BigEndian.PutUint32(ihdr[0:4], w)
	binary.BigEndian.PutUint32(ihdr[4:8], h)
	ihdr[8] = 8 // bit depth
	ihdr[9] = 2 // RGB
	var chunk bytes.Buffer
	chunk.WriteString("IHDR")
	chunk.Write(ihdr[:])
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(ihdr)))
	buf.Write(lenBuf[:])
	buf.Write(chunk.Bytes())
	var crcBuf [4]byte
	binary.BigEndian.PutUint32(crcBuf[:], crc32.ChecksumIEEE(chunk.Bytes()))
	buf.Write(crcBuf[:])
	return buf.Bytes()
}

func TestGetObjectToolInlineRefusesImageAbovePixelBudget(t *testing.T) {
	t.Parallel()
	bombPNG := makePNGHeaderOnly(10_000, 6_000) // 60 MP > 50 MP cap, only 33 bytes
	store := &fakeObjectStore{
		meta: objectstore.ObjectMetadata{
			Backend: "google_drive", StorageFileID: "fid-bomb", ContentType: "image/png",
			SizeBytes: int64(len(bombPNG)), ContentSHA256: "sha-bomb", Filename: "huge.png",
		},
		content: bombPNG,
	}
	out := invokeGetObjectMCP(t, store, getObjectInput{StorageFileID: "fid-bomb", Inline: true})
	if out.Error != "" {
		t.Fatalf("expected soft hint rather than hard error, got %+v", out)
	}
	if !strings.Contains(out.Hint, "50 MP") || !strings.Contains(out.Hint, "preview_storage_file_id") || !strings.Contains(out.Hint, "thumbnail_storage_file_id") {
		t.Fatalf("expected 50 MP + preview/thumbnail hint, got %q", out.Hint)
	}
	res := out.MCPCallToolResult(false)
	if len(res.Content) != 1 {
		t.Fatalf("expected 1 MCP content block (refused decode), got %d", len(res.Content))
	}
}
