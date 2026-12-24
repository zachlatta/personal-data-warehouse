// Package selfupdate fetches pdw-cli release artifacts through the warehouse
// app's proxy of the GitHub release (internal/clirelease), verifies them
// against the published SHA256SUMS, runs the new binary once (trial.go), and
// only then atomically replaces the running one. It never talks to GitHub
// itself: GitHub's API refuses many datacenter and agent-sandbox IPs, and a
// bootstrapped CLI runs on exactly those. The release artifact layout it
// expects:
//
//	pdw-cli_<version>_<goos>_<goarch>.tar.gz   (contains a single "pdw-cli" file)
//	SHA256SUMS                                 (lines of "<hex>  <filename>")
//
// Version strings use the GitHub tag form (e.g. "v1.2.3"). The package is
// platform-agnostic; the calling command supplies runtime.GOOS / runtime.GOARCH.
package selfupdate

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/clirelease"
)

const (
	binaryName     = "pdw-cli"
	checksumFile   = "SHA256SUMS"
	assetExtension = ".tar.gz"
)

// Release is the slimmed-down view of a release.
type Release struct {
	Version string
	Assets  []Asset
}

// Asset is one downloadable release artifact.
type Asset struct {
	Name        string
	DownloadURL string
	Size        int64
}

// Client reads releases from the warehouse app's release proxy.
type Client struct {
	appURL string
	http   *http.Client
	ua     string
}

// NewClient returns a Client for the warehouse app at appURL.
func NewClient(appURL string) *Client {
	return &Client{
		appURL: strings.TrimRight(appURL, "/"),
		http:   &http.Client{Timeout: 60 * time.Second},
		ua:     binaryName + "/selfupdate",
	}
}

// SetHTTPClient overrides the underlying *http.Client.
func (c *Client) SetHTTPClient(h *http.Client) {
	if h != nil {
		c.http = h
	}
}

// SetUserAgent overrides the User-Agent header.
func (c *Client) SetUserAgent(ua string) {
	if ua != "" {
		c.ua = ua
	}
}

// LatestRelease fetches the app's /cli/release/latest, which is GitHub's
// latest-release JSON with every download URL pointing back at the app.
func (c *Client) LatestRelease(ctx context.Context) (Release, error) {
	url := c.appURL + clirelease.LatestPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return Release{}, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", c.ua)
	resp, err := c.http.Do(req)
	if err != nil {
		return Release{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return Release{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return Release{}, fmt.Errorf("release metadata from %s: http %d: %s", url, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var payload struct {
		TagName string `json:"tag_name"`
		Assets  []struct {
			Name string `json:"name"`
			URL  string `json:"browser_download_url"`
			Size int64  `json:"size"`
		} `json:"assets"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return Release{}, fmt.Errorf("decode release: %w", err)
	}
	rel := Release{Version: payload.TagName}
	for _, a := range payload.Assets {
		rel.Assets = append(rel.Assets, Asset{Name: a.Name, DownloadURL: a.URL, Size: a.Size})
	}
	return rel, nil
}

// AssetName returns the conventional artifact name for a platform.
func AssetName(version, goos, goarch string) string {
	return binaryName + "_" + version + "_" + goos + "_" + goarch + assetExtension
}

// AssetFor returns the artifact matching the given goos/goarch suffix.
func (r Release) AssetFor(goos, goarch string) (Asset, bool) {
	suffix := "_" + goos + "_" + goarch + assetExtension
	for _, a := range r.Assets {
		if strings.HasSuffix(a.Name, suffix) {
			return a, true
		}
	}
	return Asset{}, false
}

// ChecksumAsset returns the SHA256SUMS asset.
func (r Release) ChecksumAsset() (Asset, bool) {
	for _, a := range r.Assets {
		if a.Name == checksumFile {
			return a, true
		}
	}
	return Asset{}, false
}

// FetchBinary downloads the platform tarball, verifies it against
// SHA256SUMS, extracts the single pdw-cli entry, and returns the bytes.
func (c *Client) FetchBinary(ctx context.Context, rel Release, goos, goarch string) ([]byte, error) {
	platformAsset, ok := rel.AssetFor(goos, goarch)
	if !ok {
		return nil, fmt.Errorf("no asset for %s/%s in release %s", goos, goarch, rel.Version)
	}
	sumsAsset, ok := rel.ChecksumAsset()
	if !ok {
		return nil, fmt.Errorf("release %s has no SHA256SUMS asset (checksum required)", rel.Version)
	}

	tarball, err := c.downloadBytes(ctx, platformAsset.DownloadURL)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", platformAsset.Name, err)
	}
	sums, err := c.downloadBytes(ctx, sumsAsset.DownloadURL)
	if err != nil {
		return nil, fmt.Errorf("download SHA256SUMS: %w", err)
	}

	wantHex, ok := lookupChecksum(string(sums), platformAsset.Name)
	if !ok {
		return nil, fmt.Errorf("checksum for %s not found in SHA256SUMS", platformAsset.Name)
	}
	got := sha256.Sum256(tarball)
	if !strings.EqualFold(hex.EncodeToString(got[:]), wantHex) {
		return nil, &RefusedError{Version: rel.Version, Reason: fmt.Sprintf("checksum mismatch for %s: got %s want %s", platformAsset.Name, hex.EncodeToString(got[:]), wantHex)}
	}

	bin, err := extractBinary(tarball)
	if err != nil {
		return nil, &RefusedError{Version: rel.Version, Reason: fmt.Sprintf("extract %s: %v", binaryName, err)}
	}
	return bin, nil
}

func (c *Client) downloadBytes(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", c.ua)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http %d", resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func lookupChecksum(sums, name string) (string, bool) {
	for _, line := range strings.Split(sums, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		// SHA256SUMS lines: "<hex>  <filename>" (or "<hex> *<filename>" with binary marker).
		fname := strings.TrimPrefix(fields[len(fields)-1], "*")
		if fname == name {
			return fields[0], true
		}
	}
	return "", false
}

func extractBinary(tgz []byte) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(tgz))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil, fmt.Errorf("tarball did not contain %s", binaryName)
		}
		if err != nil {
			return nil, err
		}
		base := filepath.Base(hdr.Name)
		if base == binaryName || base == binaryName+".exe" {
			return io.ReadAll(tr)
		}
	}
}

// ApplyUpdate writes newBinary next to targetPath, runs it once there
// (tryBinary), and renames it into place only if it starts and reports
// releaseVersion. Otherwise it returns a *RefusedError and the file at
// targetPath is the one that was there before. The os.Rename(2) call replaces
// the file even while the current process is running it (POSIX keeps the open
// inode alive until the running process exits).
//
// The bytes installed are exactly newBinary's, so a darwin build keeps the
// code signature that its Full Disk Access grant is tied to.
//
// warning is non-empty when the binary was installed without having been run.
func ApplyUpdate(targetPath string, newBinary []byte, releaseVersion string) (warning string, err error) {
	if strings.TrimSpace(targetPath) == "" {
		return "", fmt.Errorf("target path is required")
	}
	if len(newBinary) == 0 {
		return "", fmt.Errorf("new binary is empty")
	}
	// The trial runs in another directory, so a relative path would not do.
	targetPath, err = filepath.Abs(targetPath)
	if err != nil {
		return "", fmt.Errorf("resolve target: %w", err)
	}
	tmpPath, err := writeTemp(filepath.Dir(targetPath), newBinary, 0o755)
	if err != nil {
		return "", err
	}
	// Once renamed into place there is nothing left here to remove.
	defer func() { _ = os.Remove(tmpPath) }()

	// Tags are "pdw-cli/v1.2.3"; the binary prints "v1.2.3".
	version := releaseVersion[strings.LastIndex(releaseVersion, "/")+1:]
	err = tryBinary(tmpPath, version)
	if errors.Is(err, fs.ErrPermission) {
		return applyWithoutTemp(tmpPath, targetPath, version, err)
	}
	if err != nil {
		return "", &RefusedError{Version: version, Reason: err.Error()}
	}
	return "", rename(tmpPath, targetPath)
}

// linkFile is a variable so tests can play a filesystem without hard links.
var linkFile = os.Link

// applyWithoutTemp installs where the system will not run the temp file. The
// check must not pin such a device to its old version forever, and must not
// hand it a binary that cannot run either, so what is there now decides:
//
//   - The installed binary cannot run there (a noexec mount), or there is none:
//     nothing working is at risk, so install, and warn that it was not tried.
//   - The installed binary does run: the rule may be about file names, so give
//     the new binary the real name, try it there, and put the old file back if
//     it fails (keepAside). Each step is one atomic rename.
func applyWithoutTemp(tmpPath, targetPath, version string, denied error) (string, error) {
	installed := tryBinary(targetPath, version)
	if errors.Is(installed, fs.ErrPermission) || errors.Is(installed, fs.ErrNotExist) {
		if err := rename(tmpPath, targetPath); err != nil {
			return "", err
		}
		return fmt.Sprintf("installed without trying it first: programs cannot be run from %s", filepath.Dir(targetPath)), nil
	}
	backup, err := keepAside(targetPath, tmpPath+".old")
	if err != nil {
		return "", &RefusedError{Version: version, Reason: fmt.Sprintf("%v, and the old binary could not be kept aside to try it in place: %v", denied, err)}
	}
	if err := rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(backup)
		return "", err
	}
	if err := tryBinary(targetPath, version); err != nil {
		if restoreErr := os.Rename(backup, targetPath); restoreErr != nil {
			return "", fmt.Errorf("release %s does not work (%w) and the old binary could not be put back; it is at %s: %w", version, err, backup, restoreErr)
		}
		return "", &RefusedError{Version: version, Reason: err.Error()}
	}
	_ = os.Remove(backup)
	return "", nil
}

// keepAside gives the installed binary a second name beside it and returns that
// name. A hard link keeps the file itself, so what is put back is the same file.
// Where there are no hard links, it is a copy with the same bytes and mode:
// refusing instead would refuse every release to come as well.
func keepAside(targetPath, backup string) (string, error) {
	linkErr := linkFile(targetPath, backup)
	if linkErr == nil {
		return backup, nil
	}
	info, err := os.Stat(targetPath)
	if err != nil {
		return "", fmt.Errorf("%w; copy it: %w", linkErr, err)
	}
	contents, err := os.ReadFile(targetPath)
	if err != nil {
		return "", fmt.Errorf("%w; copy it: %w", linkErr, err)
	}
	backup, err = writeTemp(filepath.Dir(targetPath), contents, info.Mode())
	if err != nil {
		return "", fmt.Errorf("%w; copy it: %w", linkErr, err)
	}
	return backup, nil
}

// writeTemp writes a file to dir and flushes it to disk, so the bytes that pass
// the trial, or that are put back, are the bytes a power cut leaves behind.
func writeTemp(dir string, contents []byte, mode os.FileMode) (string, error) {
	tmp, err := os.CreateTemp(dir, ".pdw-cli.update.*")
	if err != nil {
		return "", fmt.Errorf("create temp: %w", err)
	}
	fail := func(step string, err error) (string, error) {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return "", fmt.Errorf("%s temp: %w", step, err)
	}
	if _, err := tmp.Write(contents); err != nil {
		return fail("write", err)
	}
	if err := tmp.Chmod(mode); err != nil {
		return fail("chmod", err)
	}
	if err := tmp.Sync(); err != nil {
		return fail("sync", err)
	}
	if err := tmp.Close(); err != nil {
		return fail("close", err)
	}
	return tmp.Name(), nil
}

func rename(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", from, to, err)
	}
	return nil
}

// ShouldUpdate reports whether `latest` is newer than `current`. Both strings
// may have a leading "v". An empty or non-semver `current` (e.g. "dev")
// always returns true so users on local builds can pull a real release.
// A non-semver `latest` is an error so we never overwrite with garbage.
func ShouldUpdate(current, latest string) (bool, error) {
	latestParts, err := parseSemver(latest)
	if err != nil {
		return false, fmt.Errorf("latest version %q: %w", latest, err)
	}
	currentParts, err := parseSemver(current)
	if err != nil {
		return true, nil
	}
	for i := 0; i < 3; i++ {
		if latestParts[i] > currentParts[i] {
			return true, nil
		}
		if latestParts[i] < currentParts[i] {
			return false, nil
		}
	}
	return false, nil
}

func parseSemver(v string) ([3]int, error) {
	var out [3]int
	v = strings.TrimSpace(v)
	// Releases are tagged "<series>/vX.Y.Z" in monorepos (e.g.
	// "pdw-cli/v0.1.0") to keep tag namespaces from colliding. Strip
	// anything up to and including the last "/".
	if i := strings.LastIndex(v, "/"); i >= 0 {
		v = v[i+1:]
	}
	v = strings.TrimPrefix(v, "v")
	if v == "" {
		return out, fmt.Errorf("empty")
	}
	// strip any pre-release / build metadata
	if i := strings.IndexAny(v, "-+"); i >= 0 {
		v = v[:i]
	}
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return out, fmt.Errorf("not semver (%q)", v)
	}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil {
			return out, fmt.Errorf("not semver: %w", err)
		}
		if n < 0 {
			return out, fmt.Errorf("negative component")
		}
		out[i] = n
	}
	return out, nil
}

// CurrentArch returns runtime.GOARCH; broken out for tests / overrides.
func CurrentArch() string { return runtime.GOARCH }

// CurrentOS returns runtime.GOOS; broken out for tests / overrides.
func CurrentOS() string { return runtime.GOOS }
