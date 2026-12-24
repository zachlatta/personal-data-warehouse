package screenguard

import (
	"bufio"
	"bytes"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/image/draw"
	_ "golang.org/x/image/webp"
)

// ErrUnavailable is a guard that cannot run at all (no working text recogniser
// on this host). The caller must refuse the file and let it be sent again, never
// store it and never record it as withheld.
var ErrUnavailable = errors.New("the screen guard cannot read images on this host")

// ErrBusy is returned when every guard slot remains busy past WaitTimeout.
// The caller should return HTTP 503 with Retry-After so the client retries
// cleanly instead of queuing until its HTTP timeout expires.
var ErrBusy = errors.New("the screen guard is busy; try again shortly")

// errToolFailed is a program that ran and gave up. Whether the image or the host
// is at fault, only a second image can tell.
var errToolFailed = errors.New("failed")

// errUndecodable is an image that cannot be read, however often it is tried.
var errUndecodable = errors.New("the image cannot be decoded")

// Guard checks screen images. Read finds the text in one.
type Guard struct {
	Read func(ctx context.Context, content []byte, mimeType string) ([]Segment, error)
	// Timeout bounds one image; an image that takes longer is withheld.
	Timeout time.Duration
	// WaitTimeout bounds how long a caller waits for a free slot before
	// returning ErrBusy.
	WaitTimeout time.Duration
	slots       chan struct{}
}

const (
	// DefaultTimeout is far above the slowest frame measured, so only a
	// pathological image reaches it.
	DefaultTimeout = 60 * time.Second
	// DefaultWaitTimeout keeps callers from sitting in an unbounded queue when
	// every slot is occupied, returning ErrBusy quickly so clients back off.
	DefaultWaitTimeout = 5 * time.Second
)

// NewGuard reads images with tesseract, at most parallel at a time.
func NewGuard(parallel int) *Guard {
	return &Guard{
		Read:        ReadImage,
		Timeout:     DefaultTimeout,
		WaitTimeout: DefaultWaitTimeout,
		slots:       make(chan struct{}, max(parallel, 1)),
	}
}

// CheckImage names the kinds of secret an image shows; none means it may be
// stored. An image that cannot be decoded, or takes too long, is Unreadable.
// An error means the check did not happen: nothing may be stored, and the
// sender should try again.
func (g *Guard) CheckImage(ctx context.Context, content []byte, mimeType string) ([]Kind, error) {
	if g == nil || g.Read == nil {
		return nil, ErrUnavailable
	}
	if g.slots != nil {
		wait := g.WaitTimeout
		if wait <= 0 {
			wait = DefaultWaitTimeout
		}
		timer := time.NewTimer(wait)
		select {
		case g.slots <- struct{}{}:
			timer.Stop()
			defer func() { <-g.slots }()
		case <-timer.C:
			return nil, ErrBusy
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
	timeout := g.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	readCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	segments, err := g.Read(readCtx, content, mimeType)
	switch {
	case err == nil:
		return Scan(segments), nil
	case ctx.Err() != nil: // the caller went away
		return nil, ctx.Err()
	case errors.Is(err, errUndecodable), readCtx.Err() != nil:
		return []Kind{Unreadable}, nil
	}
	return nil, err
}

// probe is a drawn screen showing "Password: plum7Orchard", an invented value.
//
//go:embed probe.heic
var probe []byte

// Available reports whether this host can check a screen, by checking one: the
// programs may be present and still lack a codec or the language data.
func Available(ctx context.Context) error {
	segments, err := read(ctx, probe, "image/heic")
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if !slices.Contains(Scan(segments), Password) {
		return fmt.Errorf("%w: a drawn screen was not read", ErrUnavailable)
	}
	return nil
}

const (
	tesseractTool = "tesseract"
	heifTool      = "heif-convert"

	// maxPixels refuses a decompression bomb. A 6K display is 20 megapixels.
	maxPixels = 80_000_000
	// Text on a 1x display is about 13 pixels tall and tesseract wants 30, so
	// an image whose long edge is under this is doubled.
	doubleUnder = 2300
	// minConfidence drops words tesseract itself disbelieves: icons and
	// photographs read as text.
	minConfidence = 20
)

// ReadImage finds the text in an image and where each run of it is. An image a
// program gives up on is undecodable, as long as the same programs still read the
// probe; otherwise the host is broken, and no image may be blamed for that.
func ReadImage(ctx context.Context, content []byte, mimeType string) ([]Segment, error) {
	segments, err := read(ctx, content, mimeType)
	if errors.Is(err, errToolFailed) && ctx.Err() == nil {
		if hostErr := Available(ctx); hostErr != nil {
			return nil, hostErr
		}
		return nil, errUndecodable
	}
	return segments, err
}

func read(ctx context.Context, content []byte, mimeType string) ([]Segment, error) {
	img, err := decode(ctx, content, mimeType)
	if err != nil {
		return nil, err
	}
	gray, scale := legible(img)
	var pgm bytes.Buffer
	size := gray.Bounds().Size()
	fmt.Fprintf(&pgm, "P5\n%d %d\n255\n", size.X, size.Y)
	for y := range size.Y {
		pgm.Write(gray.Pix[y*gray.Stride : y*gray.Stride+size.X])
	}
	// Page segmentation 11 finds sparse text wherever it is: a screen is not
	// a page, and the default drops isolated words such as a lone code.
	out, err := run(ctx, &pgm, tesseractTool, "stdin", "stdout", "-l", "eng", "--psm", "11", "--dpi", "192", "tsv")
	if err != nil {
		return nil, err
	}
	return segmentsFromTSV(out, scale), nil
}

func run(ctx context.Context, stdin *bytes.Buffer, name string, args ...string) ([]byte, error) {
	path, err := exec.LookPath(name)
	if err != nil {
		return nil, fmt.Errorf("%w: %s is not installed", ErrUnavailable, name)
	}
	cmd := exec.CommandContext(ctx, path, args...)
	// One thread each: the guard runs several images side by side instead.
	cmd.Env = append(os.Environ(), "OMP_THREAD_LIMIT=1")
	if stdin != nil {
		cmd.Stdin = stdin
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		// stderr is the tool's own message; it never holds recognised text.
		why := fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(tail(stderr.String(), 200)))
		if exit := new(exec.ExitError); errors.As(err, &exit) && exit.String() != "signal: killed" {
			return nil, fmt.Errorf("%w: %w", errToolFailed, why)
		}
		return nil, why // not started, or killed for memory: another try may do
	}
	return out, nil
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

func decode(ctx context.Context, content []byte, mimeType string) (image.Image, error) {
	if mimeType == "image/heic" || mimeType == "image/heif" || mimeType == "image/avif" {
		converted, err := heifToJPEG(ctx, content)
		if err != nil {
			return nil, err
		}
		content = converted
	}
	config, _, err := image.DecodeConfig(bytes.NewReader(content))
	if err != nil || config.Width <= 0 || config.Height <= 0 || config.Width > maxPixels/config.Height {
		return nil, errUndecodable
	}
	img, _, err := image.Decode(bytes.NewReader(content))
	if err != nil {
		return nil, errUndecodable
	}
	return img, nil
}

// heifToJPEG converts the Macs' HEIC and the old phone frames' AVIF, which Go
// cannot decode, through libheif. It only reads and writes files, so both live
// in a private directory for as long as the conversion takes.
func heifToJPEG(ctx context.Context, content []byte) ([]byte, error) {
	dir, err := os.MkdirTemp("", "pdw-screen-guard-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	in, out := filepath.Join(dir, "in.heif"), filepath.Join(dir, "out.jpg")
	if err := os.WriteFile(in, content, 0o600); err != nil {
		return nil, err
	}
	if _, err := run(ctx, nil, heifTool, "-q", "95", in, out); err != nil {
		return nil, err
	}
	converted, err := os.ReadFile(out)
	if err != nil {
		return nil, fmt.Errorf("%s: %w: it wrote nothing", heifTool, errToolFailed)
	}
	return converted, nil
}

// legible is the image in grey, doubled when its text would be too small, and
// the factor it was enlarged by.
func legible(img image.Image) (*image.Gray, int) {
	bounds := img.Bounds()
	scale := 1
	if max(bounds.Dx(), bounds.Dy()) < doubleUnder {
		scale = 2
	}
	gray := image.NewGray(image.Rect(0, 0, bounds.Dx(), bounds.Dy()))
	if frame, ok := img.(*image.YCbCr); ok {
		for y := range bounds.Dy() {
			from := frame.YOffset(bounds.Min.X, bounds.Min.Y+y)
			copy(gray.Pix[y*gray.Stride:], frame.Y[from:from+bounds.Dx()])
		}
	} else {
		draw.Draw(gray, gray.Bounds(), img, bounds.Min, draw.Src)
	}
	if scale == 1 {
		return gray, scale
	}
	doubled := image.NewGray(image.Rect(0, 0, bounds.Dx()*scale, bounds.Dy()*scale))
	draw.ApproxBiLinear.Scale(doubled, doubled.Bounds(), gray, gray.Bounds(), draw.Src, nil)
	return doubled, scale
}

type word struct {
	text string
	box  image.Rectangle
}

// segmentsFromTSV rebuilds the screen's lines from tesseract's words by where
// they are, not by tesseract's own blocks, which part a label from the value
// beside it: words on one row, split where a gap is wider than a space.
func segmentsFromTSV(tsv []byte, scale int) []Segment {
	var words []word
	lines := bufio.NewScanner(bytes.NewReader(tsv))
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		// level page block par line word left top width height conf text
		f := strings.SplitN(lines.Text(), "\t", 12)
		if len(f) != 12 || f[0] != "5" || strings.TrimSpace(f[11]) == "" {
			continue
		}
		var n [4]int
		for i := range n {
			n[i], _ = strconv.Atoi(f[6+i])
			n[i] /= scale
		}
		if confidence, err := strconv.ParseFloat(f[10], 64); err != nil || confidence < minConfidence {
			continue
		}
		words = append(words, word{text: strings.TrimSpace(f[11]), box: image.Rect(n[0], n[1], n[0]+n[2], n[1]+n[3])})
	}
	slices.SortStableFunc(words, func(a, b word) int {
		return (a.box.Min.Y + a.box.Max.Y) - (b.box.Min.Y + b.box.Max.Y)
	})
	rows := [][]word{}
	for _, w := range words {
		placed := false
		for i := len(rows) - 1; i >= 0 && i >= len(rows)-6; i-- {
			last := rows[i][len(rows[i])-1].box
			if 2*absInt((last.Min.Y+last.Max.Y)-(w.box.Min.Y+w.box.Max.Y)) <= max(min(last.Dy(), w.box.Dy()), 8)*2 {
				rows[i] = append(rows[i], w)
				placed = true
				break
			}
		}
		if !placed {
			rows = append(rows, []word{w})
		}
	}
	var segments []Segment
	for _, row := range rows {
		slices.SortStableFunc(row, func(a, b word) int { return a.box.Min.X - b.box.Min.X })
		current := Segment{Text: row[0].text, Box: row[0].box}
		for _, w := range row[1:] {
			if w.box.Min.X-current.Box.Max.X > max(min(w.box.Dy(), current.Box.Dy()), 8)*3/2 {
				segments = append(segments, current)
				current = Segment{Text: w.text, Box: w.box}
				continue
			}
			current.Text += " " + w.text
			current.Box = current.Box.Union(w.box)
		}
		segments = append(segments, current)
	}
	return segments
}
