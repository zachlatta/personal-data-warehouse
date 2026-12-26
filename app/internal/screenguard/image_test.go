package screenguard

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"image/png"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/image/font"
	"golang.org/x/image/font/gofont/goregular"
	"golang.org/x/image/font/opentype"
	"golang.org/x/image/math/fixed"
)

// These tests read drawn screens with the real text recogniser: a frame with
// no accessibility tree has nothing else to go by. Every value is invented.
// They need tesseract and heif-convert, as the app does (app/Dockerfile).

type drawn struct {
	x, y int // the baseline's start
	text string
}

type look struct {
	size       image.Point
	points     float64
	background color.Color
	ink        color.Color
}

var (
	phoneDark = look{image.Pt(1080, 2410), 42, color.Gray{Y: 18}, color.Gray{Y: 225}}
	macLight  = look{image.Pt(1440, 900), 13, color.Gray{Y: 246}, color.Gray{Y: 35}}
	macRetina = look{image.Pt(2880, 1800), 26, color.Gray{Y: 30}, color.Gray{Y: 215}}
)

var parsedTestFont = sync.OnceValues(func() (*opentype.Font, error) {
	return opentype.Parse(goregular.TTF)
})

func render(t *testing.T, l look, lines ...drawn) image.Image {
	t.Helper()
	parsed, err := parsedTestFont()
	if err != nil {
		t.Fatal(err)
	}
	face, err := opentype.NewFace(parsed, &opentype.FaceOptions{Size: l.points, DPI: 72, Hinting: font.HintingFull})
	if err != nil {
		t.Fatal(err)
	}
	img := image.NewRGBA(image.Rectangle{Max: l.size})
	draw.Draw(img, img.Bounds(), image.NewUniform(l.background), image.Point{}, draw.Src)
	for _, line := range lines {
		d := font.Drawer{Dst: img, Src: image.NewUniform(l.ink), Face: face, Dot: fixed.P(line.x, line.y)}
		d.DrawString(line.text)
	}
	return img
}

func asPNG(t *testing.T, img image.Image) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func check(t *testing.T, content []byte, mime string) []Kind {
	t.Helper()
	kinds, err := NewGuard(1).CheckImage(t.Context(), content, mime)
	if err != nil {
		t.Fatal(err)
	}
	return kinds
}

func TestCheckImageReadsScreensThatHaveNoTree(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		look  look
		lines []drawn
		want  []Kind
	}{
		"a password in a phone chat": {phoneDark, []drawn{
			{60, 400, "Here is the guest network for tonight"},
			{60, 470, "Wi-Fi: ExampleGuest"},
			{60, 540, "Password: plum7Orchard"},
			{60, 700, "Thanks, see you there"},
		}, []Kind{Password}},
		"a login code on a phone": {phoneDark, []drawn{
			{60, 400, "Example Bank"},
			{60, 480, "Your verification code is 482915."},
			{60, 550, "It expires in 10 minutes."},
		}, []Kind{LoginCode}},
		"a password on a 1x Mac display": {macLight, []drawn{
			{120, 140, "Example Portal"},
			{120, 200, "Username: user@example.com"},
			{120, 224, "Password: plum7Orchard"},
			{120, 280, "Rotate it once you are in."},
		}, []Kind{Password}},
		"an API key in a Mac settings table": {macRetina, []drawn{
			{200, 300, "Developer settings"},
			{200, 420, "API key"},
			{900, 420, "Zx9mQ2pL7vK4tR8wN3bC6yH1"},
			{200, 500, "Created"},
			{900, 500, "Yesterday"},
		}, []Kind{Token}},
		"an ordinary phone screen": {phoneDark, []drawn{
			{60, 400, "Settings"},
			{60, 480, "Password and accounts"},
			{60, 560, "Forgot your password?"},
			{60, 640, "Reset it from the sign-in page"},
			{60, 760, "Order 4829153 has shipped"},
		}, nil},
		"an ordinary Mac screen": {macLight, []drawn{
			{120, 140, "Notes from the design review"},
			{120, 170, "The password form needs a clearer error"},
			{120, 200, "Next review at 14:30 on Tuesday"},
		}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := check(t, asPNG(t, render(t, tc.look, tc.lines...)), "image/png"); !slices.Equal(got, tc.want) {
				t.Errorf("kinds = %v, want %v", got, tc.want)
			}
		})
	}
}

// The Macs write HEIC, which Go cannot decode.
func TestCheckImageReadsAMacsHEIC(t *testing.T) {
	t.Parallel()
	t.Run("valid", func(t *testing.T) {
		t.Parallel()
		if got := check(t, probe, "image/heic"); !slices.Equal(got, []Kind{Password}) {
			t.Fatalf("kinds = %v, want a password", got)
		}
	})
	t.Run("cut short", func(t *testing.T) {
		t.Parallel()
		if got := check(t, probe[:len(probe)/2], "image/heic"); !slices.Equal(got, []Kind{Unreadable}) {
			t.Fatalf("cut short: kinds = %v, want unreadable", got)
		}
	})
}

func TestCheckImageWithholdsWhatItCannotRead(t *testing.T) {
	t.Parallel()
	whole := asPNG(t, render(t, macLight, drawn{120, 140, "Example"}))
	// 60,000 x 60,000 pixels in the header of a few bytes.
	bomb := bytes.Clone(whole)
	copy(bomb[16:24], []byte{0, 0, 0xea, 0x60, 0, 0, 0xea, 0x60})
	for name, content := range map[string][]byte{
		"not an image":  []byte("pixels"),
		"empty":         nil,
		"cut short":     whole[:len(whole)/2],
		"far too large": bomb,
	} {
		if got := check(t, content, "image/png"); !slices.Equal(got, []Kind{Unreadable}) {
			t.Errorf("%s: kinds = %v, want unreadable", name, got)
		}
	}
}

func TestCheckImageWithholdsAnImageThatTakesTooLong(t *testing.T) {
	t.Parallel()
	guard := &Guard{Timeout: time.Millisecond, Read: func(ctx context.Context, _ []byte, _ string) ([]Segment, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	if got, err := guard.CheckImage(t.Context(), nil, "image/png"); err != nil || !slices.Equal(got, []Kind{Unreadable}) {
		t.Fatalf("kinds = %v, %v", got, err)
	}
	// The caller going away is not a verdict.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := guard.CheckImage(ctx, nil, "image/png"); err == nil {
		t.Fatalf("a cancelled check answered %v", got)
	}
}

// A guard that cannot run must never read as a clean screen, nor as a secret.
func TestCheckImageFailsWhenItCannotRun(t *testing.T) {
	content := asPNG(t, render(t, macLight, drawn{120, 140, "Example"}))
	for name, guard := range map[string]*Guard{
		"no guard":       nil,
		"no reader":      {},
		"a failing tool": {Read: func(context.Context, []byte, string) ([]Segment, error) { return nil, errors.New("exit status 1") }},
	} {
		if got, err := guard.CheckImage(t.Context(), content, "image/png"); err == nil || got != nil {
			t.Errorf("%s: kinds = %v, %v", name, got, err)
		}
	}
	if err := Available(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Programs that are there and always give up: a codec or the language data
	// is missing. The images are not to blame.
	broken := t.TempDir()
	for _, tool := range []string{tesseractTool, heifTool} {
		if err := os.WriteFile(filepath.Join(broken, tool), []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", broken)
	for mime, image := range map[string][]byte{"image/png": content, "image/heic": probe} {
		if got, err := NewGuard(1).CheckImage(t.Context(), image, mime); !errors.Is(err, ErrUnavailable) || got != nil {
			t.Errorf("%s with a broken tool: kinds = %v, %v", mime, got, err)
		}
	}
	t.Setenv("PATH", t.TempDir())
	for _, mime := range []string{"image/png", "image/heic"} {
		if got, err := NewGuard(1).CheckImage(t.Context(), content, mime); !errors.Is(err, ErrUnavailable) || got != nil {
			t.Errorf("%s without its tool: kinds = %v, %v", mime, got, err)
		}
	}
	if err := Available(t.Context()); !errors.Is(err, ErrUnavailable) {
		t.Errorf("Available = %v", err)
	}
}

func TestLegibleReadsGreyAndColourAlike(t *testing.T) {
	t.Parallel()
	small := render(t, look{image.Pt(300, 120), 20, color.White, color.Black}, drawn{20, 60, "Example"})
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, small, &jpeg.Options{Quality: 95}); err != nil {
		t.Fatal(err)
	}
	photo, err := jpeg.Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	for name, img := range map[string]image.Image{"rgba": small, "ycbcr": photo} {
		gray, scale := legible(img)
		if scale != 2 || gray.Bounds() != image.Rect(0, 0, 600, 240) || gray.GrayAt(5, 5).Y < 250 {
			t.Errorf("%s: scale = %d, bounds = %v, corner = %v", name, scale, gray.Bounds(), gray.GrayAt(5, 5))
		}
	}
	if gray, scale := legible(image.NewGray(image.Rect(0, 0, doubleUnder, 10))); scale != 1 || gray.Bounds().Dx() != doubleUnder {
		t.Errorf("a large screen was enlarged by %d", scale)
	}
}

func TestCheckImageReturnsErrBusyQuicklyWhenAllSlotsAreSaturated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{}, 2)
		release := make(chan struct{})
		guard := &Guard{
			Timeout:     5 * time.Second,
			WaitTimeout: 25 * time.Millisecond,
			slots:       make(chan struct{}, 2),
			Read: func(ctx context.Context, _ []byte, _ string) ([]Segment, error) {
				started <- struct{}{}
				select {
				case <-release:
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}

		done := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := guard.CheckImage(t.Context(), nil, "image/png")
				done <- err
			}()
		}
		<-started
		<-started

		// All slots are held: a third caller must return ErrBusy promptly instead of
		// waiting unboundedly for the in-flight reads to finish.
		begin := time.Now()
		kinds, err := guard.CheckImage(t.Context(), nil, "image/png")
		elapsed := time.Since(begin)
		if !errors.Is(err, ErrBusy) || kinds != nil {
			t.Fatalf("saturated CheckImage = (%v, %v), want (nil, ErrBusy)", kinds, err)
		}
		if elapsed != guard.WaitTimeout {
			t.Fatalf("saturated CheckImage waited %v, want ErrBusy after %v", elapsed, guard.WaitTimeout)
		}

		close(release)
		for range 2 {
			if err := <-done; err != nil {
				t.Fatalf("in-flight CheckImage failed: %v", err)
			}
		}

		// Once slots drain, a subsequent call succeeds cleanly.
		if kinds, err := guard.CheckImage(t.Context(), nil, "image/png"); err != nil || len(kinds) != 0 {
			t.Fatalf("post-drain CheckImage = (%v, %v), want (empty, nil)", kinds, err)
		}
	})
}
