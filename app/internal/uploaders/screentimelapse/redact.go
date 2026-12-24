package screentimelapse

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"image"
	"regexp"
	"strconv"
	"strings"

	"github.com/zachlatta/personal-data-warehouse/app/internal/axtree"
)

// The card guard. A moment whose accessibility tree holds a payment card
// number is never sent as written: the tree goes up with the number replaced,
// a screenshot whose display the hit can be placed on exactly goes up with a
// red box over the number and the card's other fields, and every other
// screenshot of the moment is withheld. The tree only sees the frontmost app,
// so a screen the box does not touch may show the card in pixels alone (on
// 2026-10-21 the full card was on the second display while the tree had it in
// a checkout form on the first).

const cardReason = "card number in accessibility tree"

const redactedCardNumber = "[redacted card number]"

// cardGroupings are the separated layouts a card number is printed or typed
// in. A run of digit groups is checked only in these shapes, so a line of
// spaced figures in a terminal or spreadsheet does not offer every span of it
// to Luhn.
var cardGroupings = [][]int{
	{4, 4, 4, 4},    // 16: Visa, Mastercard, Discover
	{4, 6, 5},       // 15: Amex
	{4, 4, 4, 4, 3}, // 19: Visa, Discover
	{4, 3, 3, 3},    // 13: Visa
}

// findCardNumbers returns the byte spans of payment card numbers in text: 13
// to 19 digits, unbroken or in a card grouping joined by single spaces or
// dashes, that pass Luhn and carry a known issuer prefix for their length.
func findCardNumbers(text string) [][2]int {
	var spans [][2]int
	for i := 0; i < len(text); {
		if !isDigit(text[i]) || (i > 0 && isDigit(text[i-1])) {
			i++
			continue
		}
		groups := digitGroups(text, i)
		end := groups[len(groups)-1][1]
		if bounded(text, i, end) {
			spans = append(spans, cardSpans(text, groups)...)
		}
		i = end
	}
	return mergeSpans(spans)
}

// digitGroups reads the run of digit groups starting at start, each group
// joined to the next by exactly one space or dash.
func digitGroups(text string, start int) [][2]int {
	var groups [][2]int
	i := start
	for {
		j := i
		for j < len(text) && isDigit(text[j]) {
			j++
		}
		groups = append(groups, [2]int{i, j})
		if j+1 < len(text) && (text[j] == ' ' || text[j] == '-') && isDigit(text[j+1]) {
			i = j + 1
			continue
		}
		return groups
	}
}

// bounded is false for a run glued to a word ("id4111..."), unless the letter
// is a JSON escape ("\n4111..."), and for a URL path segment: a 19-digit
// Instagram story id passed Luhn with a Visa prefix in a 2026-10-25 tree.
func bounded(text string, start, end int) bool {
	if start > 0 && isLetter(text[start-1]) && !(start > 1 && text[start-2] == '\\') {
		return false
	}
	if start > 0 && text[start-1] == '/' {
		return false
	}
	return end >= len(text) || !isLetter(text[end])
}

func cardSpans(text string, groups [][2]int) [][2]int {
	if len(groups) == 1 {
		if digits := text[groups[0][0]:groups[0][1]]; isCardNumber(digits) {
			return [][2]int{groups[0]}
		}
		return nil
	}
	var spans [][2]int
	for first := range groups {
		for _, shape := range cardGroupings {
			last := first + len(shape) - 1
			if last >= len(groups) || !groupsHaveShape(groups[first:last+1], shape) {
				continue
			}
			var digits strings.Builder
			for _, g := range groups[first : last+1] {
				digits.WriteString(text[g[0]:g[1]])
			}
			if isCardNumber(digits.String()) {
				spans = append(spans, [2]int{groups[first][0], groups[last][1]})
			}
		}
	}
	return spans
}

func groupsHaveShape(groups [][2]int, shape []int) bool {
	for i, g := range groups {
		if g[1]-g[0] != shape[i] {
			return false
		}
	}
	return true
}

// isCardNumber is Luhn plus an issuer prefix valid for the length: Visa 4
// (13, 16, 19), Mastercard 51-55 and 2221-2720 (16), Amex 34 and 37 (15),
// Discover 6011 and 65 (16-19).
func isCardNumber(digits string) bool {
	n := len(digits)
	if n < 13 || n > 19 || !luhn(digits) {
		return false
	}
	prefix := func(k int) int {
		v, _ := strconv.Atoi(digits[:k])
		return v
	}
	switch {
	case digits[0] == '4':
		return n == 13 || n == 16 || n == 19
	case prefix(2) >= 51 && prefix(2) <= 55, prefix(4) >= 2221 && prefix(4) <= 2720:
		return n == 16
	case prefix(2) == 34 || prefix(2) == 37:
		return n == 15
	case prefix(4) == 6011 || prefix(2) == 65:
		return n >= 16
	}
	return false
}

func luhn(digits string) bool {
	sum := 0
	double := false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

func mergeSpans(spans [][2]int) [][2]int {
	if len(spans) < 2 {
		return spans
	}
	// Spans arrive in text order of their first group.
	out := [][2]int{spans[0]}
	for _, s := range spans[1:] {
		last := &out[len(out)-1]
		if s[0] <= last[1] {
			if s[1] > last[1] {
				last[1] = s[1]
			}
			continue
		}
		out = append(out, s)
	}
	return out
}

func redactCardNumbers(text string, spans [][2]int) string {
	var b strings.Builder
	at := 0
	for _, s := range spans {
		b.WriteString(text[at:s[0]])
		b.WriteString(redactedCardNumber)
		at = s[1]
	}
	b.WriteString(text[at:])
	return b.String()
}

func isDigit(c byte) bool  { return c >= '0' && c <= '9' }
func isLetter(c byte) bool { return (c|0x20) >= 'a' && (c|0x20) <= 'z' }

// treeScan is what a moment's tree says about card numbers.
type treeScan struct {
	hits int
	// redacted is the tree with every number replaced, compressed as the
	// file was; nil when there is no hit.
	redacted []byte
	// placeable: every hit sits on a node with a frame and the tree names
	// its screens, so boxes can be drawn.
	placeable  bool
	hitRects   []image.Rectangle
	boxRects   []image.Rectangle // hits plus the card's other fields
	screens    []axtree.Screen
	unreadable bool
}

// scanTree reads a tree file's bytes: gzipped when they say so (the Mac's
// .ax.json.gz and the Android phone's .xml.gz), plain otherwise (the
// iPhone's .json).
func scanTree(content []byte) (treeScan, error) {
	text, gzipped, err := axtree.Text(content)
	if err != nil {
		return treeScan{unreadable: true}, nil
	}
	spans := findCardNumbers(string(text))
	if len(spans) == 0 {
		return treeScan{}, nil
	}
	scan := treeScan{hits: len(spans)}
	redacted := []byte(redactCardNumbers(string(text), spans))
	if gzipped {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		if _, err := zw.Write(redacted); err != nil {
			return treeScan{}, err
		}
		if err := zw.Close(); err != nil {
			return treeScan{}, err
		}
		redacted = buf.Bytes()
	}
	scan.redacted = redacted

	root, screens, ok := axtree.Parse(text)
	if !ok {
		return scan, nil
	}
	scan.screens = screens
	nodeHits := 0
	placeable := len(screens) > 0
	boxes := map[image.Rectangle]bool{}
	var addBox = func(r image.Rectangle) {
		if !boxes[r] {
			boxes[r] = true
			scan.boxRects = append(scan.boxRects, r)
		}
	}
	axtree.Walk(root, func(n *axtree.Node) {
		count := 0
		for _, s := range n.Texts {
			count += len(findCardNumbers(s))
		}
		if count == 0 {
			return
		}
		nodeHits += count
		if n.Frame == nil || n.Frame.Empty() {
			placeable = false
			return
		}
		scan.hitRects = append(scan.hitRects, *n.Frame)
		addBox(*n.Frame)
		for _, r := range cardFieldsNear(n) {
			addBox(r)
		}
	})
	// A number the node walk cannot attribute (in a key, split by an
	// escape) has no frame to box.
	scan.placeable = placeable && nodeHits >= scan.hits
	return scan, nil
}

// cardDetailSearchDepth bounds how far up from a hit the card's other fields
// are looked for, so a label elsewhere in the window does not count.
const cardDetailSearchDepth = 6

var expiryValue = regexp.MustCompile(`^\s*(0[1-9]|1[0-2])\s*/\s*(\d{2}|\d{4})\s*$`)

var cardDetailLabels = []string{"cvc", "cvv", "csc", "security code", "expir", "cardholder", "name on card", "billing", "address", "zip", "postal"}

func isCardDetail(n *axtree.Node) bool {
	if n.Frame == nil || n.Frame.Empty() {
		return false
	}
	if expiryValue.MatchString(n.Value) {
		return true
	}
	for _, label := range n.Labels {
		label = strings.ToLower(label)
		for _, want := range cardDetailLabels {
			if strings.Contains(label, want) {
				return true
			}
		}
	}
	return false
}

// cardFieldsNear is the frames of the expiry, CVC, name and address fields
// under the hit's lowest ancestor that holds any: the card form or widget.
func cardFieldsNear(hit *axtree.Node) []image.Rectangle {
	ancestor := hit.Parent
	for depth := 0; ancestor != nil && depth < cardDetailSearchDepth; depth++ {
		var found []image.Rectangle
		axtree.Walk(ancestor, func(n *axtree.Node) {
			if n != hit && isCardDetail(n) {
				found = append(found, *n.Frame)
			}
		})
		if len(found) > 0 {
			return found
		}
		ancestor = ancestor.Parent
	}
	return nil
}

// boxPadding is drawn around every frame, in image pixels.
const boxPadding = 8

// imageBoxes decides, for every screenshot of a moment given by its pixel
// size, the boxes to draw on it. ok is false when the screenshots cannot be
// tied to the tree's screens with certainty: an image whose size fits no
// screen or more than one, two images on one screen, a hit on no imaged
// screen. Then nothing of the moment's pixels can be sent. A nil entry means
// the boxes do not touch that image.
func imageBoxes(scan treeScan, sizes []image.Point) ([][]image.Rectangle, error) {
	if !scan.placeable {
		return nil, fmt.Errorf("the hit has no frame on a known screen")
	}
	type placement struct {
		screen axtree.Screen
		scale  int
	}
	placements := make([]placement, len(sizes))
	used := map[int]bool{}
	for i, size := range sizes {
		matched := -1
		for s, scr := range scan.screens {
			for _, scale := range scr.Scales {
				if size.X == scr.Rect.Dx()*scale && size.Y == scr.Rect.Dy()*scale {
					if matched >= 0 && matched != s {
						return nil, fmt.Errorf("an image of %dx%d fits more than one screen", size.X, size.Y)
					}
					matched = s
					placements[i] = placement{screen: scr, scale: scale}
				}
			}
		}
		if matched < 0 {
			return nil, fmt.Errorf("an image of %dx%d fits no screen", size.X, size.Y)
		}
		if used[matched] {
			return nil, fmt.Errorf("two images fit one screen")
		}
		used[matched] = true
	}
	for _, hit := range scan.hitRects {
		onImage := false
		for _, p := range placements {
			if hit.Overlaps(p.screen.Rect) {
				onImage = true
			}
		}
		if !onImage {
			return nil, fmt.Errorf("a hit is on no imaged screen")
		}
	}
	out := make([][]image.Rectangle, len(sizes))
	for i, p := range placements {
		bounds := image.Rect(0, 0, sizes[i].X, sizes[i].Y)
		for _, r := range scan.boxRects {
			clipped := r.Intersect(p.screen.Rect)
			if clipped.Empty() {
				continue
			}
			px := image.Rect(
				(clipped.Min.X-p.screen.Rect.Min.X)*p.scale-boxPadding,
				(clipped.Min.Y-p.screen.Rect.Min.Y)*p.scale-boxPadding,
				(clipped.Max.X-p.screen.Rect.Min.X)*p.scale+boxPadding,
				(clipped.Max.Y-p.screen.Rect.Min.Y)*p.scale+boxPadding,
			).Intersect(bounds)
			if !px.Empty() {
				out[i] = append(out[i], px)
			}
		}
	}
	return out, nil
}
