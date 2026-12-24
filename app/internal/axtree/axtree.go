// Package axtree reads the accessibility trees the screen timelapse captures:
// the Mac's and the iPhone's JSON and Android's uiautomator XML, gzipped or
// not, into one node shape. The uploader's card guard and the screen guard
// (internal/screenguard) both read a tree through it.
package axtree

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"encoding/xml"
	"errors"
	"image"
	"io"
	"maps"
	"regexp"
	"slices"
	"strconv"
)

// Screen is a display in the tree's coordinate space, and the integer scales
// an image of it may have been captured at.
type Screen struct {
	Rect   image.Rectangle
	Scales []int
}

// Node is one element of a tree, from any of the three formats.
type Node struct {
	Texts    []string // every string the node itself carries
	Names    []string // those of them the screen does not show: roles and identifiers
	Labels   []string // what names it: title, description, identifier, hint
	Value    string
	Secure   bool // a password field, by the platform's own word
	Frame    *image.Rectangle
	Parent   *Node
	Children []*Node
}

var gzipMagic = []byte{0x1f, 0x8b}

// MaxTextBytes bounds a tree's decompressed text. Measured 2026-10-24 a tree
// is 19-133 KB; the bound only stops a gzip bomb.
const MaxTextBytes = 8 << 20

// ErrUnreadable is a tree whose bytes cannot be read, so it cannot be checked.
var ErrUnreadable = errors.New("the accessibility tree cannot be read")

// Text is a tree file's text: gunzipped when the bytes say so (the Mac's
// .ax.json.gz and the Android phone's .xml.gz), as they are otherwise (the
// iPhone's .json).
func Text(content []byte) (text []byte, gzipped bool, err error) {
	if !bytes.HasPrefix(content, gzipMagic) {
		if len(content) > MaxTextBytes {
			return nil, false, ErrUnreadable
		}
		return content, false, nil
	}
	reader, err := gzip.NewReader(bytes.NewReader(content))
	if err != nil {
		return nil, true, ErrUnreadable
	}
	text, err = io.ReadAll(io.LimitReader(reader, MaxTextBytes+1))
	if err != nil || len(text) > MaxTextBytes {
		return nil, true, ErrUnreadable
	}
	return text, true, nil
}

// Walk visits n and everything under it, parents first.
func Walk(n *Node, visit func(*Node)) {
	if n == nil {
		return
	}
	visit(n)
	for _, c := range n.Children {
		Walk(c, visit)
	}
}

// Parse reads the Mac's or the iPhone's JSON, or the Android phone's
// uiautomator XML, into one node shape plus the screens the frames sit on.
//
// An app may put a control character or a broken byte in what it calls its
// text. Neither format allows one, and neither hides anything, so they are read
// as spaces and the rest of the tree still counts.
func Parse(text []byte) (*Node, []Screen, bool) {
	trimmed := bytes.TrimSpace(bytes.Map(func(r rune) rune {
		if r < ' ' {
			return ' '
		}
		return r
	}, text))
	if len(trimmed) == 0 {
		return nil, nil, false
	}
	if trimmed[0] == '<' {
		return parseUIAutomator(trimmed)
	}
	var doc any
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return nil, nil, false
	}
	root := jsonNode(doc, nil)
	var screens []Screen
	if top, ok := doc.(map[string]any); ok {
		// The Mac's snapshot: frames and displays in global points, and
		// a Retina display is imaged at 2x.
		if displays, ok := top["displays"].([]any); ok {
			for _, d := range displays {
				if r, ok := jsonRect(d); ok {
					screens = append(screens, Screen{Rect: r, Scales: []int{1, 2, 3}})
				}
			}
		}
	}
	return root, screens, true
}

// jsonNode makes every JSON object a node; arrays of objects under any key
// (children, apps, windows, screen_windows) are its children.
func jsonNode(v any, parent *Node) *Node {
	n := &Node{Parent: parent}
	switch t := v.(type) {
	case map[string]any:
		for _, key := range slices.Sorted(maps.Keys(t)) {
			switch value := t[key].(type) {
			case string:
				n.Texts = append(n.Texts, value)
				switch key {
				case "role", "subrole", "identifier":
					n.Names = append(n.Names, value)
				}
				switch key {
				case "title", "description", "identifier", "placeholder":
					n.Labels = append(n.Labels, value)
				case "value":
					n.Value = value
				case "role", "subrole":
					n.Secure = n.Secure || value == "AXSecureTextField"
				}
			case []any:
				if key == "frame" || key == "bounds" {
					if r, ok := jsonRect(value); ok {
						n.Frame = &r
					}
					continue
				}
				for _, item := range value {
					n.Children = append(n.Children, jsonNode(item, n))
				}
			case map[string]any:
				n.Children = append(n.Children, jsonNode(value, n))
			}
		}
	case []any:
		for _, item := range t {
			n.Children = append(n.Children, jsonNode(item, n))
		}
	case string:
		n.Texts = append(n.Texts, t)
	}
	return n
}

func jsonRect(v any) (image.Rectangle, bool) {
	values, ok := v.([]any)
	if !ok || len(values) != 4 {
		return image.Rectangle{}, false
	}
	var xywh [4]int
	for i, value := range values {
		f, ok := value.(float64)
		if !ok {
			return image.Rectangle{}, false
		}
		xywh[i] = int(f)
	}
	return image.Rect(xywh[0], xywh[1], xywh[0]+xywh[2], xywh[1]+xywh[3]), true
}

var uiautomatorBounds = regexp.MustCompile(`^\[(-?\d+),(-?\d+)\]\[(-?\d+),(-?\d+)\]$`)

// parseUIAutomator reads Android's dump: bounds are the screenshot's own
// pixels, and the screen is what the top-level nodes cover.
func parseUIAutomator(text []byte) (*Node, []Screen, bool) {
	decoder := xml.NewDecoder(bytes.NewReader(text))
	root := &Node{}
	current := root
	var screenRect image.Rectangle
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, false
		}
		switch t := token.(type) {
		case xml.StartElement:
			if t.Name.Local != "node" {
				continue
			}
			n := &Node{Parent: current}
			for _, a := range t.Attr {
				switch a.Name.Local {
				case "text":
					n.Texts = append(n.Texts, a.Value)
					n.Labels = append(n.Labels, a.Value)
					n.Value = a.Value
				case "content-desc", "hint", "resource-id":
					n.Texts = append(n.Texts, a.Value)
					n.Labels = append(n.Labels, a.Value)
					if a.Name.Local == "resource-id" {
						n.Names = append(n.Names, a.Value)
					}
				case "password":
					n.Secure = a.Value == "true"
				case "bounds":
					if m := uiautomatorBounds.FindStringSubmatch(a.Value); m != nil {
						x1, _ := strconv.Atoi(m[1])
						y1, _ := strconv.Atoi(m[2])
						x2, _ := strconv.Atoi(m[3])
						y2, _ := strconv.Atoi(m[4])
						r := image.Rect(x1, y1, x2, y2)
						n.Frame = &r
					}
				}
			}
			if current == root && n.Frame != nil {
				screenRect = screenRect.Union(*n.Frame)
			}
			current.Children = append(current.Children, n)
			current = n
		case xml.EndElement:
			if t.Name.Local == "node" && current.Parent != nil {
				current = current.Parent
			}
		}
	}
	var screens []Screen
	if !screenRect.Empty() && screenRect.Min == (image.Point{}) {
		screens = []Screen{{Rect: screenRect, Scales: []int{1}}}
	}
	return root, screens, true
}
