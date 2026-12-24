package muse

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// Muse prunes old transcripts from the disk, so fewer than before is normal,
// but an active Muse has always had some: its background loops keep adding
// sessions. A run that finds none after an earlier run did is abnormal. Muse
// moved them, stopped writing them, now deletes them before they can be
// uploaded, or made them unreadable. That run fails, because its exit code
// and last line are all the heartbeat carries, and it leaves the session
// manifest the warehouse holds alone.
//
// The VM accepts no inbound connection, so the error also says what is on the
// disk now. It names file layouts only, with ids and numbers replaced, and
// never reads a file's content. The full list is in inventory.go. The error's
// opening words are matched by the warehouse (pipeline_health.py,
// MUSE_TRANSCRIPTS_MISSING).

// transcriptsMissingError is the run's one-line failure. shipped is how many
// transcripts were ever shipped, pruned ones included, not how many just
// vanished; it is 0 when only the manifest remembers them.
func transcriptsMissingError(home string, shipped int) error {
	before := "earlier runs published a session manifest"
	if shipped > 0 {
		before = fmt.Sprintf("earlier runs shipped %d in all", shipped)
	}
	return fmt.Errorf("no readable transcripts at agents/*/sessions/*.jsonl, but %s; kept the session manifest. On disk now: %s",
		before, describeTranscriptLayout(home))
}

// describeTranscriptLayout says what ~/agents holds and where else under the
// home a .jsonl file sits.
func describeTranscriptLayout(home string) string {
	parts := []string{describeAgentsDir(filepath.Join(home, "agents"))}
	elsewhere := map[string]int{}
	_ = filepath.WalkDir(home, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == home {
			return nil
		}
		rel, relErr := filepath.Rel(home, path)
		if relErr != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			// Dot directories are walked here, unlike in the workspace sync:
			// they are a likely new home for transcripts, and only names are
			// looked at.
			if rel == "agents" || layoutSkippedDirs[rel] || skippedDirs[rel] || skippedAnywhere[d.Name()] {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.Contains(d.Name(), ".jsonl") {
			elsewhere[layoutShape(rel)]++
		}
		return nil
	})
	if len(elsewhere) > 0 {
		parts = append(parts, ".jsonl elsewhere: "+topLayouts(elsewhere))
	}
	return strings.Join(parts, "; ")
}

// layoutSkippedDirs hold credentials or caches, never transcripts.
var layoutSkippedDirs = map[string]bool{".ssh": true, ".config": true, ".cache": true, ".pki": true}

func describeAgentsDir(agents string) string {
	info, err := os.Lstat(agents)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "agents is missing"
	case err != nil:
		return "agents is unreadable"
	case info.Mode()&fs.ModeSymlink != 0:
		target, _ := os.Readlink(agents)
		return "agents is a symlink to " + layoutShape(filepath.ToSlash(target))
	case !info.IsDir():
		return "agents is not a directory"
	}
	layouts := map[string]int{}
	unreadable := 0
	_ = filepath.WalkDir(agents, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			unreadable++
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if rel, relErr := filepath.Rel(filepath.Dir(agents), path); relErr == nil {
			shape := layoutShape(filepath.ToSlash(rel))
			if d.Type()&fs.ModeSymlink != 0 {
				shape += " (symlink)"
			}
			layouts[shape]++
		}
		return nil
	})
	found := "agents holds no files"
	if len(layouts) > 0 {
		found = "agents holds " + topLayouts(layouts)
	}
	if unreadable > 0 {
		found += fmt.Sprintf(" (%d unreadable directories)", unreadable)
	}
	return found
}

var layoutIDRe = regexp.MustCompile(`[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|[0-9a-fA-F]{12,}|[0-9]+`)

// layoutShape replaces the ids and numbers in a path, so files laid out the
// same way count as one.
func layoutShape(rel string) string { return layoutIDRe.ReplaceAllString(rel, "<id>") }

// layoutsNamed keeps the error inside the heartbeat's 500 characters.
const layoutsNamed = 3

func topLayouts(counts map[string]int) string {
	shapes := make([]string, 0, len(counts))
	for shape := range counts {
		shapes = append(shapes, shape)
	}
	sort.Slice(shapes, func(i, j int) bool {
		if counts[shapes[i]] != counts[shapes[j]] {
			return counts[shapes[i]] > counts[shapes[j]]
		}
		return shapes[i] < shapes[j]
	})
	var named []string
	for i, shape := range shapes {
		if i == layoutsNamed {
			named = append(named, fmt.Sprintf("%d more layouts", len(shapes)-i))
			break
		}
		named = append(named, fmt.Sprintf("%dx %s", counts[shape], shape))
	}
	return strings.Join(named, ", ")
}
