// Package agentsessions uploads local AI agent CLI session transcripts
// (Claude Code, Codex, OpenClaw, pi, Muse Code, Argon) through the app's ingest API. The
// transcripts are append-only JSONL files, one per session, so the uploader
// remembers a byte offset per file and ships only what is new. Newer OpenClaw
// keeps its transcript in a SQLite store instead; see openclawstore.go.
package agentsessions

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

const (
	ClaudeCodeTool = "claude_code"
	CodexTool      = "codex"
	OpenClawTool   = "openclaw"
	PiTool         = "pi"
	// MuseCodeTool is the Muse models' coding CLI (`muse`), a different tool
	// from MuseTool despite the shared name; see musecode.go.
	MuseCodeTool = "muse_code"
	// ArgonTool is Google's Antigravity CLI (`agy`) running Gemini 4 Argon; see
	// argon.go.
	ArgonTool = "argon"
	// MuseTool is Meta's hosted personal agent. Only `pdw ingest muse`, run on
	// the Muse VM, sets Dirs.MuseAgents; see muse.go.
	MuseTool = "muse"
)

// OpenClaw writes several sidecar files next to each "<sessionId>.jsonl"
// transcript: a lower-level "<sessionId>.trajectory.jsonl" runtime trace plus
// "<sessionId>.*.json" metadata. Only the bare "<sessionId>.jsonl" is the
// conversational transcript.
const openClawSidecarSuffix = ".trajectory.jsonl"

var uuidRe = regexp.MustCompile(`([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})`)

// SessionFile is one transcript.
type SessionFile struct {
	Tool      string
	SessionID string
	Path      string
	// Device overrides Runner.Device when non-empty (relayed burst devbox
	// sessions collected onto a permanent host).
	Device string
	// Session is per-transcript metadata no single line carries, shipped on
	// every line's record. Muse and Muse Code discovery set it; Argon's is
	// looked up only for a transcript with new lines (argonMetaCache).
	Session map[string]any

	// compressed marks a zstd-compressed transcript (Codex's settled
	// "*.jsonl.zst"); it is read whole, decompressed.
	compressed bool
	// progressKey is the path its upload progress is kept under, when that
	// is not Path: a Codex rollout keeps the live path Codex first wrote it
	// at, so compressing or archiving it moves no progress.
	progressKey string
	// runExportRoot is the Argon run export root a run export was found
	// under; such a transcript is opened only through argonruns.go's
	// no-follow walk, and never looked up in agy's own metadata.
	runExportRoot string

	sig fileSignature
}

// key is the path the transcript's upload progress is kept under.
func (f SessionFile) key() string {
	if f.progressKey != "" {
		return f.progressKey
	}
	return f.Path
}

// device returns the transcript's originating device, falling back to host.
func (f SessionFile) device(fallback string) string {
	if f.Device != "" {
		return f.Device
	}
	return fallback
}

// Dirs names each tool's transcript root; an empty root disables that tool.
type Dirs struct {
	ClaudeProjects string
	CodexSessions  string
	// CodexArchivedSessions is where Codex moves an archived rollout. It is
	// read only while CodexSessions is set.
	CodexArchivedSessions string
	OpenClawSessions      string
	// OpenClawStore is the SQLite store newer OpenClaw keeps transcripts in.
	OpenClawStore string
	PiSessions    string
	// MuseCodeSessions is the Muse coding CLI's sessions directory.
	MuseCodeSessions string
	// ArgonSessions is Google Antigravity CLI's brain directory.
	ArgonSessions string
	// ArgonRunExports is Intelligence's V2 run export root
	// (~/.intelligence/antigravity-sessions; see argonruns.go). Empty
	// whenever ArgonSessions is.
	ArgonRunExports string
	// MuseAgents is a Muse VM's ~/agents directory. Never read from the
	// environment: only `pdw ingest muse` sets it.
	MuseAgents string
}

// DirsFromEnv reads AGENT_SESSIONS_*_DIR with the documented defaults; a
// variable set to empty disables that tool on this host.
func DirsFromEnv(getenv common.Getenv) Dirs {
	resolve := func(name, fallback string) string {
		value, set := lookup(getenv, name)
		if set && strings.TrimSpace(value) == "" {
			return ""
		}
		if strings.TrimSpace(value) == "" {
			value = fallback
		}
		return common.ExpandUser(value)
	}
	openClawSessions := resolve("AGENT_SESSIONS_OPENCLAW_SESSIONS_DIR", "~/.openclaw/agents/main/sessions")
	codexSessions := resolve("AGENT_SESSIONS_CODEX_SESSIONS_DIR", "~/.codex/sessions")
	argonSessions := resolve("AGENT_SESSIONS_ARGON_SESSIONS_DIR", "~/.gemini/antigravity-cli/brain")
	argonRunExports := ""
	if argonSessions != "" {
		argonRunExports = defaultArgonRunExports()
	}
	return Dirs{
		OpenClawStore:         resolve("AGENT_SESSIONS_OPENCLAW_STORE_PATH", defaultOpenClawStore(openClawSessions)),
		ClaudeProjects:        resolve("AGENT_SESSIONS_CLAUDE_PROJECTS_DIR", "~/.claude/projects"),
		CodexSessions:         codexSessions,
		CodexArchivedSessions: resolve("AGENT_SESSIONS_CODEX_ARCHIVED_SESSIONS_DIR", defaultCodexArchivedSessions(codexSessions)),
		OpenClawSessions:      openClawSessions,
		PiSessions:            resolve("AGENT_SESSIONS_PI_SESSIONS_DIR", "~/.pi/agent/sessions"),
		MuseCodeSessions:      resolve("AGENT_SESSIONS_MUSE_CODE_SESSIONS_DIR", defaultMuseCodeSessions(getenv)),
		ArgonSessions:         argonSessions,
		ArgonRunExports:       argonRunExports,
	}
}

// defaultCodexArchivedSessions is archived_sessions beside the sessions
// directory, where Codex keeps it in CODEX_HOME, so pointing
// AGENT_SESSIONS_CODEX_SESSIONS_DIR elsewhere moves the archive with it.
func defaultCodexArchivedSessions(codexSessions string) string {
	if strings.TrimSpace(codexSessions) == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(filepath.Clean(codexSessions)), "archived_sessions")
}

// lookup distinguishes "unset" from "set to empty" for a plain getenv by
// consulting os.LookupEnv when the getenv is the process environment; a test
// getenv that returns "" is treated as unset.
func lookup(getenv common.Getenv, name string) (string, bool) {
	value := getenv(name)
	if value != "" {
		return value, true
	}
	if _, set := os.LookupEnv(name); set && os.Getenv(name) == "" && getenv(name) == "" {
		return "", true
	}
	return "", false
}

// Discover lists every transcript under the configured roots, in a stable
// order so batching is deterministic across runs.
func Discover(dirs Dirs) []SessionFile { return discover(dirs, unread{}) }

// unread is, per tool, the first of its transcripts or folders that is there
// and could not be read.
type unread map[string]error

// note keeps tool's first failure. Something gone is not a failed read.
func (u unread) note(tool string, err error) {
	if err == nil || errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) || u[tool] != nil {
		return
	}
	u[tool] = err
}

func (u unread) noter(tool string) func(error) {
	return func(err error) { u.note(tool, err) }
}

// discover is Discover, noting in missed what it could not list.
func discover(dirs Dirs, missed unread) []SessionFile {
	var files []SessionFile
	files = append(files, discoverClaudeCode(dirs.ClaudeProjects, missed.noter(ClaudeCodeTool))...)
	files = append(files, discoverCodex(dirs.CodexSessions, dirs.CodexArchivedSessions, missed.noter(CodexTool))...)
	files = append(files, discoverOpenClaw(dirs.OpenClawSessions, missed.noter(OpenClawTool))...)
	files = append(files, discoverPi(dirs.PiSessions, missed.noter(PiTool))...)
	files = append(files, discoverMuseCode(dirs.MuseCodeSessions, missed.noter(MuseCodeTool))...)
	files = append(files, discoverArgon(dirs.ArgonSessions, missed.noter(ArgonTool))...)
	files = append(files, discoverArgonRunExports(dirs.ArgonRunExports, missed.noter(ArgonTool))...)
	files = append(files, discoverMuse(dirs.MuseAgents, missed.noter(MuseTool))...)
	sort.Slice(files, func(i, j int) bool {
		if files[i].Tool != files[j].Tool {
			return files[i].Tool < files[j].Tool
		}
		return files[i].Path < files[j].Path
	})
	return files
}

func walkJSONL(root string, failed func(error), visit func(path, name string, info fs.FileInfo)) {
	walkJSONLSkipping(root, nil, failed, visit)
}

func walkJSONLSkipping(root string, skipDir func(name string) bool, failed func(error), visit func(path, name string, info fs.FileInfo)) {
	walkTranscripts(root, skipDir, []string{".jsonl"}, failed, visit)
}

// walkTranscripts visits every transcript under root and passes failed what it
// could not list, including something that is no longer there.
func walkTranscripts(root string, skipDir func(name string) bool, suffixes []string, failed func(error), visit func(path, name string, info fs.FileInfo)) {
	if strings.TrimSpace(root) == "" {
		return
	}
	root = common.ExpandUser(root)
	info, err := os.Stat(root)
	if err != nil {
		failed(err)
		return
	}
	if !info.IsDir() {
		return
	}
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			// A refused folder comes after its own visit; one skipDir names is
			// never entered.
			failed(err)
			return nil
		}
		if d.IsDir() {
			if path != root && skipDir != nil && skipDir(d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !hasAnySuffix(d.Name(), suffixes) {
			return nil
		}
		// Symlinks and other non-regular entries are not transcripts.
		fi, err := d.Info()
		if err != nil {
			failed(err)
			return nil
		}
		if !fi.Mode().IsRegular() {
			return nil
		}
		visit(path, d.Name(), fi)
		return nil
	})
}

func sessionFileWithInfo(tool, sessionID, path string, info fs.FileInfo) SessionFile {
	return SessionFile{
		Tool:      tool,
		SessionID: sessionID,
		Path:      path,
		sig:       signatureFromInfo(info),
	}
}

func discoverClaudeCode(root string, failed func(error)) []SessionFile {
	var files []SessionFile
	// tool-results holds spilled tool outputs (.txt), never session transcripts.
	walkJSONLSkipping(root, func(name string) bool { return name == "tool-results" }, failed, func(path, name string, info fs.FileInfo) {
		// journal.jsonl is Claude Code's journal feature, not a session
		// transcript; shipping it created a fake session_id='journal' session.
		if name == "journal.jsonl" {
			return
		}
		file := sessionFileWithInfo(ClaudeCodeTool, ClaudeSessionID(name), path, info)
		file.Device = burstDeviceForPath(root, path)
		files = append(files, file)
	})
	return files
}

func hasAnySuffix(name string, suffixes []string) bool {
	for _, suffix := range suffixes {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

// codexCompressedSuffix: newer Codex releases zstd-compress a settled rollout
// in place. On porygon every rollout in ~/.codex/sessions was compressed by
// 2026-11-26, and archived ones move to ~/.codex/archived_sessions, so a
// discovery of plain "*.jsonl" under sessions alone found no Codex transcript
// at all and the device's C11 observation stopped.
const codexCompressedSuffix = ".jsonl.zst"

// codexRolloutDate is the creation date in a rollout's name, which is also the
// sessions/YYYY/MM/DD directory Codex first writes it in.
var codexRolloutDate = regexp.MustCompile(`^rollout-(\d{4})-(\d{2})-(\d{2})T`)

// discoverCodex lists every rollout, live, compressed or archived, once. A
// compressed or archived copy keeps its progress under the live path Codex
// first wrote (sessions/YYYY/MM/DD/<name>.jsonl), so the offset shipped from
// the live file carries over and nothing is shipped twice.
func discoverCodex(sessionsRoot, archivedRoot string, failed func(error)) []SessionFile {
	if strings.TrimSpace(sessionsRoot) == "" {
		return nil
	}
	sessionsRoot = common.ExpandUser(sessionsRoot)
	names := codexThreadNames(codexSessionIndexPath(sessionsRoot))
	byKey := map[string]SessionFile{}
	var order []string
	visit := func(path, name string, info fs.FileInfo) {
		if !strings.HasPrefix(name, "rollout-") {
			return
		}
		liveName := strings.TrimSuffix(name, ".zst")
		file := sessionFileWithInfo(CodexTool, CodexSessionID(liveName), path, info)
		file.Device = burstDeviceForPath(sessionsRoot, path)
		file.compressed = strings.HasSuffix(name, codexCompressedSuffix)
		if title := names[file.SessionID]; title != "" {
			file.Session = map[string]any{"title": title}
		}
		if key := codexLivePath(sessionsRoot, liveName); key != "" && key != path {
			file.progressKey = key
		} else if file.compressed {
			file.progressKey = strings.TrimSuffix(path, ".zst")
		}
		prior, seen := byKey[file.key()]
		if !seen {
			order = append(order, file.key())
		} else if file.compressed || !prior.compressed {
			// The live, uncompressed copy is the one Codex still appends to.
			return
		}
		byKey[file.key()] = file
	}
	suffixes := []string{".jsonl", codexCompressedSuffix}
	walkTranscripts(sessionsRoot, nil, suffixes, failed, visit)
	walkTranscripts(archivedRoot, nil, suffixes, failed, visit)
	files := make([]SessionFile, 0, len(order))
	for _, key := range order {
		files = append(files, byKey[key])
	}
	return files
}

// codexLivePath is where Codex first wrote the rollout named liveName, or ""
// when the name carries no date.
func codexLivePath(sessionsRoot, liveName string) string {
	match := codexRolloutDate.FindStringSubmatch(liveName)
	if match == nil {
		return ""
	}
	return filepath.Join(sessionsRoot, match[1], match[2], match[3], liveName)
}

func discoverOpenClaw(root string, failed func(error)) []SessionFile {
	var files []SessionFile
	walkJSONL(root, failed, func(path, name string, info fs.FileInfo) {
		if strings.HasSuffix(name, openClawSidecarSuffix) {
			return
		}
		files = append(files, sessionFileWithInfo(OpenClawTool, OpenClawSessionID(name), path, info))
	})
	return files
}

func discoverPi(root string, failed func(error)) []SessionFile {
	var files []SessionFile
	walkJSONL(root, failed, func(path, name string, info fs.FileInfo) {
		file := sessionFileWithInfo(PiTool, PiSessionID(name), path, info)
		file.Device = burstDeviceForPath(root, path)
		files = append(files, file)
	})
	return files
}

func stem(name string) string {
	if strings.HasSuffix(name, ".jsonl") {
		return strings.TrimSuffix(name, ".jsonl")
	}
	return strings.TrimSuffix(name, filepath.Ext(name))
}

// ClaudeSessionID: Claude Code names each transcript "<sessionId>.jsonl".
func ClaudeSessionID(name string) string { return stem(name) }

// CodexSessionID: Codex names each rollout "rollout-<ts>-<uuid>.jsonl"; the
// trailing UUID is the session id.
func CodexSessionID(name string) string {
	matches := uuidRe.FindAllString(name, -1)
	if len(matches) > 0 {
		return strings.ToLower(matches[len(matches)-1])
	}
	s := stem(name)
	return strings.TrimPrefix(s, "rollout-")
}

// OpenClawSessionID: OpenClaw names each transcript "<sessionId>.jsonl".
func OpenClawSessionID(name string) string { return stem(name) }

// PiSessionID: pi names transcripts "<timestamp>_<sessionId>.jsonl".
func PiSessionID(name string) string {
	matches := uuidRe.FindAllString(name, -1)
	if len(matches) > 0 {
		return strings.ToLower(matches[len(matches)-1])
	}
	s := stem(name)
	if idx := strings.LastIndex(s, "_"); idx >= 0 {
		return s[idx+1:]
	}
	return s
}
