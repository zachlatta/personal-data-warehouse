package agentsessions

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Argon run exports (docs/agents/agent-sessions.md, "Intelligence V2 run
// exports"). Intelligence's V2 runner copies the one authoritative transcript
// of each agy session a run's container wrote to a root of the host's own,
// <HOST_RUNNER_TRANSCRIPTS_DIR>/.intelligence/antigravity-sessions:
//
//	intelligence-run-<run UUID>-<session UUID>/.system_generated/logs/transcript_full.jsonl
//
// both UUIDs lower case, directories 0700, the file 0600 with one link,
// replaced by a rename at each checkpoint. The root holds no
// conversation_summaries.db or annotations, and the transcript is the guest
// agent's own account: it proves neither who wrote its prompts nor which agent
// ran. So an export is its own session, named by the whole directory name
// (the run qualifies the UUID, which a native session or another run may
// share), it carries the run and native UUID as evidence and never a title,
// cwd or parent read from anywhere else, and ingest files it as a guest run
// (entrypoint intelligence_run), never as the owner's words.
//
// The root is opt-in (AGENT_SESSIONS_ARGON_RUN_EXPORTS_DIR, an absolute path)
// and every open walks it from / one component at a time without following a
// symlink, so neither the root, a parent, a session directory nor the file
// can be swapped for a link to somewhere else between passes.

// ArgonRunOrigin marks a session read from the run export root.
const ArgonRunOrigin = "intelligence_run"

const lowerUUIDPattern = `[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`

// argonRunExportDirRe is exactly the runner's directory name.
var argonRunExportDirRe = regexp.MustCompile(`^intelligence-run-(` + lowerUUIDPattern + `)-(` + lowerUUIDPattern + `)$`)

// argonRunExportLogs is the way from a session directory to its transcript.
var argonRunExportLogs = []string{".system_generated", "logs"}

// isArgonRunExportName reports whether name is a run export's directory name.
func isArgonRunExportName(name string) bool { return argonRunExportDirRe.MatchString(name) }

func discoverArgonRunExports(root string) []SessionFile {
	rootFile, rootPath, err := openArgonRunExportRoot(root)
	if err != nil {
		return nil
	}
	defer rootFile.Close()
	names, err := listArgonRunExports(rootFile)
	if err != nil {
		return nil
	}
	var files []SessionFile
	for _, name := range names {
		match := argonRunExportDirRe.FindStringSubmatch(name)
		handle, err := openArgonRunExportAt(int(rootFile.Fd()), name)
		if err != nil {
			continue
		}
		info, err := handle.Stat()
		_ = handle.Close()
		if err != nil {
			continue
		}
		path := filepath.Join(append(append([]string{rootPath, name}, argonRunExportLogs...), argonTranscriptName)...)
		file := sessionFileWithInfo(ArgonTool, name, path, info)
		file.runExportRoot = rootPath
		file.Session = map[string]any{
			"origin":              ArgonRunOrigin,
			"intelligence_run_id": match[1],
			"native_session_id":   match[2],
		}
		files = append(files, file)
	}
	return files
}

// ArgonRunExportRootProblem is why root cannot be read as a run export root,
// or nil when it can or does not exist yet (a host whose runner has copied
// nothing).
func ArgonRunExportRootProblem(root string) error {
	f, _, err := openArgonRunExportRoot(root)
	if err == nil {
		return f.Close()
	}
	if errors.Is(err, syscall.ENOENT) {
		return nil
	}
	return err
}

// errArgonRunExportRefused is an open met by something the contract rules out.
var errArgonRunExportRefused = errors.New("refused")

// openArgonRunExportRoot opens root, an absolute path, from / without
// following a symlink at any component, and requires root itself to be the
// user's own directory that nobody else can enter.
func openArgonRunExportRoot(root string) (*os.File, string, error) {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, "", fmt.Errorf("no root: %w", syscall.ENOENT)
	}
	root = common.ExpandUser(root)
	if !filepath.IsAbs(root) {
		return nil, "", fmt.Errorf("%s is not an absolute path: %w", root, errArgonRunExportRefused)
	}
	root = filepath.Clean(root)
	fd, err := openDirNoFollow(unix.AT_FDCWD, "/")
	if err != nil {
		return nil, "", err
	}
	for _, name := range strings.Split(strings.TrimPrefix(root, "/"), "/") {
		if name == "" {
			continue
		}
		next, err := openDirNoFollow(fd, name)
		_ = unix.Close(fd)
		if err != nil {
			return nil, "", fmt.Errorf("opening %s at %q: %w", root, name, err)
		}
		fd = next
	}
	if err := requirePrivate(fd, true); err != nil {
		_ = unix.Close(fd)
		return nil, "", fmt.Errorf("%s: %w", root, err)
	}
	return os.NewFile(uintptr(fd), root), root, nil
}

// listArgonRunExports is every name in root that is exactly a run export's.
func listArgonRunExports(root *os.File) ([]string, error) {
	var names []string
	for {
		batch, err := root.Readdirnames(512)
		for _, name := range batch {
			if isArgonRunExportName(name) {
				names = append(names, name)
			}
		}
		if errors.Is(err, io.EOF) || (err == nil && len(batch) == 0) {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(names)
	return names, nil
}

// openArgonRunExportAt opens session name's full transcript under the root
// directory rootFD: each directory without following a symlink and private to
// the user, the file a private regular file with a single link.
func openArgonRunExportAt(rootFD int, name string) (*os.File, error) {
	if !isArgonRunExportName(name) {
		return nil, errArgonRunExportRefused
	}
	fd := rootFD
	for _, dir := range append([]string{name}, argonRunExportLogs...) {
		next, err := openDirNoFollow(fd, dir)
		if fd != rootFD {
			_ = unix.Close(fd)
		}
		if err != nil {
			return nil, err
		}
		if err := requirePrivate(next, true); err != nil {
			_ = unix.Close(next)
			return nil, err
		}
		fd = next
	}
	// O_NONBLOCK: a FIFO in the file's place opens at once and is refused
	// below instead of blocking the pass.
	file, err := openatNoFollow(fd, argonTranscriptName, unix.O_RDONLY|unix.O_NONBLOCK)
	_ = unix.Close(fd)
	if err != nil {
		return nil, err
	}
	if err := requirePrivate(file, false); err != nil {
		_ = unix.Close(file)
		return nil, err
	}
	// A regular file reads the same either way; clear it for os.File.
	if err := unix.SetNonblock(file, false); err != nil {
		_ = unix.Close(file)
		return nil, err
	}
	return os.NewFile(uintptr(file), argonTranscriptName), nil
}

// openArgonRunExport opens file's transcript again from / (discovery and the
// read are separate opens, and a checkpoint replaces the file in between).
func openArgonRunExport(file SessionFile) (*os.File, error) {
	root, _, err := openArgonRunExportRoot(file.runExportRoot)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openArgonRunExportAt(int(root.Fd()), file.SessionID)
}

// openSessionFile opens a transcript for reading: a run export through the
// no-follow walk above, every other transcript as before.
func openSessionFile(file SessionFile) (*os.File, error) {
	if file.runExportRoot != "" {
		return openArgonRunExport(file)
	}
	return os.Open(file.Path)
}

// requirePrivate refuses fd unless it is the user's own, nobody else can
// read or write it, and it is a directory (dir) or a regular file with one
// link.
func requirePrivate(fd int, dir bool) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return err
	}
	kind := uint32(st.Mode) & unix.S_IFMT
	switch {
	case dir && kind != unix.S_IFDIR:
		return fmt.Errorf("not a directory: %w", errArgonRunExportRefused)
	case !dir && (kind != unix.S_IFREG || uint64(st.Nlink) != 1):
		return fmt.Errorf("not a regular file with one link: %w", errArgonRunExportRefused)
	case int(st.Uid) != os.Geteuid():
		return fmt.Errorf("owned by another user: %w", errArgonRunExportRefused)
	case uint32(st.Mode)&0o077 != 0:
		return fmt.Errorf("mode %o is open to others: %w", uint32(st.Mode)&0o777, errArgonRunExportRefused)
	}
	return nil
}

func openDirNoFollow(dirfd int, name string) (int, error) {
	return openatNoFollow(dirfd, name, unix.O_RDONLY|unix.O_DIRECTORY)
}

// openatNoFollow opens name in dirfd, never following a symlink at name.
func openatNoFollow(dirfd int, name string, flags int) (int, error) {
	for {
		fd, err := unix.Openat(dirfd, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != unix.EINTR {
			return fd, err
		}
	}
}
