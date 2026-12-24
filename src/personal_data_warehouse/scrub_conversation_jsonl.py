"""Mask local transcript copies of one session; default dry run, counts only.

    python -m personal_data_warehouse.scrub_conversation_jsonl --scope credentials \\
        --root ~/.claude/projects --root ~/.codex --session SESSION_ID [--apply]

``*.jsonl`` files are masked IN PLACE at the same byte length: each selected
span is overwritten with ``*``. The session may still be open (the agent holds
the file and appends to it) and the uploader resumes by byte offset, so neither
a moved byte nor a new file is safe. The storage boundary's longer markers
cannot be used here for the same reason; a masked file that is uploaded again
stores the asterisks.

``*.jsonl.zst`` files (Codex compresses a settled rollout, in ``sessions`` and
in ``archived_sessions``) are decompressed, masked the same way, compressed and
atomically replaced, keeping line count, mode and modification time; the
uploader resumes those by line number.

Every changed line is masked in memory and checked to hold nothing selected
before a byte is written. Links are skipped. Paths and content are never printed.
"""
import argparse
import json
import os
from pathlib import Path
import re
import tempfile

import zstandard

from personal_data_warehouse.card_redaction import sensitive_count
from personal_data_warehouse.card_scrub_selector import ScrubSelector, add_selector_arguments, selector_from_args

SUFFIXES = ('.jsonl', '.jsonl.zst')
# A JSON number's replacement is a quoted marker; its quotes carry the
# backslashes of however many strings it is nested in.
_QUOTED = re.compile(r'(\\*")\[.*\](\\*")')


def _decode(raw):
    return raw.decode('utf-8', 'surrogateescape')


def _encode(text):
    return text.encode('utf-8', 'surrogateescape')


def _fill(span, replacement):
    """Asterisks of the same byte length, still valid JSON for a bare number."""
    size = len(_encode(span))
    quoted = _QUOTED.fullmatch(replacement)
    if not quoted:
        return '*' * size
    fill = size - len(quoted[1]) - len(quoted[2])
    # Too deeply nested for its quotes to fit: a round number, which no rule selects.
    return quoted[1] + '*' * fill + quoted[2] if fill > 0 else '1' + '0' * (size - 1)


def _masked(line, selector):
    """(line of the same byte length, [(byte offset, bytes)]), checked clean."""
    edits = selector.edits(line)
    parts, patches, cursor, offset = [], [], 0, 0
    for start, end, replacement in edits:
        kept = line[cursor:start]
        fill = _fill(line[start:end], replacement)
        offset += len(_encode(kept))
        patches.append((offset, _encode(fill)))
        offset += len(_encode(fill))
        parts += [kept, fill]
        cursor = end
    result = ''.join(parts) + line[cursor:]
    if len(_encode(result)) != len(_encode(line)) or selector.count(result):
        raise RuntimeError('a masked line still holds a selected value or changed length; nothing written')
    return result, patches


def _belongs(line, session):
    if session not in line:
        return False
    try:
        parsed = json.loads(line)
    except ValueError:
        return False
    return isinstance(parsed, dict) and session in (parsed.get('sessionId'), parsed.get('session_id'))


def _scan(content, session, in_path, selector, counts):
    """[(line start, line, matches)] of the selected session's matching lines."""
    found, start = [], 0
    while start < len(content):
        end = content.find(b'\n', start)
        end = len(content) if end < 0 else end
        line = _decode(content[start:end])
        if in_path or _belongs(line, session):
            n = selector.count(line)
            if 'left_alone' in counts:
                counts['left_alone'] += max(0, sensitive_count(line) - n)
            if n:
                found.append((start, line, n))
        start = end + 1
    return found


def _patch_live(path, content, patches):
    with open(path, 'r+b') as stream:
        # The file may have grown since it was read; anything else is a rewrite.
        for offset, new in patches:
            if os.pread(stream.fileno(), len(new), offset) != content[offset:offset + len(new)]:
                raise RuntimeError('a transcript changed under the scrub; nothing more written, run it again')
        for offset, new in patches:
            os.pwrite(stream.fileno(), new, offset)
        os.fsync(stream.fileno())


def _replace_compressed(path, content, patches):
    clean = bytearray(content)
    for offset, new in patches:
        clean[offset:offset + len(new)] = new
    before = path.stat()
    fd, name = tempfile.mkstemp(dir=path.parent, prefix='.scrub-')
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(zstandard.ZstdCompressor().compress(bytes(clean)))
            stream.flush()
            os.fchmod(stream.fileno(), before.st_mode & 0o777)
            os.fsync(stream.fileno())
        if _read(Path(name), compressed=True) != clean:
            raise RuntimeError('masked transcript did not read back; original kept')
        os.utime(name, ns=(before.st_atime_ns, before.st_mtime_ns))
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def _read(path, *, compressed):
    if not compressed:
        return path.read_bytes()
    with open(path, 'rb') as stream, zstandard.ZstdDecompressor().stream_reader(stream, read_across_frames=True) as reader:
        return reader.read()


def scrub_jsonl(root: Path, session: str, *, apply=False, selector=None):
    selector = selector or ScrubSelector()
    counts = {'files': 0, 'lines': 0, 'matches': 0}
    if selector.scope != 'all':
        counts['left_alone'] = 0
    for path in sorted(p for p in root.rglob('*') if p.name.endswith(SUFFIXES)):
        if path.is_symlink() or not path.is_file():
            continue
        compressed = path.name.endswith('.zst')
        content = _read(path, compressed=compressed)
        found = _scan(content, session, session in str(path.relative_to(root)), selector, counts)
        if not found:
            continue
        counts['files'] += 1
        counts['lines'] += len(found)
        counts['matches'] += sum(n for _, _, n in found)
        if apply:
            patches = [(start + offset, new) for start, line, _ in found for offset, new in _masked(line, selector)[1]]
            (_replace_compressed if compressed else _patch_live)(path, content, patches)
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--root', type=Path, action='append', required=True, help='directory to search; repeatable')
    parser.add_argument('--session', action='append', required=True, help='session ID; repeatable')
    parser.add_argument('--apply', action='store_true')
    add_selector_arguments(parser)
    args = parser.parse_args()
    roots = [root.expanduser() for root in args.root]
    missing = sum(not root.is_dir() for root in roots)
    if missing:
        parser.error(f'{missing} --root is not a directory')
    selector = selector_from_args(args)

    def run(apply):
        report = {}
        for session in args.session:
            totals = report[session] = {}
            for root in roots:
                for key, n in scrub_jsonl(root, session, apply=apply, selector=selector).items():
                    totals[key] = totals.get(key, 0) + n
        return report

    report = run(args.apply)
    print(json.dumps(report))
    remaining = run(False) if args.apply else report
    if any(totals['matches'] for totals in remaining.values()):
        raise SystemExit('local verification failed: ' + ('copies' if args.scope == 'tax-id' else 'secrets') + ' remain')


if __name__ == '__main__':
    main()
