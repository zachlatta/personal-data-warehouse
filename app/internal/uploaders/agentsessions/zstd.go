package agentsessions

import (
	"io"
	"os"

	"github.com/klauspost/compress/zstd"
)

// readZstdFile decompresses a whole zstd-compressed transcript. A settled
// Codex rollout is at most tens of MB decompressed (78 MB was porygon's
// largest on 2026-11-29); the plain path also reads a file's unread bytes
// into memory at once.
func readZstdFile(path string) ([]byte, error) {
	handle, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer handle.Close()
	decoder, err := zstd.NewReader(handle, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	defer decoder.Close()
	return io.ReadAll(decoder)
}
