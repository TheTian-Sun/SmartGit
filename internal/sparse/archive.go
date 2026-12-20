package sparse

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/klauspost/compress/zstd"
)

var (
	archiveMagicHeader = []byte("SGSA0001")
	archiveMagicFooter = []byte("SGSAEND1")

	// ErrArchiveCorrupt indicates failed integrity, checksum, or framing validation.
	ErrArchiveCorrupt = errors.New("sparse: archive integrity check failed")
	// ErrInvalidPath indicates an unsafe archive member path (e.g. absolute or traversal).
	ErrInvalidPath = errors.New("sparse: invalid archive member path")
)

const (
	maxArchiveEntries    = 1_000_000
	maxArchivePathLen    = 4096
	maxArchiveBlobSHALen = 128
)

// ArchiveFile represents a single file stored in a Sparse Profile Archive.
type ArchiveFile struct {
	Path    string      `json:"path"`
	Mode    os.FileMode `json:"mode"`
	BlobSHA string      `json:"blob_sha,omitempty"`
	SHA256  string      `json:"sha256,omitempty"`
	Data    []byte      `json:"-"`
}

func validateArchivePath(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("%w: empty path", ErrInvalidPath)
	}
	if strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "\\") {
		return "", fmt.Errorf("%w: absolute path %q", ErrInvalidPath, raw)
	}
	cleaned := path.Clean(strings.ReplaceAll(raw, "\\", "/"))
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: path traversal %q", ErrInvalidPath, raw)
	}
	return cleaned, nil
}

// PackArchive encodes entries into a zstd-compressed Sparse Profile Archive with
// per-file SHA-256 digests, a whole-archive SHA-256 trailer, and zstd frame CRC.
func PackArchive(w io.Writer, entries []ArchiveFile) error {
	zw, err := zstd.NewWriter(w, zstd.WithEncoderCRC(true))
	if err != nil {
		return fmt.Errorf("sparse: create zstd writer: %w", err)
	}

	archiveHash := sha256.New()
	mw := io.MultiWriter(zw, archiveHash)

	writeAll := func(b []byte) error {
		_, err := mw.Write(b)
		return err
	}

	// Header: magic + uint32 entry count.
	if err := writeAll(archiveMagicHeader); err != nil {
		_ = zw.Close()
		return err
	}
	var countBuf [4]byte
	binary.BigEndian.PutUint32(countBuf[:], uint32(len(entries)))
	if err := writeAll(countBuf[:]); err != nil {
		_ = zw.Close()
		return err
	}

	for _, entry := range entries {
		cleanPath, err := validateArchivePath(entry.Path)
		if err != nil {
			_ = zw.Close()
			return err
		}
		if len(cleanPath) > maxArchivePathLen {
			_ = zw.Close()
			return fmt.Errorf("%w: path too long %q", ErrInvalidPath, cleanPath)
		}
		if len(entry.BlobSHA) > maxArchiveBlobSHALen {
			_ = zw.Close()
			return fmt.Errorf("sparse: blob SHA too long for %q", cleanPath)
		}

		perm := entry.Mode & os.ModePerm
		if perm == 0 {
			perm = 0o644
		}

		sum := sha256.Sum256(entry.Data)
		sumHex := hex.EncodeToString(sum[:])
		if entry.SHA256 != "" && !strings.EqualFold(entry.SHA256, sumHex) {
			_ = zw.Close()
			return fmt.Errorf("%w: input SHA256 mismatch for %q", ErrArchiveCorrupt, cleanPath)
		}

		// [4B pathLen][path][4B mode][2B blobSHALen][blobSHA][32B sha256][8B dataLen][data]
		var metaBuf [4]byte
		binary.BigEndian.PutUint32(metaBuf[:], uint32(len(cleanPath)))
		if err := writeAll(metaBuf[:]); err != nil {
			_ = zw.Close()
			return err
		}
		if err := writeAll([]byte(cleanPath)); err != nil {
			_ = zw.Close()
			return err
		}

		binary.BigEndian.PutUint32(metaBuf[:], uint32(perm))
		if err := writeAll(metaBuf[:]); err != nil {
			_ = zw.Close()
			return err
		}

		var shaLenBuf [2]byte
		binary.BigEndian.PutUint16(shaLenBuf[:], uint16(len(entry.BlobSHA)))
		if err := writeAll(shaLenBuf[:]); err != nil {
			_ = zw.Close()
			return err
		}
		if len(entry.BlobSHA) > 0 {
			if err := writeAll([]byte(entry.BlobSHA)); err != nil {
				_ = zw.Close()
				return err
			}
		}

		if err := writeAll(sum[:]); err != nil {
			_ = zw.Close()
			return err
		}

		var dataLenBuf [8]byte
		binary.BigEndian.PutUint64(dataLenBuf[:], uint64(len(entry.Data)))
		if err := writeAll(dataLenBuf[:]); err != nil {
			_ = zw.Close()
			return err
		}
		if len(entry.Data) > 0 {
			if err := writeAll(entry.Data); err != nil {
				_ = zw.Close()
				return err
			}
		}
	}

	// Trailer: footer magic (included in archiveHash) + 32-byte archiveHash.
	if err := writeAll(archiveMagicFooter); err != nil {
		_ = zw.Close()
		return err
	}
	finalDigest := archiveHash.Sum(nil)
	if _, err := zw.Write(finalDigest); err != nil {
		_ = zw.Close()
		return err
	}

	if err := zw.Close(); err != nil {
		return fmt.Errorf("sparse: close zstd writer: %w", err)
	}
	return nil
}

// UnpackArchive decodes and fully verifies a zstd-compressed Sparse Profile Archive
// BEFORE writing any files into destDir. Any corruption (including a 1-byte flip
// anywhere in the compressed stream) fails cleanly without leaving dirty files in destDir.
// If destDir is empty, files are verified and returned without writing to disk.
func UnpackArchive(r io.Reader, destDir string) ([]ArchiveFile, error) {
	zr, err := zstd.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("%w: open zstd reader: %v", ErrArchiveCorrupt, err)
	}
	defer zr.Close()

	archiveHash := sha256.New()
	tr := io.TeeReader(zr, archiveHash)

	// Read and verify header magic.
	magic := make([]byte, len(archiveMagicHeader))
	if _, err := io.ReadFull(tr, magic); err != nil {
		return nil, fmt.Errorf("%w: read header magic: %v", ErrArchiveCorrupt, err)
	}
	if !bytes.Equal(magic, archiveMagicHeader) {
		return nil, fmt.Errorf("%w: invalid header magic", ErrArchiveCorrupt)
	}

	var countBuf [4]byte
	if _, err := io.ReadFull(tr, countBuf[:]); err != nil {
		return nil, fmt.Errorf("%w: read entry count: %v", ErrArchiveCorrupt, err)
	}
	entryCount := binary.BigEndian.Uint32(countBuf[:])
	if entryCount > maxArchiveEntries {
		return nil, fmt.Errorf("%w: entry count %d exceeds limit", ErrArchiveCorrupt, entryCount)
	}

	files := make([]ArchiveFile, 0, entryCount)
	seenPaths := make(map[string]struct{}, entryCount)

	for i := uint32(0); i < entryCount; i++ {
		var u32Buf [4]byte
		if _, err := io.ReadFull(tr, u32Buf[:]); err != nil {
			return nil, fmt.Errorf("%w: read path len: %v", ErrArchiveCorrupt, err)
		}
		pathLen := binary.BigEndian.Uint32(u32Buf[:])
		if pathLen == 0 || pathLen > maxArchivePathLen {
			return nil, fmt.Errorf("%w: invalid path length %d", ErrArchiveCorrupt, pathLen)
		}

		pathBytes := make([]byte, pathLen)
		if _, err := io.ReadFull(tr, pathBytes); err != nil {
			return nil, fmt.Errorf("%w: read path: %v", ErrArchiveCorrupt, err)
		}
		cleanPath, err := validateArchivePath(string(pathBytes))
		if err != nil {
			return nil, err
		}
		if _, dup := seenPaths[cleanPath]; dup {
			return nil, fmt.Errorf("%w: duplicate entry path %q", ErrArchiveCorrupt, cleanPath)
		}
		seenPaths[cleanPath] = struct{}{}

		if _, err := io.ReadFull(tr, u32Buf[:]); err != nil {
			return nil, fmt.Errorf("%w: read file mode: %v", ErrArchiveCorrupt, err)
		}
		mode := os.FileMode(binary.BigEndian.Uint32(u32Buf[:])) & os.ModePerm
		if mode == 0 {
			mode = 0o644
		}

		var shaLenBuf [2]byte
		if _, err := io.ReadFull(tr, shaLenBuf[:]); err != nil {
			return nil, fmt.Errorf("%w: read blob SHA len: %v", ErrArchiveCorrupt, err)
		}
		blobSHALen := binary.BigEndian.Uint16(shaLenBuf[:])
		if blobSHALen > maxArchiveBlobSHALen {
			return nil, fmt.Errorf("%w: blob SHA len %d exceeds limit", ErrArchiveCorrupt, blobSHALen)
		}
		var blobSHA string
		if blobSHALen > 0 {
			b := make([]byte, blobSHALen)
			if _, err := io.ReadFull(tr, b); err != nil {
				return nil, fmt.Errorf("%w: read blob SHA: %v", ErrArchiveCorrupt, err)
			}
			blobSHA = string(b)
		}

		var expectedSHA [32]byte
		if _, err := io.ReadFull(tr, expectedSHA[:]); err != nil {
			return nil, fmt.Errorf("%w: read file SHA-256: %v", ErrArchiveCorrupt, err)
		}

		var dataLenBuf [8]byte
		if _, err := io.ReadFull(tr, dataLenBuf[:]); err != nil {
			return nil, fmt.Errorf("%w: read data len: %v", ErrArchiveCorrupt, err)
		}
		dataLen := binary.BigEndian.Uint64(dataLenBuf[:])

		data := make([]byte, dataLen)
		if dataLen > 0 {
			if _, err := io.ReadFull(tr, data); err != nil {
				return nil, fmt.Errorf("%w: read file data for %q: %v", ErrArchiveCorrupt, cleanPath, err)
			}
		}

		actualSHA := sha256.Sum256(data)
		if actualSHA != expectedSHA {
			return nil, fmt.Errorf("%w: SHA-256 mismatch for %q", ErrArchiveCorrupt, cleanPath)
		}

		files = append(files, ArchiveFile{
			Path:    cleanPath,
			Mode:    mode,
			BlobSHA: blobSHA,
			SHA256:  hex.EncodeToString(actualSHA[:]),
			Data:    data,
		})
	}

	// Read and verify footer magic (still hashed into archiveHash).
	footer := make([]byte, len(archiveMagicFooter))
	if _, err := io.ReadFull(tr, footer); err != nil {
		return nil, fmt.Errorf("%w: read footer magic: %v", ErrArchiveCorrupt, err)
	}
	if !bytes.Equal(footer, archiveMagicFooter) {
		return nil, fmt.Errorf("%w: invalid footer magic", ErrArchiveCorrupt)
	}

	// Read expected whole-archive SHA-256 directly from zr (NOT through TeeReader).
	var expectedArchiveSHA [32]byte
	if _, err := io.ReadFull(zr, expectedArchiveSHA[:]); err != nil {
		return nil, fmt.Errorf("%w: read archive digest: %v", ErrArchiveCorrupt, err)
	}
	actualArchiveSHA := archiveHash.Sum(nil)
	if !bytes.Equal(actualArchiveSHA, expectedArchiveSHA[:]) {
		return nil, fmt.Errorf("%w: whole-archive SHA-256 mismatch", ErrArchiveCorrupt)
	}

	// Drain to EOF so zstd validates its frame CRC checksum and rejects trailing garbage.
	var extra [1]byte
	n, err := zr.Read(extra[:])
	if n > 0 {
		return nil, fmt.Errorf("%w: unexpected trailing data after archive trailer", ErrArchiveCorrupt)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: zstd stream verification failed: %v", ErrArchiveCorrupt, err)
	}

	// All integrity checks passed. Now materialize cleanly into destDir.
	if destDir != "" {
		if err := writeFilesToDir(destDir, files); err != nil {
			return nil, err
		}
	}

	return files, nil
}

func writeFilesToDir(destDir string, files []ArchiveFile) error {
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return fmt.Errorf("sparse: resolve dest dir: %w", err)
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return fmt.Errorf("sparse: create dest dir: %w", err)
	}

	written := make([]string, 0, len(files))
	cleanup := func() {
		for _, p := range written {
			_ = os.Chmod(p, 0o600)
			_ = os.Remove(p)
		}
	}

	for _, f := range files {
		target := filepath.Join(absDest, filepath.FromSlash(f.Path))
		// Defense-in-depth containment check.
		rel, err := filepath.Rel(absDest, target)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			cleanup()
			return fmt.Errorf("%w: %q escapes destination", ErrInvalidPath, f.Path)
		}

		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			cleanup()
			return fmt.Errorf("sparse: create parent dir for %q: %w", f.Path, err)
		}

		// Write with 0600 first so even read-only target modes (e.g. 0444) can be created,
		// then explicitly chmod to the exact requested mode (bypassing umask).
		if err := os.WriteFile(target, f.Data, 0o600); err != nil {
			cleanup()
			return fmt.Errorf("sparse: write %q: %w", f.Path, err)
		}
		written = append(written, target)

		if err := os.Chmod(target, f.Mode); err != nil {
			cleanup()
			return fmt.Errorf("sparse: chmod %q: %w", f.Path, err)
		}
	}

	return nil
}
