package p2p

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
)

// DefaultChunkSize is the default P2P chunk size (4 MiB).
const DefaultChunkSize int64 = 4 * 1024 * 1024

// ChunkInfo describes a single immutable chunk within an asset.
type ChunkInfo struct {
	Index  int    `json:"index"`
	Offset int64  `json:"offset"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// ChunkManifest describes an asset split into content-addressed chunks.
type ChunkManifest struct {
	AssetID     string      `json:"asset_id"`
	TotalSize   int64       `json:"total_size"`
	ChunkSize   int64       `json:"chunk_size"`
	TotalSHA256 string      `json:"total_sha256"`
	Chunks      []ChunkInfo `json:"chunks"`
}

// BuildManifest reads filePath and builds a ChunkManifest with per-chunk and whole-file SHA-256 digests.
func BuildManifest(assetID string, filePath string, chunkSize int64) (*ChunkManifest, error) {
	if assetID == "" {
		return nil, fmt.Errorf("p2p: assetID must not be empty")
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	f, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("p2p: open %s: %w", filePath, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("p2p: stat %s: %w", filePath, err)
	}
	totalSize := info.Size()

	totalHasher := sha256.New()
	var chunks []ChunkInfo
	if totalSize > 0 {
		numChunks := int((totalSize + chunkSize - 1) / chunkSize)
		chunks = make([]ChunkInfo, 0, numChunks)
		buf := make([]byte, chunkSize)
		var offset int64
		for idx := 0; offset < totalSize; idx++ {
			want := chunkSize
			if remaining := totalSize - offset; remaining < want {
				want = remaining
			}
			n, rerr := io.ReadFull(f, buf[:want])
			if rerr != nil {
				return nil, fmt.Errorf("p2p: read chunk %d of %s: %w", idx, filePath, rerr)
			}
			data := buf[:n]
			totalHasher.Write(data)
			chunkSum := sha256.Sum256(data)
			chunks = append(chunks, ChunkInfo{
				Index:  idx,
				Offset: offset,
				Size:   int64(n),
				SHA256: hex.EncodeToString(chunkSum[:]),
			})
			offset += int64(n)
		}
	}

	return &ChunkManifest{
		AssetID:     assetID,
		TotalSize:   totalSize,
		ChunkSize:   chunkSize,
		TotalSHA256: hex.EncodeToString(totalHasher.Sum(nil)),
		Chunks:      chunks,
	}, nil
}

// BuildManifestFromBytes constructs a ChunkManifest from an in-memory byte slice.
func BuildManifestFromBytes(assetID string, data []byte, chunkSize int64) *ChunkManifest {
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	totalSum := sha256.Sum256(data)
	totalSize := int64(len(data))

	var chunks []ChunkInfo
	if totalSize > 0 {
		numChunks := int((totalSize + chunkSize - 1) / chunkSize)
		chunks = make([]ChunkInfo, 0, numChunks)
		var offset int64
		for idx := 0; offset < totalSize; idx++ {
			end := offset + chunkSize
			if end > totalSize {
				end = totalSize
			}
			part := data[offset:end]
			sum := sha256.Sum256(part)
			chunks = append(chunks, ChunkInfo{
				Index:  idx,
				Offset: offset,
				Size:   int64(len(part)),
				SHA256: hex.EncodeToString(sum[:]),
			})
			offset = end
		}
	}

	return &ChunkManifest{
		AssetID:     assetID,
		TotalSize:   totalSize,
		ChunkSize:   chunkSize,
		TotalSHA256: hex.EncodeToString(totalSum[:]),
		Chunks:      chunks,
	}
}

// SHA256Hex computes the lowercase hex SHA-256 digest of data.
func SHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// VerifyChunk returns true iff data's SHA-256 matches expectedSHA256.
func VerifyChunk(data []byte, expectedSHA256 string) bool {
	return SHA256Hex(data) == expectedSHA256
}

// FileSHA256 computes the SHA-256 hex digest of a file on disk.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
