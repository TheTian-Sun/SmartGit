package cas

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const (
	// extendedSHAMarker is a non-hex prefix byte used only for non-40-byte SHAs (e.g. 64-byte SHA-256).
	// Standard 40-byte Git SHA-1 blobs use the exact SPEC wire format:
	// [40B hex sha][8B uint64 big-endian len][raw bytes]
	extendedSHAMarker byte = 0x01

	// maxBatchBlobSize caps single-blob frame allocations against corrupt streams (256 MiB).
	maxBatchBlobSize uint64 = 256 << 20
)

// BlobData represents a single blob entry in a zstd batch stream.
type BlobData struct {
	SHA  string
	Data []byte
}

// WriteBatchStream encodes blobs into a zstd-compressed batch stream on w.
// Standard 40-char hex SHAs are framed strictly as:
//
//	[40B hex sha][8B uint64 big-endian len][raw bytes]
//
// Non-40-char SHAs (such as 64-char SHA-256) are prefixed with a 0x01 marker and 1-byte length.
func WriteBatchStream(w io.Writer, blobs []BlobData) error {
	enc, err := zstd.NewWriter(w)
	if err != nil {
		return fmt.Errorf("cas: create zstd writer: %w", err)
	}

	var lenBuf [8]byte
	for _, b := range blobs {
		sha := strings.ToLower(strings.TrimSpace(b.SHA))
		if len(sha) != 40 && len(sha) != 64 {
			_ = enc.Close()
			return fmt.Errorf("%w: unsupported sha length %d", ErrInvalidSHA, len(sha))
		}
		if !isLowerHex(sha) {
			_ = enc.Close()
			return fmt.Errorf("%w: non-hex sha %q", ErrInvalidSHA, b.SHA)
		}

		if len(sha) == 40 {
			if _, err := io.WriteString(enc, sha); err != nil {
				_ = enc.Close()
				return fmt.Errorf("cas: write sha: %w", err)
			}
		} else {
			header := [2]byte{extendedSHAMarker, byte(len(sha))}
			if _, err := enc.Write(header[:]); err != nil {
				_ = enc.Close()
				return fmt.Errorf("cas: write extended sha header: %w", err)
			}
			if _, err := io.WriteString(enc, sha); err != nil {
				_ = enc.Close()
				return fmt.Errorf("cas: write sha: %w", err)
			}
		}

		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(b.Data)))
		if _, err := enc.Write(lenBuf[:]); err != nil {
			_ = enc.Close()
			return fmt.Errorf("cas: write len: %w", err)
		}
		if len(b.Data) > 0 {
			if _, err := enc.Write(b.Data); err != nil {
				_ = enc.Close()
				return fmt.Errorf("cas: write blob data: %w", err)
			}
		}
	}

	if err := enc.Close(); err != nil {
		return fmt.Errorf("cas: close zstd writer: %w", err)
	}
	return nil
}

// ReadBatchStream decodes a zstd-compressed batch stream from r and invokes onBlob
// for each decoded blob.
func ReadBatchStream(r io.Reader, onBlob func(sha string, data []byte) error) error {
	dec, err := zstd.NewReader(r)
	if err != nil {
		return fmt.Errorf("cas: create zstd reader: %w", err)
	}
	defer dec.Close()

	br := bufio.NewReaderSize(dec, 64*1024)
	var lenBuf [8]byte

	for {
		first, err := br.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("%w: %v", ErrInvalidStream, err)
		}

		var shaBytes []byte
		if first == extendedSHAMarker {
			shaLen, err := br.ReadByte()
			if err != nil {
				return fmt.Errorf("%w: read sha len: %v", ErrInvalidStream, err)
			}
			if shaLen == 0 {
				return fmt.Errorf("%w: zero sha len", ErrInvalidStream)
			}
			shaBytes = make([]byte, shaLen)
			if _, err := io.ReadFull(br, shaBytes); err != nil {
				return fmt.Errorf("%w: read extended sha: %v", ErrInvalidStream, err)
			}
		} else {
			if !isHexChar(first) {
				return fmt.Errorf("%w: unexpected frame byte 0x%02x", ErrInvalidStream, first)
			}
			shaBytes = make([]byte, 40)
			shaBytes[0] = first
			if _, err := io.ReadFull(br, shaBytes[1:]); err != nil {
				return fmt.Errorf("%w: read 40B sha: %v", ErrInvalidStream, err)
			}
		}

		sha := strings.ToLower(string(shaBytes))
		if !isLowerHex(sha) {
			return fmt.Errorf("%w: invalid hex sha %q", ErrInvalidSHA, sha)
		}

		if _, err := io.ReadFull(br, lenBuf[:]); err != nil {
			return fmt.Errorf("%w: read blob len: %v", ErrInvalidStream, err)
		}
		dataLen := binary.BigEndian.Uint64(lenBuf[:])
		if dataLen > maxBatchBlobSize {
			return fmt.Errorf("%w: blob size %d exceeds max %d", ErrInvalidStream, dataLen, maxBatchBlobSize)
		}

		data := make([]byte, dataLen)
		if dataLen > 0 {
			if _, err := io.ReadFull(br, data); err != nil {
				return fmt.Errorf("%w: read blob data: %v", ErrInvalidStream, err)
			}
		}

		if onBlob != nil {
			if err := onBlob(sha, data); err != nil {
				return err
			}
		}
	}
}

// WriteBatchStream reads the requested SHAs from the store and writes them as a zstd batch stream.
func (s *Store) WriteBatchStream(w io.Writer, shas []string) error {
	blobs := make([]BlobData, 0, len(shas))
	for _, sha := range shas {
		data, err := s.Get(sha)
		if err != nil {
			return err
		}
		norm, _ := ValidateSHA(s.hashMode, sha)
		blobs = append(blobs, BlobData{SHA: norm, Data: data})
	}
	return WriteBatchStream(w, blobs)
}

// ImportBatchStream decodes a zstd batch stream and verifies & stores every blob into s.
func (s *Store) ImportBatchStream(r io.Reader) (int, error) {
	count := 0
	err := ReadBatchStream(r, func(sha string, data []byte) error {
		if err := s.PutVerified(sha, data); err != nil {
			return err
		}
		count++
		return nil
	})
	return count, err
}
