package cas

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"strconv"
	"strings"
)

// HashMode selects how blob content digests are computed and verified.
type HashMode int

const (
	// HashModeGitSHA1 computes Git's standard blob object hash:
	// sha1("blob " + strconv.Itoa(len(data)) + "\x00" + data) -> 40 hex chars.
	HashModeGitSHA1 HashMode = iota
	// HashModeRawSHA1 computes raw SHA-1 of data -> 40 hex chars.
	HashModeRawSHA1
	// HashModeSHA256 computes raw SHA-256 of data -> 64 hex chars.
	HashModeSHA256
)

var (
	// ErrNotFound is returned when a requested blob is not present in the CAS.
	ErrNotFound = errors.New("cas: blob not found")
	// ErrHashMismatch is returned when blob content does not match the declared hash.
	ErrHashMismatch = errors.New("cas: hash mismatch")
	// ErrInvalidSHA is returned when a SHA string has invalid length or non-hex characters.
	ErrInvalidSHA = errors.New("cas: invalid sha")
	// ErrInvalidStream is returned when a batch stream frame is malformed or truncated.
	ErrInvalidStream = errors.New("cas: invalid batch stream")
)

// ExpectedHexLen returns the expected hex string length for the HashMode.
func (m HashMode) ExpectedHexLen() int {
	switch m {
	case HashModeSHA256:
		return 64
	default:
		return 40
	}
}

// ComputeHash computes the lowercase hex digest of data according to mode.
func ComputeHash(mode HashMode, data []byte) string {
	switch mode {
	case HashModeRawSHA1:
		return RawSHA1(data)
	case HashModeSHA256:
		return RawSHA256(data)
	default:
		return GitBlobSHA1(data)
	}
}

// GitBlobSHA1 computes Git's blob object SHA-1: sha1("blob <len>\0<data>").
func GitBlobSHA1(data []byte) string {
	h := sha1.New()
	h.Write([]byte("blob "))
	h.Write([]byte(strconv.Itoa(len(data))))
	h.Write([]byte{0})
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

// RawSHA1 computes the raw SHA-1 hex digest of data.
func RawSHA1(data []byte) string {
	sum := sha1.Sum(data)
	return hex.EncodeToString(sum[:])
}

// RawSHA256 computes the raw SHA-256 hex digest of data.
func RawSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ValidateSHA normalizes and validates sha against the expected length for mode.
func ValidateSHA(mode HashMode, sha string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(sha))
	wantLen := mode.ExpectedHexLen()
	if len(norm) != wantLen {
		return "", fmt.Errorf("%w: expected %d hex chars, got %d", ErrInvalidSHA, wantLen, len(norm))
	}
	if !isLowerHex(norm) {
		return "", fmt.Errorf("%w: non-hex characters in %q", ErrInvalidSHA, sha)
	}
	return norm, nil
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isHexChar(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func newRawHasher(mode HashMode) hash.Hash {
	if mode == HashModeSHA256 {
		return sha256.New()
	}
	return sha1.New()
}
