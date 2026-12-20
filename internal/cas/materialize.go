package cas

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// MaterializeFile places the blob identified by sha at destPath.
//
// When readOnly is true:
//   - Preserves read-only protection (0444, or 0555 if executable bit is set in mode on reflink/copy)
//     so ordinary writes fail with Permission Denied and can never corrupt CAS objects.
//   - Attempts Reflink -> hardlink (for non-executable files, preserving the 0444 CAS inode) -> copy.
//
// When readOnly is false:
//   - NEVER hardlinks to the CAS file.
//   - Attempts Reflink -> isolated file copy so edits in the workspace never affect the CAS.
func (s *Store) MaterializeFile(sha, destPath string, mode os.FileMode, readOnly bool) error {
	norm, err := ValidateSHA(s.hashMode, sha)
	if err != nil {
		return err
	}

	destDir := filepath.Dir(destPath)
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return fmt.Errorf("cas: mkdir dest parent: %w", err)
	}

	// Remove any existing destination before linking/copying so we never write through
	// an existing hardlink.
	if err := os.Remove(destPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("cas: remove existing dest: %w", err)
	}

	// Hold a short internal lease while materializing so concurrent LRU eviction
	// cannot delete the source blob mid-materialization.
	leaseID := s.AcquireLease([]string{norm})
	defer s.ReleaseLease(leaseID)

	s.mu.Lock()
	meta, ok := s.blobs[norm]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrNotFound, norm)
	}
	s.touchLocked(meta)
	srcPath := s.blobPathUnsafe(norm)
	s.mu.Unlock()

	if readOnly {
		roPerm := readOnlyPerm(mode)
		// 1. Try copy-on-write Reflink first (zero copy, isolated inode, exact read-only perm).
		if err := tryReflink(srcPath, destPath, roPerm); err == nil {
			return nil
		}
		// 2. Try hardlink to the 0444 CAS blob (only when executable bit is not required,
		// since we must never chmod a hardlinked CAS inode).
		if mode&0111 == 0 {
			if err := os.Link(srcPath, destPath); err == nil {
				return nil
			}
		}
		// 3. Fallback to atomic copy with read-only permissions.
		return copyFileAtomic(srcPath, destPath, roPerm)
	}

	// readOnly == false: NEVER hardlink to CAS!
	rwPerm := readWritePerm(mode)
	if err := tryReflink(srcPath, destPath, rwPerm); err == nil {
		return nil
	}
	return copyFileAtomic(srcPath, destPath, rwPerm)
}

func readOnlyPerm(mode os.FileMode) os.FileMode {
	if mode&0111 != 0 {
		return 0555
	}
	return 0444
}

func readWritePerm(mode os.FileMode) os.FileMode {
	perm := mode.Perm()
	if perm == 0 {
		return 0644
	}
	// Ensure owner write bit is set for writable materialization.
	return perm | 0200
}

func copyFileAtomic(srcPath, destPath string, perm os.FileMode) error {
	src, err := os.Open(srcPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrNotFound, srcPath)
		}
		return fmt.Errorf("cas: open source: %w", err)
	}
	defer src.Close()

	destDir := filepath.Dir(destPath)
	tmp, err := os.CreateTemp(destDir, ".smartgit-mat-*.tmp")
	if err != nil {
		return fmt.Errorf("cas: create materialize temp: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(tmp, src); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("cas: copy blob: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("cas: close materialized temp: %w", err)
	}
	if err := os.Chmod(tmpPath, perm); err != nil {
		return fmt.Errorf("cas: chmod materialized temp: %w", err)
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		return fmt.Errorf("cas: rename materialized file: %w", err)
	}
	cleanup = false
	return nil
}
