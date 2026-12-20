package sparse

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// TC-SPARSE-01: Cone/prefix path matching accuracy across 1,000 files.
func TestTCSparse01_MatchPaths(t *testing.T) {
	entries := make([]TreeEntry, 0, 1000)

	// Target matches: 100 files under services/pay/** + root Makefile.
	entries = append(entries, TreeEntry{Path: "Makefile", Mode: "100644", BlobSHA: "sha-root-makefile", Size: 128})
	for i := 0; i < 100; i++ {
		sub := fmt.Sprintf("services/pay/pkg%d/file_%03d.go", i%5, i)
		entries = append(entries, TreeEntry{Path: sub, Mode: "100644", BlobSHA: fmt.Sprintf("sha-pay-%d", i), Size: int64(100 + i)})
	}

	// Traps that MUST NOT match:
	// - services/payment-v2/** (prefix trap)
	// - other/Makefile (basename trap)
	// - Makefile.local (file prefix trap)
	entries = append(entries,
		TreeEntry{Path: "other/Makefile", Mode: "100644", BlobSHA: "sha-other-makefile", Size: 64},
		TreeEntry{Path: "services/other/Makefile", Mode: "100644", BlobSHA: "sha-nested-makefile", Size: 64},
		TreeEntry{Path: "Makefile.local", Mode: "100644", BlobSHA: "sha-makefile-local", Size: 64},
		TreeEntry{Path: "services/pay_old/main.go", Mode: "100644", BlobSHA: "sha-pay-old", Size: 64},
	)
	for i := 0; i < 200; i++ {
		sub := fmt.Sprintf("services/payment-v2/mod%d/file_%03d.go", i%4, i)
		entries = append(entries, TreeEntry{Path: sub, Mode: "100644", BlobSHA: fmt.Sprintf("sha-payv2-%d", i), Size: int64(200 + i)})
	}

	// Fill up to 1,000 entries with unrelated files.
	for i := len(entries); i < 1000; i++ {
		sub := fmt.Sprintf("libs/mod%d/item_%04d.go", i%10, i)
		entries = append(entries, TreeEntry{Path: sub, Mode: "100644", BlobSHA: fmt.Sprintf("sha-lib-%d", i), Size: int64(50 + i)})
	}

	if len(entries) != 1000 {
		t.Fatalf("expected 1000 entries, got %d", len(entries))
	}

	matched := MatchPaths(entries, []string{"services/pay", "Makefile"})
	if len(matched) != 101 {
		t.Fatalf("expected exactly 101 matched entries (100 services/pay/** + 1 root Makefile), got %d", len(matched))
	}

	matchedSet := make(map[string]bool, len(matched))
	for _, m := range matched {
		matchedSet[m.Path] = true
	}

	if !matchedSet["Makefile"] {
		t.Fatalf("root Makefile was not matched")
	}
	for _, forbidden := range []string{
		"other/Makefile",
		"services/other/Makefile",
		"Makefile.local",
		"services/pay_old/main.go",
		"services/payment-v2/mod0/file_000.go",
	} {
		if matchedSet[forbidden] {
			t.Fatalf("forbidden path %q was falsely matched", forbidden)
		}
	}
}

// TC-SPARSE-02: ProfileHash determinism under duplicates, ordering, and trailing slashes.
func TestTCSparse02_ProfileHashDeterminism(t *testing.T) {
	p1 := []string{"b/c", "a/", "a"}
	p2 := []string{"a", "b/c/"}

	n1 := NormalizePaths(p1)
	n2 := NormalizePaths(p2)
	if len(n1) != 2 || len(n2) != 2 || n1[0] != "a" || n1[1] != "b/c" || n2[0] != "a" || n2[1] != "b/c" {
		t.Fatalf("unexpected normalized paths: n1=%v n2=%v", n1, n2)
	}

	h1 := ProfileHash(p1)
	h2 := ProfileHash(p2)
	if h1 != h2 {
		t.Fatalf("ProfileHash mismatch: %s != %s", h1, h2)
	}
	if len(h1) != 64 {
		t.Fatalf("expected 64-char SHA-256 hex digest, got len %d (%q)", len(h1), h1)
	}

	// Different path set must produce a different hash.
	h3 := ProfileHash([]string{"a", "b/d"})
	if h3 == h1 {
		t.Fatalf("different path sets produced identical ProfileHash")
	}
}

// TC-SPARSE-03: Pack/Unpack 500 random files with zstd + reject 1-byte corruption cleanly.
func TestTCSparse03_PackUnpackAndCorruption(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const fileCount = 500

	inputs := make([]ArchiveFile, fileCount)
	for i := 0; i < fileCount; i++ {
		size := rng.Intn(2048) // includes 0-byte and multi-KB files
		data := make([]byte, size)
		_, _ = rng.Read(data)

		mode := os.FileMode(0o644)
		if i%5 == 0 {
			mode = 0o755
		}
		sum := sha256.Sum256(data)
		inputs[i] = ArchiveFile{
			Path:    fmt.Sprintf("dir%02d/sub%02d/file_%03d.dat", i%10, (i/10)%10, i),
			Mode:    mode,
			BlobSHA: fmt.Sprintf("%040x", i),
			SHA256:  hex.EncodeToString(sum[:]),
			Data:    data,
		}
	}

	var archiveBuf bytes.Buffer
	if err := PackArchive(&archiveBuf, inputs); err != nil {
		t.Fatalf("PackArchive failed: %v", err)
	}
	archiveBytes := archiveBuf.Bytes()

	// 1. Valid archive unpacks cleanly with 100% matching paths, modes, and SHA-256.
	goodDir := t.TempDir()
	unpacked, err := UnpackArchive(bytes.NewReader(archiveBytes), goodDir)
	if err != nil {
		t.Fatalf("UnpackArchive valid archive failed: %v", err)
	}
	if len(unpacked) != fileCount {
		t.Fatalf("unpacked count mismatch: got %d, want %d", len(unpacked), fileCount)
	}

	for i, want := range inputs {
		got := unpacked[i]
		if got.Path != want.Path {
			t.Fatalf("file[%d] path mismatch: got %q, want %q", i, got.Path, want.Path)
		}
		if got.Mode != want.Mode {
			t.Fatalf("file[%d] mode mismatch: got %o, want %o", i, got.Mode, want.Mode)
		}
		if got.SHA256 != want.SHA256 {
			t.Fatalf("file[%d] SHA256 mismatch: got %s, want %s", i, got.SHA256, want.SHA256)
		}
		if !bytes.Equal(got.Data, want.Data) {
			t.Fatalf("file[%d] data mismatch", i)
		}

		diskPath := filepath.Join(goodDir, filepath.FromSlash(want.Path))
		info, err := os.Stat(diskPath)
		if err != nil {
			t.Fatalf("stat %s: %v", diskPath, err)
		}
		if info.Mode().Perm() != want.Mode {
			t.Fatalf("disk perm mismatch for %s: got %o, want %o", want.Path, info.Mode().Perm(), want.Mode)
		}
		diskData, err := os.ReadFile(diskPath)
		if err != nil {
			t.Fatalf("read %s: %v", diskPath, err)
		}
		diskSum := sha256.Sum256(diskData)
		if hex.EncodeToString(diskSum[:]) != want.SHA256 {
			t.Fatalf("disk SHA256 mismatch for %s", want.Path)
		}
	}

	// 2. Flip 1 byte at several offsets (start, middle, end) and assert rejection + empty destDir.
	flipOffsets := []int{0, len(archiveBytes) / 2, len(archiveBytes) - 1}
	for _, off := range flipOffsets {
		corrupt := make([]byte, len(archiveBytes))
		copy(corrupt, archiveBytes)
		corrupt[off] ^= 0x01

		badDir := t.TempDir()
		_, err := UnpackArchive(bytes.NewReader(corrupt), badDir)
		if err == nil {
			t.Fatalf("expected error for 1-byte corruption at offset %d, got nil", off)
		}

		entries, readErr := os.ReadDir(badDir)
		if readErr != nil {
			t.Fatalf("ReadDir(%s): %v", badDir, readErr)
		}
		if len(entries) != 0 {
			t.Fatalf("corrupted archive at offset %d left %d dirty entries in destDir", off, len(entries))
		}
	}
}
