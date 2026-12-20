package cas

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func assertNoTempFiles(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if strings.HasSuffix(d.Name(), ".tmp") || strings.HasPrefix(rel, "tmp"+string(filepath.Separator)) {
			t.Errorf("unexpected residual temp file: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk root %s: %v", root, err)
	}
}

// TC-CAS-01: Concurrent idempotent writes (32 goroutines), 0444 permission,
// and rejection of mismatched SHA with zero residual temp files.
func TestCAS_TC_CAS_01_ConcurrentWriteVerifyAndPerms(t *testing.T) {
	root := t.TempDir()
	store, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	payload := bytes.Repeat([]byte("smartgit-cas-concurrent-blob-data\n"), 2048)
	expectedSHA := GitBlobSHA1(payload)

	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if id%2 == 0 {
				if err := store.PutVerified(expectedSHA, payload); err != nil {
					errs <- fmt.Errorf("worker %d PutVerified: %w", id, err)
				}
			} else {
				gotSHA, err := store.Put(payload)
				if err != nil {
					errs <- fmt.Errorf("worker %d Put: %w", id, err)
					return
				}
				if gotSHA != expectedSHA {
					errs <- fmt.Errorf("worker %d sha mismatch: got %s want %s", id, gotSHA, expectedSHA)
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// Verify path layout <root>/blobs/<sha[:2]>/<sha> and strict 0444 permission.
	blobPath := filepath.Join(root, "blobs", expectedSHA[:2], expectedSHA)
	fi, err := os.Stat(blobPath)
	if err != nil {
		t.Fatalf("stat blob %s: %v", blobPath, err)
	}
	if fi.Mode().Perm() != 0444 {
		t.Fatalf("expected blob perm 0444, got %04o", fi.Mode().Perm())
	}

	// Verify content integrity.
	got, err := store.Get(expectedSHA)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("stored blob content mismatch: got %d bytes, want %d bytes", len(got), len(payload))
	}

	// Verify bad data with mismatched SHA is rejected and leaves no temp files.
	badData := append([]byte(nil), payload...)
	badData[0] ^= 0xff
	fakeSHA := GitBlobSHA1([]byte("different-content"))
	if err := store.PutVerified(fakeSHA, badData); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("expected ErrHashMismatch for mismatched data, got %v", err)
	}
	if store.Has(fakeSHA) {
		t.Fatalf("corrupted blob must not be present in store")
	}

	// Also verify PutVerifiedReader rejects mismatched data in RawSHA256 mode without leaving temp files.
	sha256Store, err := NewStoreWithOptions(t.TempDir(), Options{HashMode: HashModeSHA256})
	if err != nil {
		t.Fatalf("NewStoreWithOptions SHA256: %v", err)
	}
	wrong256 := RawSHA256([]byte("expected"))
	if err := sha256Store.PutVerifiedReader(wrong256, bytes.NewReader([]byte("tampered"))); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("expected ErrHashMismatch from PutVerifiedReader, got %v", err)
	}
	assertNoTempFiles(t, root)
	assertNoTempFiles(t, sha256Store.Root())
}

// TC-CAS-02: Zstd batch stream encode/decode for 200 blobs including 0-byte and 1 MB blobs.
func TestCAS_TC_CAS_02_BatchStreamRoundTrip(t *testing.T) {
	srcStore, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore src: %v", err)
	}
	dstStore, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore dst: %v", err)
	}

	const totalBlobs = 200
	blobs := make([]BlobData, 0, totalBlobs)
	rawTotalBytes := 0

	for i := 0; i < totalBlobs; i++ {
		var data []byte
		switch i {
		case 0:
			// 0-byte empty file
			data = []byte{}
		case 1:
			// 1 MB compressible source-like file
			unit := []byte("func handleRequest(ctx context.Context, repo string) error { return nil }\n")
			data = bytes.Repeat(unit, (1<<20)/len(unit)+1)[:1<<20]
		case 2:
			// 1 MB incompressible random binary file
			data = make([]byte, 1<<20)
			if _, err := rand.Read(data); err != nil {
				t.Fatalf("rand.Read: %v", err)
			}
		default:
			// Varying text files from ~100B to ~16KB
			line := fmt.Sprintf("package mod%d // smartgit deterministic source blob line %d\n", i%17, i)
			reps := 5 + (i % 150)
			data = bytes.Repeat([]byte(line), reps)
		}

		sha, err := srcStore.Put(data)
		if err != nil {
			t.Fatalf("src Put blob %d: %v", i, err)
		}
		blobs = append(blobs, BlobData{SHA: sha, Data: data})
		rawTotalBytes += len(data)
	}

	var wire bytes.Buffer
	if err := WriteBatchStream(&wire, blobs); err != nil {
		t.Fatalf("WriteBatchStream: %v", err)
	}

	// Verify significant compression ratio over raw payload.
	// Raw total is ~2MB+ (1MB text + 1MB random + ~1MB text = ~3MB); compressed should be well below raw.
	compressedSize := wire.Len()
	t.Logf("batch stream raw=%d bytes, compressed=%d bytes (ratio=%.2f%%)",
		rawTotalBytes, compressedSize, float64(compressedSize)*100/float64(rawTotalBytes))
	if compressedSize >= int(float64(rawTotalBytes)*0.75) {
		t.Fatalf("expected significant zstd compression: compressed=%d, raw=%d", compressedSize, rawTotalBytes)
	}

	// Decode and write into destination client CAS with full SHA verification.
	decoded := 0
	if err := ReadBatchStream(&wire, func(sha string, data []byte) error {
		decoded++
		return dstStore.PutVerified(sha, data)
	}); err != nil {
		t.Fatalf("ReadBatchStream: %v", err)
	}
	if decoded != totalBlobs {
		t.Fatalf("decoded count=%d, want %d", decoded, totalBlobs)
	}

	for i, b := range blobs {
		got, err := dstStore.Get(b.SHA)
		if err != nil {
			t.Fatalf("dstStore.Get blob %d (%s): %v", i, b.SHA, err)
		}
		if !bytes.Equal(got, b.Data) {
			t.Fatalf("blob %d (%s) data mismatch", i, b.SHA)
		}
	}

	// Also verify SHA-256 (64-char) batch stream round-trip.
	s256, err := NewStoreWithOptions(t.TempDir(), Options{HashMode: HashModeSHA256})
	if err != nil {
		t.Fatalf("NewStoreWithOptions SHA256: %v", err)
	}
	sample := []byte("sha256-batch-stream-payload")
	sha256Hex := RawSHA256(sample)
	var wire256 bytes.Buffer
	if err := WriteBatchStream(&wire256, []BlobData{{SHA: sha256Hex, Data: sample}}); err != nil {
		t.Fatalf("WriteBatchStream SHA256: %v", err)
	}
	n, err := s256.ImportBatchStream(&wire256)
	if err != nil || n != 1 {
		t.Fatalf("ImportBatchStream SHA256: n=%d err=%v", n, err)
	}
	got256, err := s256.Get(sha256Hex)
	if err != nil || !bytes.Equal(got256, sample) {
		t.Fatalf("SHA256 blob mismatch: err=%v", err)
	}
}

// TC-CAS-03: Active job lease protection during LRU eviction.
func TestCAS_TC_CAS_03_LeaseProtectedLRUEviction(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	const mb = 1 << 20
	const totalBlobs = 12
	shas := make([]string, totalBlobs)
	for i := 0; i < totalBlobs; i++ {
		data := make([]byte, mb)
		// Unique marker per blob so every SHA is distinct.
		copy(data, []byte(fmt.Sprintf("blob-index-%02d", i)))
		sha, err := store.Put(data)
		if err != nil {
			t.Fatalf("Put blob %d: %v", i, err)
		}
		shas[i] = sha
	}

	if got := store.TotalSize(); got != 12*mb {
		t.Fatalf("initial TotalSize=%d, want %d", got, 12*mb)
	}

	// Pin the oldest 3 blobs (0, 1, 2) with an active job lease.
	leaseID := store.AcquireLease(shas[:3])

	// Trigger GC to 10 MB limit.
	stats, err := store.EvictToLimit(10 * mb)
	if err != nil {
		t.Fatalf("EvictToLimit: %v", err)
	}
	if stats.RemainingBytes > 10*mb {
		t.Fatalf("RemainingBytes=%d exceeds 10MB limit", stats.RemainingBytes)
	}
	if stats.EvictedCount != 2 {
		t.Fatalf("EvictedCount=%d, want 2", stats.EvictedCount)
	}

	// All 3 leased oldest blobs MUST survive!
	for i := 0; i < 3; i++ {
		if !store.Has(shas[i]) {
			t.Fatalf("leased oldest blob %d (%s) was evicted!", i, shas[i])
		}
	}
	// Oldest unleased blobs (3, 4) MUST be evicted by LRU.
	for i := 3; i < 5; i++ {
		if store.Has(shas[i]) {
			t.Fatalf("unleased old blob %d (%s) should have been evicted", i, shas[i])
		}
	}
	// Newer blobs (5..11) MUST remain intact.
	for i := 5; i < totalBlobs; i++ {
		if !store.Has(shas[i]) {
			t.Fatalf("newer blob %d (%s) should have survived", i, shas[i])
		}
	}

	// Release lease and trigger GC down to 7 MB: previously pinned oldest 3 blobs must now be reclaimed!
	store.ReleaseLease(leaseID)
	stats2, err := store.EvictToLimit(7 * mb)
	if err != nil {
		t.Fatalf("second EvictToLimit: %v", err)
	}
	if stats2.RemainingBytes > 7*mb {
		t.Fatalf("after release RemainingBytes=%d exceeds 7MB", stats2.RemainingBytes)
	}
	for i := 0; i < 3; i++ {
		if store.Has(shas[i]) {
			t.Fatalf("released oldest blob %d (%s) should have been reclaimed", i, shas[i])
		}
	}
	for i := 5; i < totalBlobs; i++ {
		if !store.Has(shas[i]) {
			t.Fatalf("newer blob %d (%s) should still exist", i, shas[i])
		}
	}
}

// TC-CAS-04: Read-only materialization prevents workspace writes from corrupting CAS,
// and read-write materialization isolates edits from CAS.
func TestCAS_TC_CAS_04_ReadOnlyAntiCorruptionAndRWIsolation(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("skipping permission-denied write test when running as root")
	}

	baseDir := t.TempDir()
	store, err := NewStore(filepath.Join(baseDir, "cas"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	original := []byte("immutable cas object content\n")
	sha, err := store.Put(original)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	// 1. Read-only materialization in same filesystem (hardlink or reflink with 0444).
	roDest := filepath.Join(baseDir, "workspace-ro", "src", "main.go")
	if err := store.MaterializeFile(sha, roDest, 0644, true); err != nil {
		t.Fatalf("MaterializeFile(readOnly=true): %v", err)
	}

	// Verify content matches.
	gotRO, err := os.ReadFile(roDest)
	if err != nil {
		t.Fatalf("ReadFile roDest: %v", err)
	}
	if !bytes.Equal(gotRO, original) {
		t.Fatalf("roDest content mismatch")
	}

	// Attempting to overwrite with normal permissions MUST fail with Permission Denied.
	if err := os.WriteFile(roDest, []byte("corrupted!"), 0644); err == nil {
		t.Fatalf("expected Permission Denied when overwriting read-only materialized file, got nil")
	} else if !os.IsPermission(err) {
		t.Fatalf("expected os.IsPermission error, got %v", err)
	}

	// CAS source file SHA must remain completely unchanged.
	casBytes, err := store.Get(sha)
	if err != nil {
		t.Fatalf("store.Get after write attempt: %v", err)
	}
	if GitBlobSHA1(casBytes) != sha {
		t.Fatalf("CAS blob hash changed after write attempt!")
	}

	// 2. Read-write materialization MUST NEVER hardlink to CAS; edits must be completely isolated.
	rwDest := filepath.Join(baseDir, "workspace-rw", "src", "main.go")
	if err := store.MaterializeFile(sha, rwDest, 0644, false); err != nil {
		t.Fatalf("MaterializeFile(readOnly=false): %v", err)
	}

	casPath, _ := store.BlobPath(sha)
	casInfo, err := os.Stat(casPath)
	if err != nil {
		t.Fatalf("stat casPath: %v", err)
	}
	rwInfo, err := os.Stat(rwDest)
	if err != nil {
		t.Fatalf("stat rwDest: %v", err)
	}
	if os.SameFile(casInfo, rwInfo) {
		t.Fatalf("readOnly=false materialized file MUST NOT be hardlinked to CAS!")
	}

	modified := []byte("modified in rw workspace\n")
	if err := os.WriteFile(rwDest, modified, 0644); err != nil {
		t.Fatalf("write rwDest: %v", err)
	}

	casBytesAfterRW, err := store.Get(sha)
	if err != nil {
		t.Fatalf("store.Get after rw edit: %v", err)
	}
	if !bytes.Equal(casBytesAfterRW, original) {
		t.Fatalf("CAS blob was polluted by rw workspace edit!")
	}
}

func TestCAS_PersistenceAcrossRestart(t *testing.T) {
	root := t.TempDir()
	s1, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore s1: %v", err)
	}
	sha, err := s1.Put([]byte("persistent-blob"))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	s2, err := NewStore(root)
	if err != nil {
		t.Fatalf("NewStore s2: %v", err)
	}
	if !s2.Has(sha) {
		t.Fatalf("reopened store missing blob %s", sha)
	}
	got, err := s2.Get(sha)
	if err != nil || string(got) != "persistent-blob" {
		t.Fatalf("reopened store Get failed: got=%q err=%v", got, err)
	}
	missing := s2.Missing([]string{sha, GitBlobSHA1([]byte("absent"))})
	if len(missing) != 1 {
		t.Fatalf("Missing len=%d, want 1", len(missing))
	}
}

func TestCAS_BatchWireFormatExactSpec(t *testing.T) {
	payload := []byte("hello smartgit")
	sha := GitBlobSHA1(payload)

	var wire bytes.Buffer
	if err := WriteBatchStream(&wire, []BlobData{{SHA: sha, Data: payload}}); err != nil {
		t.Fatalf("WriteBatchStream: %v", err)
	}

	// Decompress raw zstd stream and verify exact SPEC wire layout:
	// [40B hex sha][8B uint64 big-endian len][raw bytes]
	dec, err := zstd.NewReader(&wire)
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer dec.Close()

	raw, err := io.ReadAll(dec)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	wantLen := 40 + 8 + len(payload)
	if len(raw) != wantLen {
		t.Fatalf("raw frame len=%d, want %d", len(raw), wantLen)
	}
	if string(raw[:40]) != sha {
		t.Fatalf("wire sha=%q, want %q", string(raw[:40]), sha)
	}
	gotSize := binary.BigEndian.Uint64(raw[40:48])
	if gotSize != uint64(len(payload)) {
		t.Fatalf("wire len=%d, want %d", gotSize, len(payload))
	}
	if !bytes.Equal(raw[48:], payload) {
		t.Fatalf("wire payload mismatch")
	}

	// Truncated frame must fail cleanly.
	var trunc bytes.Buffer
	enc, _ := zstd.NewWriter(&trunc)
	_, _ = enc.Write(raw[:44])
	_ = enc.Close()
	if err := ReadBatchStream(&trunc, func(string, []byte) error { return nil }); err == nil {
		t.Fatalf("expected error on truncated batch stream, got nil")
	}
}

func TestCAS_ConcurrentLeaseMaterializeAndGC(t *testing.T) {
	base := t.TempDir()
	store, err := NewStore(filepath.Join(base, "cas"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}

	const numBlobs = 20
	shas := make([]string, numBlobs)
	for i := 0; i < numBlobs; i++ {
		data := bytes.Repeat([]byte(fmt.Sprintf("blob-%02d-", i)), 1024)
		sha, err := store.Put(data)
		if err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
		shas[i] = sha
	}

	leaseID := store.AcquireLease(shas)
	var wg sync.WaitGroup
	errs := make(chan error, 40)

	// 16 concurrent materializers while 4 aggressive GC loops run against maxBytes=0.
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j, sha := range shas {
				dest := filepath.Join(base, fmt.Sprintf("job-%d", id), fmt.Sprintf("f-%d.txt", j))
				if err := store.MaterializeFile(sha, dest, 0644, id%2 == 0); err != nil {
					errs <- fmt.Errorf("job %d materialize %s: %w", id, sha, err)
					return
				}
			}
		}(i)
	}
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 10; k++ {
				if _, err := store.EvictToLimit(0); err != nil {
					errs <- fmt.Errorf("EvictToLimit: %w", err)
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	// All leased blobs must still exist.
	if store.BlobCount() != numBlobs {
		t.Fatalf("BlobCount=%d, want %d while leased", store.BlobCount(), numBlobs)
	}

	// Once released, GC to 0 reclaims all blobs.
	store.ReleaseLease(leaseID)
	stats, err := store.EvictToLimit(0)
	if err != nil {
		t.Fatalf("final EvictToLimit: %v", err)
	}
	if stats.RemainingCount != 0 || stats.RemainingBytes != 0 {
		t.Fatalf("expected 0 remaining after lease release, got count=%d bytes=%d",
			stats.RemainingCount, stats.RemainingBytes)
	}
}
