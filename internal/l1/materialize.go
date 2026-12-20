package l1

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/sun/smartgit/internal/p2p"
	"github.com/sun/smartgit/internal/sparse"
	"github.com/sun/smartgit/internal/workspace"
)

// MaterializeRequest describes a sparse workspace materialization request.
type MaterializeRequest struct {
	Repo     string   `json:"repo"`
	Ref      string   `json:"ref"`
	Paths    []string `json:"paths"`
	DestDir  string   `json:"dest_dir"`
	ReadOnly bool     `json:"read_only"`
	ForceP2P bool     `json:"force_p2p,omitempty"`
}

// MaterializeResult reports cache hits, network/P2P transfer bytes, and timing for Materialize.
type MaterializeResult struct {
	CommitSHA    string        `json:"commit_sha"`
	ProfileHash  string        `json:"profile_hash"`
	TotalFiles   int           `json:"total_files"`
	TotalBytes   int64         `json:"total_bytes"`
	CASHits      int           `json:"cas_hits"`
	CASMisses    int           `json:"cas_misses"`
	NetworkBytes int64         `json:"network_bytes"`
	P2PBytes     int64         `json:"p2p_bytes"`
	UsedP2P      bool          `json:"used_p2p"`
	Elapsed      time.Duration `json:"elapsed"`
}

type refResponse struct {
	Repo string `json:"repo"`
	Ref  string `json:"ref"`
	SHA  string `json:"sha"`
}

type batchRequest struct {
	SHAs []string `json:"shas"`
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// Materialize resolves ref, fetches the sparse TreeManifest from L2 Edge, acquires a CAS lease
// covering ALL manifest SHAs prior to download (preventing eviction races), fetches missing blobs
// via P2P Sparse Profile or batched zstd streams, and materializes the workspace + lightweight .git.
func (d *Daemon) Materialize(ctx context.Context, req MaterializeRequest) (*MaterializeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(req.Repo) == "" {
		return nil, errors.New("l1: repo must not be empty")
	}
	if strings.TrimSpace(req.DestDir) == "" {
		return nil, errors.New("l1: dest_dir must not be empty")
	}
	if d.cfg.L2URL == "" {
		return nil, errors.New("l1: L2URL is not configured")
	}

	start := time.Now()
	normPaths := sparse.NormalizePaths(req.Paths)

	ref := strings.TrimSpace(req.Ref)
	if ref == "" {
		ref = "HEAD"
	}

	commitSHA := ref
	if !isHex40(ref) {
		resolved, err := d.resolveRef(ctx, req.Repo, ref)
		if err != nil {
			return nil, fmt.Errorf("l1: resolve ref %q for %q: %w", ref, req.Repo, err)
		}
		commitSHA = resolved
	} else {
		commitSHA = strings.ToLower(ref)
	}

	manifest, err := d.fetchTreeManifest(ctx, req.Repo, commitSHA, normPaths)
	if err != nil {
		return nil, fmt.Errorf("l1: fetch tree manifest: %w", err)
	}
	if manifest.ProfileHash == "" {
		manifest.ProfileHash = sparse.ProfileHash(normPaths)
	}

	// Deduplicate manifest SHAs and compute total workspace bytes.
	var totalBytes int64
	uniqueSHAs := make([]string, 0, len(manifest.Entries))
	shaSizes := make(map[string]int64, len(manifest.Entries))
	for _, e := range manifest.Entries {
		totalBytes += e.Size
		normSHA := strings.ToLower(strings.TrimSpace(e.BlobSHA))
		if normSHA == "" {
			continue
		}
		if _, seen := shaSizes[normSHA]; !seen {
			shaSizes[normSHA] = e.Size
			uniqueSHAs = append(uniqueSHAs, normSHA)
		}
	}

	// CRITICAL: Acquire lease on ALL manifest SHAs BEFORE checking Missing, downloading,
	// or materializing so concurrent GC can never evict already-hit or newly fetched blobs.
	leaseID := d.cas.AcquireLease(uniqueSHAs)
	defer d.cas.ReleaseLease(leaseID)

	missing := d.cas.Missing(uniqueSHAs)
	casMisses := len(missing)
	casHits := len(uniqueSHAs) - casMisses
	if casHits < 0 {
		casHits = 0
	}

	var missingBytes int64
	for _, sha := range missing {
		missingBytes += shaSizes[sha]
	}

	d.metrics.AddL1CASHits(int64(casHits))
	d.metrics.AddL1CASMisses(int64(casMisses))

	var networkBytes int64
	var p2pBytes int64
	usedP2P := false

	if len(missing) > 0 {
		remaining := missing
		useP2P := req.ForceP2P || (d.cfg.P2PThresholdBytes > 0 && missingBytes >= d.cfg.P2PThresholdBytes)
		if useP2P {
			netB, peerB, p2pUsed, perr := d.fetchMissingViaP2P(ctx, req.Repo, commitSHA, manifest.ProfileHash, normPaths)
			networkBytes += netB
			p2pBytes += peerB
			if perr == nil {
				usedP2P = p2pUsed
				remaining = d.cas.Missing(uniqueSHAs)
			}
		}

		if len(remaining) > 0 {
			batchBytes, err := d.fetchMissingBatch(ctx, req.Repo, remaining)
			if err != nil {
				return nil, fmt.Errorf("l1: fetch missing blobs batch: %w", err)
			}
			networkBytes += batchBytes
		}
	}

	if p2pBytes > 0 {
		d.metrics.AddP2PBytes(p2pBytes)
	}

	_, err = workspace.Materialize(ctx, workspace.MaterializeParams{
		DestDir:    req.DestDir,
		Repo:       req.Repo,
		CommitSHA:  commitSHA,
		Paths:      normPaths,
		Entries:    manifest.Entries,
		CAS:        d.cas,
		L1ProxyURL: d.URL(),
		ReadOnly:   req.ReadOnly,
	})
	if err != nil {
		return nil, fmt.Errorf("l1: materialize workspace: %w", err)
	}

	elapsed := time.Since(start)
	d.metrics.ObserveLatency("materialize", elapsed)

	return &MaterializeResult{
		CommitSHA:    commitSHA,
		ProfileHash:  manifest.ProfileHash,
		TotalFiles:   len(manifest.Entries),
		TotalBytes:   totalBytes,
		CASHits:      casHits,
		CASMisses:    casMisses,
		NetworkBytes: networkBytes,
		P2PBytes:     p2pBytes,
		UsedP2P:      usedP2P,
		Elapsed:      elapsed,
	}, nil
}

// DownloadProfileWithResume downloads a Sparse Profile archive into destPath using a
// persistent .part file and HTTP Range resume. If interrupted mid-transfer, the .part
// file is preserved so a subsequent call resumes strictly from the existing byte offset.
func (d *Daemon) DownloadProfileWithResume(
	ctx context.Context,
	repo, sha, profileHash string,
	paths []string,
	destPath string,
) (bytesDownloaded int64, resumedBytes int64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if d.cfg.L2URL == "" {
		return 0, 0, errors.New("l1: L2URL is not configured")
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return 0, 0, fmt.Errorf("l1: mkdir profile dir: %w", err)
	}

	partPath := destPath + ".part"
	var offset int64
	if fi, serr := os.Stat(partPath); serr == nil && fi.Size() > 0 {
		offset = fi.Size()
	}

	profileURL := d.buildProfileURL(repo, sha, profileHash, paths, false)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, profileURL, nil)
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}

	client := d.profileHTTPClient()
	resp, err := client.Do(req)
	if err != nil {
		return 0, offset, err
	}
	defer resp.Body.Close()

	var partFile *os.File
	switch resp.StatusCode {
	case http.StatusPartialContent:
		partFile, err = os.OpenFile(partPath, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return 0, offset, fmt.Errorf("l1: open part file for append: %w", err)
		}
		resumedBytes = offset

	case http.StatusOK:
		partFile, err = os.OpenFile(partPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return 0, 0, fmt.Errorf("l1: create part file: %w", err)
		}
		resumedBytes = 0

	case http.StatusRequestedRangeNotSatisfiable:
		if total, ok := parseTotalFromContentRange(resp.Header.Get("Content-Range")); ok && total > 0 && offset == total {
			if rerr := os.Rename(partPath, destPath); rerr != nil {
				return 0, offset, fmt.Errorf("l1: finalize complete part file: %w", rerr)
			}
			return 0, offset, nil
		}
		return 0, offset, fmt.Errorf("l1: profile range not satisfiable (offset=%d, Content-Range=%q)",
			offset, resp.Header.Get("Content-Range"))

	default:
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return 0, offset, fmt.Errorf("l1: profile download HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}

	n, copyErr := io.Copy(partFile, resp.Body)
	bytesDownloaded = n
	if copyErr != nil {
		_ = partFile.Close()
		return bytesDownloaded, resumedBytes, copyErr
	}
	if err := partFile.Sync(); err != nil {
		_ = partFile.Close()
		return bytesDownloaded, resumedBytes, err
	}
	if err := partFile.Close(); err != nil {
		return bytesDownloaded, resumedBytes, err
	}
	if err := os.Rename(partPath, destPath); err != nil {
		return bytesDownloaded, resumedBytes, fmt.Errorf("l1: rename profile archive: %w", err)
	}
	return bytesDownloaded, resumedBytes, nil
}

func (d *Daemon) resolveRef(ctx context.Context, repo, ref string) (string, error) {
	u := fmt.Sprintf("%s/v1/repos/%s/refs/%s", d.cfg.L2URL, url.PathEscape(repo), url.PathEscape(ref))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	var rr refResponse
	if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
		return "", fmt.Errorf("decode ref response: %w", err)
	}
	sha := strings.ToLower(strings.TrimSpace(rr.SHA))
	if !isHex40(sha) {
		return "", fmt.Errorf("invalid resolved SHA %q", rr.SHA)
	}
	d.setCachedRef(repo, ref, sha)
	return sha, nil
}

func (d *Daemon) fetchTreeManifest(ctx context.Context, repo, sha string, paths []string) (*sparse.TreeManifest, error) {
	u := fmt.Sprintf("%s/v1/repos/%s/trees/%s", d.cfg.L2URL, url.PathEscape(repo), url.PathEscape(sha))
	if len(paths) > 0 {
		q := url.Values{}
		q.Set("paths", strings.Join(paths, ","))
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	var manifest sparse.TreeManifest
	if err := json.NewDecoder(resp.Body).Decode(&manifest); err != nil {
		return nil, fmt.Errorf("decode tree manifest: %w", err)
	}
	return &manifest, nil
}

func (d *Daemon) fetchMissingViaP2P(
	ctx context.Context,
	repo, commitSHA, profileHash string,
	paths []string,
) (networkBytes int64, p2pBytes int64, usedP2P bool, err error) {
	archivePath := filepath.Join(d.profilesDir, fmt.Sprintf("%s-%s-%s.sgsa", sanitizeFilename(repo), commitSHA, profileHash))

	// 1. Try P2P ChunkManifest download first.
	manifestURL := d.buildProfileURL(repo, commitSHA, profileHash, paths, true)
	req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if rerr == nil {
		req.Header.Set("Accept-Encoding", "identity")
		resp, derr := d.httpClient.Do(req)
		if derr == nil && resp.StatusCode == http.StatusOK {
			var cm p2p.ChunkManifest
			decErr := json.NewDecoder(resp.Body).Decode(&cm)
			_ = resp.Body.Close()
			if decErr == nil && cm.AssetID != "" {
				dl, dlErr := p2p.NewDownloader(p2p.DownloaderConfig{
					PeerID:          d.cfg.PeerID,
					AZ:              d.cfg.AZ,
					TrackerURL:      d.cfg.L2URL,
					SeedURL:         d.cfg.L2URL,
					AdvertiseURL:    d.advertiseURL(),
					PeerServer:      d.peerServer,
					StaticHTTPProxy: d.cfg.StaticHTTPProxy,
					HTTPClient:      d.httpClient,
				})
				if dlErr == nil {
					dlRes, runErr := dl.Download(ctx, &cm, archivePath)
					if runErr == nil {
						if importErr := d.importProfileArchiveToCAS(archivePath); importErr == nil {
							return dlRes.BytesFromSeed, dlRes.BytesFromPeers, true, nil
						}
					}
				}
			}
		} else if resp != nil {
			_ = resp.Body.Close()
		}
	}

	// 2. Fallback to resumable direct HTTP Range download from L2.
	downloaded, _, dlErr := d.DownloadProfileWithResume(ctx, repo, commitSHA, profileHash, paths, archivePath)
	if dlErr != nil {
		return downloaded, 0, false, dlErr
	}
	if err := d.importProfileArchiveToCAS(archivePath); err != nil {
		return downloaded, 0, false, err
	}
	// Register locally downloaded archive on our PeerServer for future peers.
	assetID := fmt.Sprintf("profile:%s:%s:%s", repo, commitSHA, profileHash)
	if cm, merr := p2p.BuildManifest(assetID, archivePath, p2p.DefaultChunkSize); merr == nil {
		d.peerServer.RegisterFile(cm, archivePath)
	}
	return downloaded, 0, false, nil
}

func (d *Daemon) importProfileArchiveToCAS(archivePath string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("l1: open profile archive: %w", err)
	}
	defer f.Close()

	files, err := sparse.UnpackArchive(f, "")
	if err != nil {
		return fmt.Errorf("l1: unpack profile archive: %w", err)
	}
	for _, af := range files {
		if af.BlobSHA != "" {
			if err := d.cas.PutVerified(af.BlobSHA, af.Data); err != nil {
				return fmt.Errorf("l1: store archive blob %s (%s): %w", af.BlobSHA, af.Path, err)
			}
		} else {
			if _, err := d.cas.Put(af.Data); err != nil {
				return fmt.Errorf("l1: store archive file %s: %w", af.Path, err)
			}
		}
	}
	return nil
}

func (d *Daemon) fetchMissingBatch(ctx context.Context, repo string, shas []string) (int64, error) {
	u := fmt.Sprintf("%s/v1/repos/%s/blobs/batch", d.cfg.L2URL, url.PathEscape(repo))
	var totalWireBytes int64

	for start := 0; start < len(shas); start += DefaultMaxBatchSHAs {
		end := start + DefaultMaxBatchSHAs
		if end > len(shas) {
			end = len(shas)
		}
		chunk := shas[start:end]

		payload, err := json.Marshal(batchRequest{SHAs: chunk})
		if err != nil {
			return totalWireBytes, err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
		if err != nil {
			return totalWireBytes, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept-Encoding", "identity")

		resp, err := d.httpClient.Do(req)
		if err != nil {
			return totalWireBytes, err
		}
		if resp.StatusCode != http.StatusOK {
			snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			return totalWireBytes, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
		}

		cr := &countingReader{r: resp.Body}
		_, importErr := d.cas.ImportBatchStream(cr)
		_ = resp.Body.Close()
		totalWireBytes += cr.n
		if importErr != nil {
			return totalWireBytes, fmt.Errorf("import batch stream: %w", importErr)
		}
	}

	// Sanity check: confirm every requested SHA was actually delivered.
	if stillMissing := d.cas.Missing(shas); len(stillMissing) > 0 {
		return totalWireBytes, fmt.Errorf("l1: batch response omitted %d requested blobs (e.g. %s)", len(stillMissing), stillMissing[0])
	}
	return totalWireBytes, nil
}

func (d *Daemon) buildProfileURL(repo, sha, profileHash string, paths []string, manifest bool) string {
	u := fmt.Sprintf("%s/v1/repos/%s/profiles/%s/%s",
		d.cfg.L2URL, url.PathEscape(repo), url.PathEscape(sha), url.PathEscape(profileHash))
	if manifest {
		u += "/manifest"
	}
	if len(paths) > 0 {
		q := url.Values{}
		q.Set("paths", strings.Join(paths, ","))
		u += "?" + q.Encode()
	}
	return u
}

func (d *Daemon) profileHTTPClient() *http.Client {
	if d.cfg.StaticHTTPProxy == "" {
		return d.httpClient
	}
	proxyURL, err := url.Parse(d.cfg.StaticHTTPProxy)
	if err != nil {
		return d.httpClient
	}
	return &http.Client{
		Transport: &http.Transport{
			Proxy:              http.ProxyURL(proxyURL),
			DisableCompression: true,
		},
	}
}

func parseTotalFromContentRange(hdr string) (int64, bool) {
	hdr = strings.TrimSpace(hdr)
	if !strings.HasPrefix(hdr, "bytes ") {
		return 0, false
	}
	idx := strings.LastIndex(hdr, "/")
	if idx < 0 || idx+1 >= len(hdr) {
		return 0, false
	}
	totalStr := strings.TrimSpace(hdr[idx+1:])
	if totalStr == "*" {
		return 0, false
	}
	total, err := strconv.ParseInt(totalStr, 10, 64)
	if err != nil {
		return 0, false
	}
	return total, true
}

func isHex40(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sanitizeFilename(s string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", "..", "_", " ", "_")
	return r.Replace(s)
}
