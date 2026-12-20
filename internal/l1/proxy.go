package l1

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sun/smartgit/internal/gitproto"
)

const (
	maxBufferedUploadPackReqBytes = 8 * 1024 * 1024
	maxDecodedUploadPackReqBytes  = 32 * 1024 * 1024
)

type upstreamStatusError struct {
	statusCode int
	header     http.Header
	body       []byte
}

func (e *upstreamStatusError) Error() string {
	return fmt.Sprintf("l1: upstream HTTP %d", e.statusCode)
}

// handleGitProxy transparently proxies Git Smart HTTP endpoints to L2 Edge:
//   - GET  /{repo}.git/info/refs
//   - POST /{repo}.git/git-upload-pack
//   - POST /{repo}.git/git-receive-pack
//
// It preserves Git-Protocol, Content-Type, query params, and streaming bodies without
// double compression (Accept-Encoding: identity), coalesces identical concurrent
// Protocol v2 fetch requests via node-level StreamGroup singleflight, and invalidates
// the local ref cache on successful git-receive-pack pushes.
func (d *Daemon) handleGitProxy(w http.ResponseWriter, r *http.Request) {
	repo, suffix, ok := parseGitHTTPPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	if d.cfg.L2URL == "" {
		http.Error(w, "l1: L2URL is not configured", http.StatusBadGateway)
		return
	}

	switch suffix {
	case "info/refs":
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		start := time.Now()
		d.proxyDirect(w, r, nil, false, "")
		d.metrics.ObserveLatency("git_info_refs", time.Since(start))

	case "git-upload-pack":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		start := time.Now()
		d.handleUploadPack(w, r, repo)
		d.metrics.ObserveLatency("git_upload_pack", time.Since(start))

	case "git-receive-pack":
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		start := time.Now()
		d.proxyDirect(w, r, nil, true, repo)
		d.metrics.ObserveLatency("git_receive_pack", time.Since(start))

	default:
		http.NotFound(w, r)
	}
}

func (d *Daemon) handleUploadPack(w http.ResponseWriter, r *http.Request, repo string) {
	// If request exceeds buffering cap, stream directly without singleflight buffering.
	if r.ContentLength > maxBufferedUploadPackReqBytes {
		d.proxyDirect(w, r, nil, false, repo)
		return
	}

	reqBody, err := io.ReadAll(io.LimitReader(r.Body, maxBufferedUploadPackReqBytes+1))
	if err != nil {
		http.Error(w, "l1: read request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(reqBody) > maxBufferedUploadPackReqBytes {
		// Reconstruct stream and proxy directly.
		combined := io.MultiReader(bytes.NewReader(reqBody), r.Body)
		d.proxyDirect(w, r, combined, false, repo)
		return
	}

	// Git 2.43+ compresses larger git-upload-pack request bodies with Content-Encoding: gzip.
	// Decode a copy when present so Protocol v2 parsing and L1 singleflight coalescing work
	// identically for gzipped and uncompressed requests.
	parseBody := reqBody
	forwardBody := reqBody
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		if decoded, derr := gunzipLimited(reqBody, maxDecodedUploadPackReqBytes); derr == nil {
			parseBody = decoded
			forwardBody = decoded
		}
	}

	// Only coalesce deterministic Protocol v2 `fetch` requests with explicit want SHAs.
	var sfKey string
	if v2Req, perr := gitproto.ParseV2Request(parseBody); perr == nil && v2Req.Command == "fetch" && len(v2Req.Wants) > 0 {
		sfKey = "upload-pack:" + v2Req.CacheKeyForRepo(repo)
	}
	if sfKey == "" {
		// Forward original reqBody with its original Content-Encoding preserved by copyRequestHeaders.
		d.proxyDirect(w, r, bytes.NewReader(reqBody), false, repo)
		return
	}

	targetURL := d.buildL2URL(r)
	gitProtocol := r.Header.Get("Git-Protocol")
	contentType := r.Header.Get("Content-Type")
	accept := r.Header.Get("Accept")
	auth := r.Header.Get("Authorization")

	producer := func(pctx context.Context, dst io.Writer) error {
		upReq, err := http.NewRequestWithContext(pctx, http.MethodPost, targetURL, bytes.NewReader(forwardBody))
		if err != nil {
			return err
		}
		upReq.Header.Set("Accept-Encoding", "identity")
		if gitProtocol != "" {
			upReq.Header.Set("Git-Protocol", gitProtocol)
		}
		if contentType != "" {
			upReq.Header.Set("Content-Type", contentType)
		}
		if accept != "" {
			upReq.Header.Set("Accept", accept)
		}
		if auth != "" {
			upReq.Header.Set("Authorization", auth)
		}

		resp, err := d.httpClient.Do(upReq)
		if err != nil {
			return err
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
			return &upstreamStatusError{
				statusCode: resp.StatusCode,
				header:     resp.Header.Clone(),
				body:       errBody,
			}
		}

		_, err = io.Copy(dst, resp.Body)
		return err
	}

	rc, res, err := d.sfGroup.Open(r.Context(), sfKey, producer)
	if err != nil {
		d.writeProxyError(w, err)
		return
	}
	defer rc.Close()

	if res.Shared {
		d.metrics.IncSingleflightFollower()
	} else if !res.CacheHit {
		d.metrics.IncSingleflightLeader()
	}

	// Peek the first read before writing HTTP 200 so upstream 503/4xx errors propagate cleanly.
	buf := make([]byte, 32*1024)
	n, rerr := rc.Read(buf)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		d.writeProxyError(w, rerr)
		return
	}

	w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Vary", "Git-Protocol")
	w.WriteHeader(http.StatusOK)

	if n > 0 {
		if _, werr := w.Write(buf[:n]); werr != nil {
			return
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}
	if errors.Is(rerr, io.EOF) {
		return
	}
	_, _ = io.CopyBuffer(w, rc, buf)
}

func (d *Daemon) proxyDirect(w http.ResponseWriter, r *http.Request, bodyOverride io.Reader, isReceivePack bool, repo string) {
	body := bodyOverride
	if body == nil && r.Body != nil {
		body = r.Body
	}
	targetURL := d.buildL2URL(r)

	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, body)
	if err != nil {
		http.Error(w, "l1: build upstream request: "+err.Error(), http.StatusBadGateway)
		return
	}
	copyRequestHeaders(upReq.Header, r.Header)
	// Invariant #6: never negotiate HTTP gzip/deflate on Git smart HTTP streams.
	upReq.Header.Set("Accept-Encoding", "identity")
	if bodyOverride == nil && r.ContentLength >= 0 {
		upReq.ContentLength = r.ContentLength
	}

	resp, err := d.httpClient.Do(upReq)
	if err != nil {
		http.Error(w, "l1: upstream error: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)
	w.WriteHeader(resp.StatusCode)

	if r.Method != http.MethodHead {
		if flusher, ok := w.(http.Flusher); ok {
			buf := make([]byte, 32*1024)
			for {
				n, rerr := resp.Body.Read(buf)
				if n > 0 {
					if _, werr := w.Write(buf[:n]); werr != nil {
						break
					}
					flusher.Flush()
				}
				if rerr != nil {
					break
				}
			}
		} else {
			_, _ = io.Copy(w, resp.Body)
		}
	}

	if isReceivePack && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		d.invalidateRepoRefs(repo)
	}
}

func (d *Daemon) writeProxyError(w http.ResponseWriter, err error) {
	var statusErr *upstreamStatusError
	if errors.As(err, &statusErr) {
		copyResponseHeaders(w.Header(), statusErr.header)
		w.WriteHeader(statusErr.statusCode)
		_, _ = w.Write(statusErr.body)
		return
	}
	http.Error(w, "l1: upstream error: "+err.Error(), http.StatusBadGateway)
}

func (d *Daemon) buildL2URL(r *http.Request) string {
	u := d.cfg.L2URL + r.URL.Path
	if r.URL.RawQuery != "" {
		u += "?" + r.URL.RawQuery
	}
	return u
}

func parseGitHTTPPath(p string) (repo string, suffix string, ok bool) {
	for _, s := range []string{"/info/refs", "/git-upload-pack", "/git-receive-pack"} {
		if strings.HasSuffix(p, s) {
			prefix := strings.TrimSuffix(p, s)
			if !strings.HasSuffix(prefix, ".git") {
				return "", "", false
			}
			repo = strings.TrimPrefix(strings.TrimSuffix(prefix, ".git"), "/")
			if repo == "" {
				return "", "", false
			}
			return repo, strings.TrimPrefix(s, "/"), true
		}
	}
	return "", "", false
}

func gunzipLimited(data []byte, limit int64) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	out, err := io.ReadAll(io.LimitReader(gr, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(out)) > limit {
		return nil, fmt.Errorf("gzip body exceeds limit %d", limit)
	}
	return out, nil
}

func copyRequestHeaders(dst, src http.Header) {
	for _, k := range []string{
		"Git-Protocol",
		"Content-Type",
		"Content-Encoding", // Preserve client request encoding (e.g. git's gzipped upload-pack body).
		"Accept",
		"Authorization",
		"User-Agent",
		"Cache-Control",
		"Pragma",
	} {
		if vals := src.Values(k); len(vals) > 0 {
			for _, v := range vals {
				dst.Add(k, v)
			}
		}
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for _, k := range []string{
		"Content-Type",
		"Cache-Control",
		"Pragma",
		"Expires",
		"Git-Protocol",
		"Retry-After",
		"Vary",
		"WWW-Authenticate",
	} {
		if vals := src.Values(k); len(vals) > 0 {
			for _, v := range vals {
				dst.Add(k, v)
			}
		}
	}
	// Never propagate Content-Encoding: gzip/deflate on binary git/zstd streams (Invariant #6).
	if ce := src.Get("Content-Encoding"); ce != "" && strings.EqualFold(strings.TrimSpace(ce), "identity") {
		dst.Set("Content-Encoding", "identity")
	}
}
