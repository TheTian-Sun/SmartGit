package gitproto

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"sort"
	"strings"
)

const (
	// LaneP0 is the guaranteed control-plane & write lane (ls-refs, receive-pack, bundle-uri).
	LaneP0 = "P0"
	// LaneP1 is the incremental fetch lane (fetch with haves).
	LaneP1 = "P1"
	// LaneP2 is the bulk / cold fetch lane (fetch without haves).
	LaneP2 = "P2"
)

// V2Request represents a parsed Git Protocol v2 command request.
type V2Request struct {
	Command      string
	Capabilities []string
	Args         []string
	Wants        []string
	Haves        []string
	Filter       string
	Deepen       string
	Shallows     []string
	RefPrefixes  []string
	Done         bool
}

// ParseV2Request parses a Git Protocol v2 request body from raw bytes.
func ParseV2Request(body []byte) (*V2Request, error) {
	return ParseV2RequestReader(bytes.NewReader(body))
}

// ParseV2RequestReader parses a Git Protocol v2 request from an io.Reader.
func ParseV2RequestReader(r io.Reader) (*V2Request, error) {
	pkts, err := ReadAllPackets(r)
	if err != nil {
		return nil, err
	}

	req := &V2Request{}
	inArgs := false

	for _, pkt := range pkts {
		switch pkt.Type {
		case PktDelim:
			inArgs = true
			continue
		case PktFlush, PktResponseEnd:
			// End of command request block.
			continue
		case PktData:
		}

		line := strings.TrimSuffix(string(pkt.Data), "\n")
		if !inArgs {
			if strings.HasPrefix(line, "command=") {
				req.Command = strings.TrimPrefix(line, "command=")
				continue
			}
			// Resiliently parse fetch args even if a synthetic request omitted delim-pkt.
			if parseV2Arg(req, line) {
				req.Args = append(req.Args, line)
				continue
			}
			req.Capabilities = append(req.Capabilities, line)
			continue
		}

		req.Args = append(req.Args, line)
		parseV2Arg(req, line)
	}

	return req, nil
}

func parseV2Arg(req *V2Request, line string) bool {
	switch {
	case strings.HasPrefix(line, "want "):
		oid := strings.TrimSpace(strings.TrimPrefix(line, "want "))
		if oid != "" {
			req.Wants = append(req.Wants, oid)
		}
		return true
	case strings.HasPrefix(line, "have "):
		oid := strings.TrimSpace(strings.TrimPrefix(line, "have "))
		if oid != "" {
			req.Haves = append(req.Haves, oid)
		}
		return true
	case strings.HasPrefix(line, "filter "):
		req.Filter = strings.TrimSpace(strings.TrimPrefix(line, "filter "))
		return true
	case strings.HasPrefix(line, "deepen "):
		req.Deepen = strings.TrimSpace(strings.TrimPrefix(line, "deepen "))
		return true
	case strings.HasPrefix(line, "shallow "):
		oid := strings.TrimSpace(strings.TrimPrefix(line, "shallow "))
		if oid != "" {
			req.Shallows = append(req.Shallows, oid)
		}
		return true
	case strings.HasPrefix(line, "ref-prefix "):
		p := strings.TrimPrefix(line, "ref-prefix ")
		req.RefPrefixes = append(req.RefPrefixes, p)
		return true
	case line == "done":
		req.Done = true
		return true
	default:
		return false
	}
}

// CacheKey computes a deterministic SHA-256 hex digest representing the normalized
// Protocol v2 request. Duplicate and reordered wants/haves/shallows/ref-prefixes
// produce identical keys.
func (r *V2Request) CacheKey() string {
	if r == nil {
		sum := sha256.Sum256(nil)
		return hex.EncodeToString(sum[:])
	}

	h := sha256.New()
	writeSection := func(name string, values []string) {
		fmt.Fprintf(h, "%s:%d\n", name, len(values))
		for _, v := range values {
			fmt.Fprintf(h, "%d:%s\n", len(v), v)
		}
	}

	writeSection("command", []string{r.Command})
	writeSection("wants", sortedUnique(r.Wants))
	writeSection("haves", sortedUnique(r.Haves))
	writeSection("filter", []string{r.Filter})
	if r.Deepen != "" {
		writeSection("deepen", []string{r.Deepen})
	}
	if len(r.Shallows) > 0 {
		writeSection("shallows", sortedUnique(r.Shallows))
	}
	if len(r.RefPrefixes) > 0 {
		writeSection("ref-prefix", sortedUnique(r.RefPrefixes))
	}
	if r.Done {
		writeSection("done", []string{"1"})
	}

	return hex.EncodeToString(h.Sum(nil))
}

// CacheKeyForRepo computes a repo-scoped deterministic SHA-256 cache key.
func (r *V2Request) CacheKeyForRepo(repo string) string {
	h := sha256.New()
	fmt.Fprintf(h, "repo:%d:%s\nreq:%s\n", len(repo), repo, r.CacheKey())
	return hex.EncodeToString(h.Sum(nil))
}

func sortedUnique(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	cp := make([]string, len(in))
	copy(cp, in)
	sort.Strings(cp)
	out := cp[:0]
	for _, s := range cp {
		if len(out) == 0 || out[len(out)-1] != s {
			out = append(out, s)
		}
	}
	return out
}

// InjectBundleURICapability injects the Git Protocol v2 "bundle-uri" capability
// into an /info/refs response body without duplicating it if already present,
// preserving valid pkt-line framing.
func InjectBundleURICapability(infoRefsBody []byte) []byte {
	if len(infoRefsBody) == 0 {
		return infoRefsBody
	}

	pkts, err := ParsePackets(infoRefsBody)
	if err != nil {
		return infoRefsBody
	}

	hasV2 := false
	hasV1Nul := false
	for _, pkt := range pkts {
		if pkt.Type != PktData {
			continue
		}
		if bytes.IndexByte(pkt.Data, 0) >= 0 {
			hasV1Nul = true
			continue
		}
		line := strings.TrimSuffix(string(pkt.Data), "\n")
		if line == "version 2" {
			hasV2 = true
		}
		if line == "bundle-uri" || strings.HasPrefix(line, "bundle-uri=") {
			// Already present; return a copy unchanged.
			out := make([]byte, len(infoRefsBody))
			copy(out, infoRefsBody)
			return out
		}
	}

	// Do not corrupt Protocol v1 ref advertisements (which use NUL-separated capabilities).
	if !hasV2 && hasV1Nul {
		out := make([]byte, len(infoRefsBody))
		copy(out, infoRefsBody)
		return out
	}

	bundlePkt := Packet{Type: PktData, Data: []byte("bundle-uri\n")}

	// Insert right before the terminating flush-pkt if present; otherwise append.
	lastFlushIdx := -1
	for i := len(pkts) - 1; i >= 0; i-- {
		if pkts[i].Type == PktFlush {
			lastFlushIdx = i
			break
		}
	}

	updated := make([]Packet, 0, len(pkts)+1)
	if lastFlushIdx >= 0 {
		updated = append(updated, pkts[:lastFlushIdx]...)
		updated = append(updated, bundlePkt)
		updated = append(updated, pkts[lastFlushIdx:]...)
	} else {
		updated = append(updated, pkts...)
		updated = append(updated, bundlePkt)
	}

	encoded, err := EncodePackets(updated)
	if err != nil {
		return infoRefsBody
	}
	return encoded
}

// ClassifyLane classifies a Git Smart HTTP request into QoS lane "P0", "P1", or "P2":
//   - P0: git-receive-pack, ls-refs, bundle-uri, and metadata/control requests
//   - P1: incremental fetch (has at least one "have")
//   - P2: full/cold fetch (no "have")
func ClassifyLane(service string, req *V2Request) string {
	svc := strings.TrimSpace(service)
	if svc == "git-receive-pack" || strings.HasSuffix(svc, "/git-receive-pack") || strings.Contains(svc, "receive-pack") {
		return LaneP0
	}

	if req == nil {
		if svc == "git-upload-pack" || strings.HasSuffix(svc, "/git-upload-pack") {
			return LaneP2
		}
		return LaneP0
	}

	switch req.Command {
	case "ls-refs", "bundle-uri", "":
		return LaneP0
	case "fetch":
		if len(req.Haves) > 0 {
			return LaneP1
		}
		return LaneP2
	default:
		return LaneP0
	}
}
