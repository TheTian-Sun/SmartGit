package sparse

import (
	"crypto/sha256"
	"encoding/hex"
	"path"
	"sort"
	"strings"
)

// TreeEntry describes a single file blob in a Git commit tree manifest.
type TreeEntry struct {
	Path    string `json:"path"`
	Mode    string `json:"mode"`
	BlobSHA string `json:"blob_sha"`
	Size    int64  `json:"size"`
}

// TreeManifest represents the filtered sparse file listing for a commit.
type TreeManifest struct {
	Repo        string      `json:"repo"`
	CommitSHA   string      `json:"commit_sha"`
	ProfileHash string      `json:"profile_hash"`
	Entries     []TreeEntry `json:"entries"`
}

// NormalizePaths cleans, deduplicates, and lexicographically sorts sparse path specs.
// Leading/trailing slashes and "./" prefixes are removed so inputs like
// ["b/c", "a/", "a"] and ["a", "b/c/"] normalize to ["a", "b/c"].
func NormalizePaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}

	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		p := normalizeSinglePath(raw)
		if p == "" {
			continue
		}
		if _, exists := seen[p]; exists {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func normalizeSinglePath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimLeft(p, "/")
	p = strings.TrimRight(p, "/")
	if p == "" {
		return ""
	}
	p = path.Clean(p)
	p = strings.TrimPrefix(p, "./")
	p = strings.TrimLeft(p, "/")
	if p == "" {
		return ""
	}
	return p
}

// ProfileHash computes a deterministic SHA-256 hex digest over normalized paths.
func ProfileHash(paths []string) string {
	norm := NormalizePaths(paths)
	h := sha256.New()
	for i, p := range norm {
		if i > 0 {
			h.Write([]byte{'\n'})
		}
		h.Write([]byte(p))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// MatchPath reports whether entryPath matches any normalized sparse cone/prefix pattern.
// A pattern "services/pay" matches "services/pay" and "services/pay/**",
// but does NOT match "services/payment-v2/**".
// A pattern "Makefile" matches root "Makefile", NOT "other/Makefile".
// Pattern "." matches all entries in the repository.
func MatchPath(entryPath string, normalizedPaths []string) bool {
	if len(normalizedPaths) == 0 {
		return false
	}
	ep := normalizeSinglePath(entryPath)
	if ep == "" {
		return false
	}
	for _, pat := range normalizedPaths {
		if pat == "." {
			return true
		}
		if ep == pat {
			return true
		}
		if strings.HasPrefix(ep, pat+"/") {
			return true
		}
	}
	return false
}

// MatchPaths filters entries using strict cone/prefix matching against paths.
func MatchPaths(entries []TreeEntry, paths []string) []TreeEntry {
	norm := NormalizePaths(paths)
	if len(norm) == 0 || len(entries) == 0 {
		return []TreeEntry{}
	}

	matched := make([]TreeEntry, 0)
	for _, e := range entries {
		if MatchPath(e.Path, norm) {
			matched = append(matched, e)
		}
	}
	return matched
}
