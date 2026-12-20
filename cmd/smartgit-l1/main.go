package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/sun/smartgit/internal/cas"
	"github.com/sun/smartgit/internal/l1"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	subcmd := os.Args[1]
	args := os.Args[2:]

	var err error
	switch subcmd {
	case "daemon":
		err = runDaemon(args)
	case "materialize":
		err = runMaterialize(args)
	case "gc":
		err = runGC(args)
	case "status":
		err = runStatus(args)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "smartgit-l1: unknown subcommand %q\n", subcmd)
		usage()
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "smartgit-l1 %s: %v\n", subcmd, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: smartgit-l1 <command> [flags]

Commands:
  daemon       Start the L1 daemon (Git Smart HTTP proxy, P2P PeerServer, metrics, control API)
  materialize  Materialize a sparse workspace from L1 CAS / L2 Edge
  gc           Run lease-safe LRU garbage collection on the L1 CAS store
  status       Query status from a running L1 daemon`)
}

func runDaemon(args []string) error {
	fs := flag.NewFlagSet("daemon", flag.ContinueOnError)
	listen := fs.String("listen", "127.0.0.1:7878", "HTTP listen address")
	l2URL := fs.String("l2", "", "L2 Edge base URL (required)")
	cacheDir := fs.String("cache-dir", ".smartgit-l1", "Local persistent cache directory")
	az := fs.String("az", "default", "Availability zone identifier")
	p2pThreshold := fs.Int64("p2p-threshold", l1.DefaultP2PThresholdBytes, "Missing-bytes threshold to prefer P2P Sparse Profile downloads")
	staticProxy := fs.String("static-http-proxy", "", "Optional static HTTP proxy for seed/fallback downloads (Dragonfly/CDN)")
	peerID := fs.String("peer-id", "", "Optional explicit P2P peer ID")
	advertiseURL := fs.String("advertise-url", "", "Optional advertised peer base URL")
	maxCASBytes := fs.Int64("max-cas-bytes", 0, "Default CAS size limit for GC (0 = unlimited)")
	enableSSE := fs.Bool("enable-sse", true, "Enable SSE ref invalidation subscription to L2 Edge")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*l2URL) == "" {
		return fmt.Errorf("--l2 is required")
	}

	d, err := l1.NewDaemon(l1.Config{
		ListenAddr:        *listen,
		L2URL:             *l2URL,
		CacheDir:          *cacheDir,
		AZ:                *az,
		P2PThresholdBytes: *p2pThreshold,
		StaticHTTPProxy:   *staticProxy,
		PeerID:            *peerID,
		AdvertiseURL:      *advertiseURL,
		MaxCASBytes:       *maxCASBytes,
		EnableSSE:         *enableSSE,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := d.Start(ctx); err != nil {
		return err
	}
	fmt.Printf("smartgit-l1 daemon listening on %s (l2=%s, az=%s, cache=%s)\n", d.URL(), *l2URL, *az, *cacheDir)

	<-ctx.Done()
	return d.Close()
}

func runMaterialize(args []string) error {
	fs := flag.NewFlagSet("materialize", flag.ContinueOnError)
	repo := fs.String("repo", "", "Repository name (required)")
	sha := fs.String("sha", "", "Commit SHA or ref (alias for --ref)")
	ref := fs.String("ref", "HEAD", "Commit SHA or branch/tag ref")
	pathsStr := fs.String("paths", "", "Comma-separated sparse paths")
	dest := fs.String("dest", "", "Destination workspace directory (required)")
	mode := fs.String("mode", "ro", "Materialization mode: ro (read-only) or rw (read-write)")
	l1URL := fs.String("l1", "", "Running L1 daemon URL (if set, delegates via POST /v1/l1/materialize)")
	l2URL := fs.String("l2", "", "L2 Edge base URL (used when running in-process without --l1)")
	cacheDir := fs.String("cache-dir", ".smartgit-l1", "Local persistent cache directory (in-process mode)")
	az := fs.String("az", "default", "Availability zone identifier (in-process mode)")
	p2pThreshold := fs.Int64("p2p-threshold", l1.DefaultP2PThresholdBytes, "Missing-bytes threshold for P2P downloads")
	forceP2P := fs.Bool("force-p2p", false, "Force P2P Sparse Profile download path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*repo) == "" {
		return fmt.Errorf("--repo is required")
	}
	if strings.TrimSpace(*dest) == "" {
		return fmt.Errorf("--dest is required")
	}

	targetRef := *ref
	if strings.TrimSpace(*sha) != "" {
		targetRef = strings.TrimSpace(*sha)
	}

	readOnly := true
	switch strings.ToLower(strings.TrimSpace(*mode)) {
	case "ro", "readonly", "read-only":
		readOnly = true
	case "rw", "readwrite", "read-write":
		readOnly = false
	default:
		return fmt.Errorf("invalid --mode %q (expected ro or rw)", *mode)
	}

	var paths []string
	for _, p := range strings.Split(*pathsStr, ",") {
		if tp := strings.TrimSpace(p); tp != "" {
			paths = append(paths, tp)
		}
	}

	req := l1.MaterializeRequest{
		Repo:     *repo,
		Ref:      targetRef,
		Paths:    paths,
		DestDir:  *dest,
		ReadOnly: readOnly,
		ForceP2P: *forceP2P,
	}

	if strings.TrimSpace(*l1URL) != "" {
		var res l1.MaterializeResult
		if err := postJSON(strings.TrimRight(*l1URL, "/")+"/v1/l1/materialize", req, &res); err != nil {
			return err
		}
		return printJSON(res)
	}

	if strings.TrimSpace(*l2URL) == "" {
		return fmt.Errorf("either --l1 or --l2 is required")
	}

	d, err := l1.NewDaemon(l1.Config{
		L2URL:             *l2URL,
		CacheDir:          *cacheDir,
		AZ:                *az,
		P2PThresholdBytes: *p2pThreshold,
	})
	if err != nil {
		return err
	}

	res, err := d.Materialize(context.Background(), req)
	if err != nil {
		return err
	}
	return printJSON(res)
}

func runGC(args []string) error {
	fs := flag.NewFlagSet("gc", flag.ContinueOnError)
	l1URL := fs.String("l1", "", "Running L1 daemon URL (if set, delegates via POST /v1/l1/gc)")
	cacheDir := fs.String("cache-dir", ".smartgit-l1", "Local persistent cache directory (direct mode)")
	maxBytes := fs.Int64("max-bytes", 0, "Target CAS size limit in bytes")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*l1URL) != "" {
		var stats cas.EvictStats
		payload := map[string]int64{"max_bytes": *maxBytes}
		if err := postJSON(strings.TrimRight(*l1URL, "/")+"/v1/l1/gc", payload, &stats); err != nil {
			return err
		}
		return printJSON(stats)
	}

	store, err := cas.NewStore(filepath.Join(*cacheDir, "cas"))
	if err != nil {
		return err
	}
	stats, err := store.EvictToLimit(*maxBytes)
	if err != nil {
		return err
	}
	return printJSON(stats)
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	l1URL := fs.String("l1", "http://127.0.0.1:7878", "Running L1 daemon URL")
	if err := fs.Parse(args); err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(strings.TrimRight(*l1URL, "/") + "/v1/l1/status")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	fmt.Println(strings.TrimSpace(string(body)))
	return nil
}

func postJSON(url string, reqBody any, respOut any) error {
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	client := &http.Client{}
	resp, err := client.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if respOut != nil {
		return json.Unmarshal(body, respOut)
	}
	return nil
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
