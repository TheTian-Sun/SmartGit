package gitproto

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

// TC-PROTO-01: pkt-line encoding/decoding correctness and strict error handling.
func TestTCProto01_PktLineCodec(t *testing.T) {
	maxPayload := bytes.Repeat([]byte("A"), MaxPktLineDataLen) // 65516 bytes

	want := []Packet{
		{Type: PktData, Data: []byte("command=fetch\n")},
		{Type: PktData, Data: []byte{}}, // empty data line -> 0004
		{Type: PktDelim},
		{Type: PktData, Data: maxPayload},
		{Type: PktResponseEnd},
		{Type: PktFlush},
	}

	encoded, err := EncodePackets(want)
	if err != nil {
		t.Fatalf("EncodePackets failed: %v", err)
	}

	// Verify exact framing prefixes for special packets and boundary.
	if !bytes.Contains(encoded, []byte("0004")) {
		t.Fatalf("expected empty pkt-line 0004 in stream")
	}
	if !bytes.Contains(encoded, []byte("0001")) {
		t.Fatalf("expected delim-pkt 0001 in stream")
	}
	if !bytes.Contains(encoded, []byte("0002")) {
		t.Fatalf("expected response-end-pkt 0002 in stream")
	}
	if !bytes.HasSuffix(encoded, []byte("0000")) {
		t.Fatalf("expected trailing flush-pkt 0000 in stream")
	}
	if !bytes.Contains(encoded, []byte("fff0")) {
		t.Fatalf("expected max pkt-line header fff0 (65520) in stream")
	}

	got, err := ParsePackets(encoded)
	if err != nil {
		t.Fatalf("ParsePackets failed: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("packet count mismatch: got %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Type != want[i].Type {
			t.Fatalf("packet[%d] type mismatch: got %v, want %v", i, got[i].Type, want[i].Type)
		}
		if !bytes.Equal(got[i].Data, want[i].Data) {
			t.Fatalf("packet[%d] data mismatch: got len %d, want len %d", i, len(got[i].Data), len(want[i].Data))
		}
	}

	// Exceeding MaxPktLineDataLen must fail encoding.
	if _, err := EncodePktLine(make([]byte, MaxPktLineDataLen+1)); !errors.Is(err, ErrPktTooLarge) {
		t.Fatalf("expected ErrPktTooLarge, got %v", err)
	}

	// Invalid length headers and truncated frames must return explicit errors.
	badInputs := []struct {
		name  string
		input []byte
		isErr error
	}{
		{name: "length_0003", input: []byte("0003"), isErr: ErrInvalidPktLength},
		{name: "non_hex", input: []byte("zzzz"), isErr: ErrInvalidPktLength},
		{name: "partial_non_hex", input: []byte("000g"), isErr: ErrInvalidPktLength},
		{name: "exceeds_max_fff1", input: []byte("fff1"), isErr: ErrInvalidPktLength},
		{name: "exceeds_max_ffff", input: []byte("ffff"), isErr: ErrInvalidPktLength},
		{name: "truncated_header", input: []byte("00"), isErr: io.ErrUnexpectedEOF},
		{name: "truncated_payload", input: []byte("0010short"), isErr: io.ErrUnexpectedEOF},
	}

	for _, tc := range badInputs {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParsePackets(tc.input)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.isErr != nil && !errors.Is(err, tc.isErr) {
				t.Fatalf("expected error wrapping %v, got %v", tc.isErr, err)
			}
		})
	}
}

func buildV2FetchBody(t *testing.T, wants, haves []string, filter string) []byte {
	t.Helper()
	var buf bytes.Buffer
	mustWrite := func(s string) {
		if err := WritePktLine(&buf, []byte(s)); err != nil {
			t.Fatalf("WritePktLine(%q): %v", s, err)
		}
	}
	mustWrite("command=fetch\n")
	mustWrite("agent=git/2.43.0\n")
	mustWrite("object-format=sha1\n")
	if err := WriteDelim(&buf); err != nil {
		t.Fatalf("WriteDelim: %v", err)
	}
	mustWrite("thin-pack\n")
	mustWrite("ofs-delta\n")
	for _, w := range wants {
		mustWrite("want " + w + "\n")
	}
	for _, h := range haves {
		mustWrite("have " + h + "\n")
	}
	if filter != "" {
		mustWrite("filter " + filter + "\n")
	}
	mustWrite("done\n")
	if err := WriteFlush(&buf); err != nil {
		t.Fatalf("WriteFlush: %v", err)
	}
	return buf.Bytes()
}

// TC-PROTO-02: Protocol v2 fetch normalized CacheKey determinism & sensitivity.
func TestTCProto02_V2FetchCacheKey(t *testing.T) {
	sha1 := strings.Repeat("a", 40)
	sha2 := strings.Repeat("b", 40)
	sha3 := strings.Repeat("c", 40)
	sha4 := strings.Repeat("d", 40)
	sha5 := strings.Repeat("e", 40)

	body1 := buildV2FetchBody(t, []string{sha1, sha2}, []string{sha3, sha4}, "blob:none")
	// Same wants/haves/filter in different order plus duplicates.
	body2 := buildV2FetchBody(t, []string{sha2, sha1, sha2}, []string{sha4, sha3, sha3}, "blob:none")

	req1, err := ParseV2Request(body1)
	if err != nil {
		t.Fatalf("ParseV2Request(body1): %v", err)
	}
	req2, err := ParseV2Request(body2)
	if err != nil {
		t.Fatalf("ParseV2Request(body2): %v", err)
	}

	if req1.Command != "fetch" || req2.Command != "fetch" {
		t.Fatalf("expected command=fetch, got %q and %q", req1.Command, req2.Command)
	}
	if req1.Filter != "blob:none" || req2.Filter != "blob:none" {
		t.Fatalf("expected filter=blob:none, got %q and %q", req1.Filter, req2.Filter)
	}
	if req1.CacheKey() != req2.CacheKey() {
		t.Fatalf("expected identical CacheKey for reordered/duplicate fetch, got %s vs %s", req1.CacheKey(), req2.CacheKey())
	}

	// Changing want must change key.
	reqDiffWant, err := ParseV2Request(buildV2FetchBody(t, []string{sha1, sha5}, []string{sha3, sha4}, "blob:none"))
	if err != nil {
		t.Fatalf("ParseV2Request diff want: %v", err)
	}
	if reqDiffWant.CacheKey() == req1.CacheKey() {
		t.Fatalf("changing want produced same CacheKey")
	}

	// Changing have must change key.
	reqDiffHave, err := ParseV2Request(buildV2FetchBody(t, []string{sha1, sha2}, []string{sha3, sha5}, "blob:none"))
	if err != nil {
		t.Fatalf("ParseV2Request diff have: %v", err)
	}
	if reqDiffHave.CacheKey() == req1.CacheKey() {
		t.Fatalf("changing have produced same CacheKey")
	}

	// Changing filter must change key.
	reqDiffFilter, err := ParseV2Request(buildV2FetchBody(t, []string{sha1, sha2}, []string{sha3, sha4}, "tree:0"))
	if err != nil {
		t.Fatalf("ParseV2Request diff filter: %v", err)
	}
	if reqDiffFilter.CacheKey() == req1.CacheKey() {
		t.Fatalf("changing filter produced same CacheKey")
	}
}

// TC-PROTO-03: InjectBundleURICapability in /info/refs (absent & already present).
func TestTCProto03_InjectBundleURICapability(t *testing.T) {
	makeInfoRefs := func(caps ...string) []byte {
		var buf bytes.Buffer
		_ = WritePktLine(&buf, []byte("# service=git-upload-pack\n"))
		_ = WriteFlush(&buf)
		_ = WritePktLine(&buf, []byte("version 2\n"))
		for _, c := range caps {
			_ = WritePktLine(&buf, []byte(c+"\n"))
		}
		_ = WriteFlush(&buf)
		return buf.Bytes()
	}

	// Case 1: Origin response does not advertise bundle-uri.
	without := makeInfoRefs("agent=git/2.43.0", "ls-refs", "fetch=shallow filter")
	injected := InjectBundleURICapability(without)

	pkts, err := ParsePackets(injected)
	if err != nil {
		t.Fatalf("injected info/refs has invalid pkt-line framing: %v", err)
	}

	bundleCount := 0
	for _, p := range pkts {
		if p.Type == PktData && strings.TrimSuffix(string(p.Data), "\n") == "bundle-uri" {
			bundleCount++
		}
	}
	if bundleCount != 1 {
		t.Fatalf("expected exactly 1 bundle-uri capability, got %d", bundleCount)
	}
	if pkts[len(pkts)-1].Type != PktFlush {
		t.Fatalf("expected trailing flush-pkt after injection, got %v", pkts[len(pkts)-1].Type)
	}

	// Case 2: Origin response already advertises bundle-uri.
	withExisting := makeInfoRefs("agent=git/2.43.0", "ls-refs", "fetch=shallow filter", "bundle-uri")
	again := InjectBundleURICapability(withExisting)
	pkts2, err := ParsePackets(again)
	if err != nil {
		t.Fatalf("re-encoded info/refs has invalid pkt-line framing: %v", err)
	}
	bundleCount2 := 0
	for _, p := range pkts2 {
		if p.Type == PktData && strings.TrimSuffix(string(p.Data), "\n") == "bundle-uri" {
			bundleCount2++
		}
	}
	if bundleCount2 != 1 {
		t.Fatalf("expected bundle-uri not to be duplicated, got %d occurrences", bundleCount2)
	}

	// Idempotency check on already-injected output.
	twice := InjectBundleURICapability(injected)
	if !bytes.Equal(injected, twice) {
		t.Fatalf("InjectBundleURICapability is not idempotent")
	}
}

// TC-PROTO-04: Automatic QoS lane classification.
func TestTCProto04_ClassifyLane(t *testing.T) {
	lsRefsReq := &V2Request{Command: "ls-refs"}
	if got := ClassifyLane("git-upload-pack", lsRefsReq); got != LaneP0 {
		t.Fatalf("ls-refs: got %s, want P0", got)
	}

	if got := ClassifyLane("git-receive-pack", nil); got != LaneP0 {
		t.Fatalf("git-receive-pack: got %s, want P0", got)
	}

	incFetchReq := &V2Request{
		Command: "fetch",
		Wants:   []string{strings.Repeat("1", 40)},
		Haves:   []string{strings.Repeat("2", 40)},
	}
	if got := ClassifyLane("git-upload-pack", incFetchReq); got != LaneP1 {
		t.Fatalf("incremental fetch: got %s, want P1", got)
	}

	fullFetchReq := &V2Request{
		Command: "fetch",
		Wants:   []string{strings.Repeat("1", 40)},
	}
	if got := ClassifyLane("git-upload-pack", fullFetchReq); got != LaneP2 {
		t.Fatalf("full fetch: got %s, want P2", got)
	}
}
