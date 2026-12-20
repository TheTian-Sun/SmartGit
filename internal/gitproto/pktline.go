package gitproto

import (
	"bytes"
	"errors"
	"fmt"
	"io"
)

const (
	// MaxPktLineDataLen is the maximum payload size of a Git pkt-line (65516 bytes).
	MaxPktLineDataLen = 65516
	// MaxPktLineLen is the maximum total length of a Git pkt-line including the 4-byte length prefix.
	MaxPktLineLen = 65520
)

var (
	// ErrInvalidPktLength indicates a malformed or out-of-range 4-hex pkt-line length header.
	ErrInvalidPktLength = errors.New("gitproto: invalid pkt-line length")
	// ErrPktTooLarge indicates a payload exceeding MaxPktLineDataLen (65516 bytes).
	ErrPktTooLarge = errors.New("gitproto: pkt-line payload exceeds maximum 65516 bytes")
)

// PktType identifies the kind of Git pkt-line frame.
type PktType int

const (
	PktData PktType = iota
	PktFlush        // 0000
	PktDelim        // 0001
	PktResponseEnd  // 0002
)

// String returns a human-readable representation of PktType.
func (t PktType) String() string {
	switch t {
	case PktData:
		return "data"
	case PktFlush:
		return "flush"
	case PktDelim:
		return "delim"
	case PktResponseEnd:
		return "response-end"
	default:
		return fmt.Sprintf("unknown(%d)", int(t))
	}
}

// Packet represents a single decoded Git pkt-line.
type Packet struct {
	Type PktType
	Data []byte
}

// EncodeFlush returns a flush-pkt ("0000").
func EncodeFlush() []byte {
	return []byte("0000")
}

// EncodeDelim returns a delim-pkt ("0001").
func EncodeDelim() []byte {
	return []byte("0001")
}

// EncodeResponseEnd returns a response-end-pkt ("0002").
func EncodeResponseEnd() []byte {
	return []byte("0002")
}

// EncodePktLine encodes raw payload bytes into a Git pkt-line with a 4-hex length header.
func EncodePktLine(data []byte) ([]byte, error) {
	if len(data) > MaxPktLineDataLen {
		return nil, fmt.Errorf("%w: got %d bytes", ErrPktTooLarge, len(data))
	}
	total := len(data) + 4
	out := make([]byte, total)
	formatHex4(out[:4], total)
	copy(out[4:], data)
	return out, nil
}

// EncodePktLineString encodes a string payload into a Git pkt-line.
func EncodePktLineString(s string) ([]byte, error) {
	return EncodePktLine([]byte(s))
}

// EncodePacket encodes a Packet into its wire representation.
func EncodePacket(pkt Packet) ([]byte, error) {
	switch pkt.Type {
	case PktFlush:
		return EncodeFlush(), nil
	case PktDelim:
		return EncodeDelim(), nil
	case PktResponseEnd:
		return EncodeResponseEnd(), nil
	case PktData:
		return EncodePktLine(pkt.Data)
	default:
		return nil, fmt.Errorf("gitproto: unsupported packet type %d", pkt.Type)
	}
}

// EncodePackets encodes a slice of packets sequentially.
func EncodePackets(pkts []Packet) ([]byte, error) {
	var buf bytes.Buffer
	for _, p := range pkts {
		b, err := EncodePacket(p)
		if err != nil {
			return nil, err
		}
		buf.Write(b)
	}
	return buf.Bytes(), nil
}

// WritePacket writes a single Packet to w.
func WritePacket(w io.Writer, pkt Packet) error {
	b, err := EncodePacket(pkt)
	if err != nil {
		return err
	}
	_, err = w.Write(b)
	return err
}

// WritePktLine writes a data pkt-line to w.
func WritePktLine(w io.Writer, data []byte) error {
	return WritePacket(w, Packet{Type: PktData, Data: data})
}

// WriteFlush writes a flush-pkt ("0000") to w.
func WriteFlush(w io.Writer) error {
	_, err := w.Write(EncodeFlush())
	return err
}

// WriteDelim writes a delim-pkt ("0001") to w.
func WriteDelim(w io.Writer) error {
	_, err := w.Write(EncodeDelim())
	return err
}

// WriteResponseEnd writes a response-end-pkt ("0002") to w.
func WriteResponseEnd(w io.Writer) error {
	_, err := w.Write(EncodeResponseEnd())
	return err
}

// ReadPacket reads and validates a single Git pkt-line from r.
// Returns io.EOF only when no bytes are available before EOF.
func ReadPacket(r io.Reader) (Packet, error) {
	var hdr [4]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return Packet{}, io.EOF
		}
		return Packet{}, fmt.Errorf("gitproto: truncated pkt-line header: %w", io.ErrUnexpectedEOF)
	}

	pktLen, err := parseHex4(hdr)
	if err != nil {
		return Packet{}, err
	}

	switch pktLen {
	case 0:
		return Packet{Type: PktFlush}, nil
	case 1:
		return Packet{Type: PktDelim}, nil
	case 2:
		return Packet{Type: PktResponseEnd}, nil
	case 3:
		return Packet{}, fmt.Errorf("%w: length 0003 is reserved/invalid", ErrInvalidPktLength)
	}

	if pktLen > MaxPktLineLen {
		return Packet{}, fmt.Errorf("%w: length %d exceeds max %d", ErrInvalidPktLength, pktLen, MaxPktLineLen)
	}

	payloadLen := pktLen - 4
	payload := make([]byte, payloadLen)
	if payloadLen > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return Packet{}, fmt.Errorf("gitproto: truncated pkt-line payload (expected %d bytes): %w", payloadLen, io.ErrUnexpectedEOF)
		}
	}

	return Packet{Type: PktData, Data: payload}, nil
}

// ReadAllPackets reads all pkt-lines from r until io.EOF.
func ReadAllPackets(r io.Reader) ([]Packet, error) {
	var pkts []Packet
	for {
		pkt, err := ReadPacket(r)
		if errors.Is(err, io.EOF) {
			return pkts, nil
		}
		if err != nil {
			return nil, err
		}
		pkts = append(pkts, pkt)
	}
}

// ParsePackets parses all pkt-lines from a byte slice.
func ParsePackets(data []byte) ([]Packet, error) {
	return ReadAllPackets(bytes.NewReader(data))
}

func formatHex4(dst []byte, v int) {
	const digits = "0123456789abcdef"
	dst[0] = digits[(v>>12)&0xf]
	dst[1] = digits[(v>>8)&0xf]
	dst[2] = digits[(v>>4)&0xf]
	dst[3] = digits[v&0xf]
}

func parseHex4(hdr [4]byte) (int, error) {
	val := 0
	for i := 0; i < 4; i++ {
		c := hdr[i]
		var nibble int
		switch {
		case c >= '0' && c <= '9':
			nibble = int(c - '0')
		case c >= 'a' && c <= 'f':
			nibble = int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			nibble = int(c-'A') + 10
		default:
			return 0, fmt.Errorf("%w: non-hex header %q", ErrInvalidPktLength, string(hdr[:]))
		}
		val = (val << 4) | nibble
	}
	return val, nil
}
