// Package protocol defines gridlock's binary wire format.
//
// All game traffic (client<->server and server<->server) uses a compact
// little-endian binary encoding over UDP. Every packet begins with a
// three-byte header: magic 'G', protocol version, packet type. Packets are
// designed to fit well under a 1200-byte budget so they never fragment at
// the IP layer.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

const (
	// Magic is the first byte of every gridlock packet.
	Magic = byte('G')
	// Version is the wire protocol version. Peers with mismatched
	// versions ignore each other's packets.
	Version = byte(1)
	// HeaderLen is the length of the packet header (magic, version, type).
	HeaderLen = 3
	// MaxPacketLen is the largest datagram we ever produce. Kept below
	// common MTU (1500) minus IP/UDP overhead so packets never fragment.
	MaxPacketLen = 1200
	// MaxNameLen bounds player and region names on the wire.
	MaxNameLen = 12
)

var (
	ErrShortPacket = errors.New("protocol: packet too short")
	ErrBadMagic    = errors.New("protocol: bad magic byte")
	ErrBadVersion  = errors.New("protocol: protocol version mismatch")
	ErrOverflow    = errors.New("protocol: read past end of packet")
	ErrTooLong     = errors.New("protocol: field exceeds length limit")
)

// Writer builds a packet into a byte slice. Errors are sticky: after the
// first failure all subsequent writes are no-ops and Bytes returns the error.
type Writer struct {
	buf []byte
	err error
}

// NewWriter starts a packet of the given type with the standard header.
func NewWriter(pktType byte) *Writer {
	w := &Writer{buf: make([]byte, 0, 256)}
	w.buf = append(w.buf, Magic, Version, pktType)
	return w
}

func (w *Writer) U8(v uint8) {
	if w.err != nil {
		return
	}
	w.buf = append(w.buf, v)
}

func (w *Writer) U16(v uint16) {
	if w.err != nil {
		return
	}
	w.buf = binary.LittleEndian.AppendUint16(w.buf, v)
}

func (w *Writer) U32(v uint32) {
	if w.err != nil {
		return
	}
	w.buf = binary.LittleEndian.AppendUint32(w.buf, v)
}

func (w *Writer) U64(v uint64) {
	if w.err != nil {
		return
	}
	w.buf = binary.LittleEndian.AppendUint64(w.buf, v)
}

func (w *Writer) F32(v float32) {
	w.U32(math.Float32bits(v))
}

// Str writes a length-prefixed string (max MaxNameLen bytes).
func (w *Writer) Str(s string) {
	if w.err != nil {
		return
	}
	if len(s) > MaxNameLen {
		w.err = fmt.Errorf("%w: string %q", ErrTooLong, s)
		return
	}
	w.buf = append(w.buf, byte(len(s)))
	w.buf = append(w.buf, s...)
}

// Raw appends bytes verbatim (caller is responsible for length framing).
func (w *Writer) Raw(b []byte) {
	if w.err != nil {
		return
	}
	w.buf = append(w.buf, b...)
}

// Bytes finalizes the packet.
func (w *Writer) Bytes() ([]byte, error) {
	if w.err != nil {
		return nil, w.err
	}
	if len(w.buf) > MaxPacketLen {
		return nil, fmt.Errorf("%w: packet is %d bytes", ErrTooLong, len(w.buf))
	}
	return w.buf, nil
}

// Reader decodes a packet. Like Writer, errors are sticky; check Err (or the
// error from Type) once after reading all fields.
type Reader struct {
	buf []byte
	pos int
	err error
}

// NewReader validates the header and returns a reader positioned at the
// payload along with the packet type.
func NewReader(pkt []byte) (*Reader, byte, error) {
	if len(pkt) < HeaderLen {
		return nil, 0, ErrShortPacket
	}
	if pkt[0] != Magic {
		return nil, 0, ErrBadMagic
	}
	if pkt[1] != Version {
		return nil, 0, ErrBadVersion
	}
	return &Reader{buf: pkt, pos: HeaderLen}, pkt[2], nil
}

func (r *Reader) need(n int) bool {
	if r.err != nil {
		return false
	}
	if r.pos+n > len(r.buf) {
		r.err = ErrOverflow
		return false
	}
	return true
}

func (r *Reader) U8() uint8 {
	if !r.need(1) {
		return 0
	}
	v := r.buf[r.pos]
	r.pos++
	return v
}

func (r *Reader) U16() uint16 {
	if !r.need(2) {
		return 0
	}
	v := binary.LittleEndian.Uint16(r.buf[r.pos:])
	r.pos += 2
	return v
}

func (r *Reader) U32() uint32 {
	if !r.need(4) {
		return 0
	}
	v := binary.LittleEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return v
}

func (r *Reader) U64() uint64 {
	if !r.need(8) {
		return 0
	}
	v := binary.LittleEndian.Uint64(r.buf[r.pos:])
	r.pos += 8
	return v
}

func (r *Reader) F32() float32 {
	return math.Float32frombits(r.U32())
}

func (r *Reader) Str() string {
	n := int(r.U8())
	if n > MaxNameLen {
		r.err = ErrTooLong
		return ""
	}
	if !r.need(n) {
		return ""
	}
	s := string(r.buf[r.pos : r.pos+n])
	r.pos += n
	return s
}

// RawN reads exactly n bytes.
func (r *Reader) RawN(n int) []byte {
	if n < 0 || !r.need(n) {
		return nil
	}
	b := r.buf[r.pos : r.pos+n]
	r.pos += n
	return b
}

// Err returns the first decoding error, if any.
func (r *Reader) Err() error { return r.err }
