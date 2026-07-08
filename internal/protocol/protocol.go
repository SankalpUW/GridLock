package protocol

import (
	"errors"
	"fmt"
)

// Packet types. Client->server, server->client, and server<->server (peer)
// packets share one type space.
const (
	// Client -> server.
	PktHello byte = 0x01 // join request
	PktInput byte = 0x02 // input batch + snapshot ack
	PktPing  byte = 0x03 // RTT probe (also answered pre-join, for region selection)
	PktBye   byte = 0x04 // graceful leave

	// Server -> client.
	PktWelcome  byte = 0x10 // join accepted; static match parameters
	PktSnapshot byte = 0x11 // authoritative world state (delta or keyframe)
	PktRoster   byte = 0x12 // id -> name/color mapping for all known players
	PktPong     byte = 0x13 // RTT probe reply
	PktRefuse   byte = 0x14 // join rejected (server full)

	// Server <-> server (peer replication).
	PktPeerOps    byte = 0x20 // op-based CRDT push: recent paint operations
	PktPeerState  byte = 0x21 // state-based anti-entropy: a band of grid rows
	PktPeerRoster byte = 0x22 // names of players hosted on the sending region
)

// Headings a player can hold. Terminal keyboards deliver key presses but not
// releases, so movement is modal: a key sets the heading, and the player
// keeps moving until stopped.
const (
	HeadStop  uint8 = 0
	HeadUp    uint8 = 1
	HeadDown  uint8 = 2
	HeadLeft  uint8 = 3
	HeadRight uint8 = 4
	headMax   uint8 = 4
)

// MaxPlayersPerRegion bounds the local player slots on one region server.
// Player IDs are RegionID*MaxPlayersPerRegion + slot, so IDs are globally
// unique across regions and fit in a byte (owner 0 means "unpainted").
const MaxPlayersPerRegion = 30

// MaxRegions bounds the number of federated region servers.
const MaxRegions = 8

// PlayerID composes a globally unique player ID from a region and a local
// slot (1-based; slot 0 is never allocated so owner byte 0 stays "empty").
func PlayerID(regionID uint8, slot uint8) uint8 {
	return regionID*MaxPlayersPerRegion + slot
}

// RegionOf recovers the region that hosts a player ID.
func RegionOf(playerID uint8) uint8 {
	return (playerID - 1) / MaxPlayersPerRegion
}

// Hello is the join request.
type Hello struct {
	Name string
}

func (h Hello) Encode() ([]byte, error) {
	w := NewWriter(PktHello)
	w.Str(h.Name)
	return w.Bytes()
}

func DecodeHello(r *Reader) (Hello, error) {
	h := Hello{Name: r.Str()}
	return h, r.Err()
}

// Welcome carries everything static the client needs to simulate locally.
type Welcome struct {
	PlayerID   uint8
	RegionID   uint8
	RegionName string
	GridW      uint8
	GridH      uint8
	TickRate   uint8 // simulation ticks per second
	SnapEvery  uint8 // a snapshot is sent every SnapEvery ticks
}

func (m Welcome) Encode() ([]byte, error) {
	w := NewWriter(PktWelcome)
	w.U8(m.PlayerID)
	w.U8(m.RegionID)
	w.Str(m.RegionName)
	w.U8(m.GridW)
	w.U8(m.GridH)
	w.U8(m.TickRate)
	w.U8(m.SnapEvery)
	return w.Bytes()
}

func DecodeWelcome(r *Reader) (Welcome, error) {
	m := Welcome{
		PlayerID:   r.U8(),
		RegionID:   r.U8(),
		RegionName: r.Str(),
		GridW:      r.U8(),
		GridH:      r.U8(),
		TickRate:   r.U8(),
		SnapEvery:  r.U8(),
	}
	if r.Err() == nil && (m.TickRate == 0 || m.SnapEvery == 0 || m.GridW == 0 || m.GridH == 0) {
		return m, errors.New("protocol: welcome with zero parameters")
	}
	return m, r.Err()
}

// InputStep is one simulation tick worth of player intent.
type InputStep struct {
	Seq     uint32
	Heading uint8
}

// InputBatch is sent every client tick. It redundantly repeats the last few
// unacknowledged inputs so a lost datagram rarely loses an input, and acks
// the newest snapshot tick the client has applied (which drives server-side
// delta compression).
type InputBatch struct {
	AckTick uint32
	Steps   []InputStep // ascending Seq, contiguous
}

// MaxRedundantInputs bounds the redundancy window.
const MaxRedundantInputs = 8

func (m InputBatch) Encode() ([]byte, error) {
	if len(m.Steps) == 0 || len(m.Steps) > MaxRedundantInputs {
		return nil, fmt.Errorf("protocol: input batch of %d steps", len(m.Steps))
	}
	w := NewWriter(PktInput)
	w.U32(m.AckTick)
	// Steps are contiguous by construction, so only the first Seq is sent.
	w.U32(m.Steps[0].Seq)
	w.U8(uint8(len(m.Steps)))
	for _, s := range m.Steps {
		w.U8(s.Heading)
	}
	return w.Bytes()
}

func DecodeInputBatch(r *Reader) (InputBatch, error) {
	m := InputBatch{AckTick: r.U32()}
	firstSeq := r.U32()
	n := int(r.U8())
	if n == 0 || n > MaxRedundantInputs {
		return m, fmt.Errorf("protocol: input batch of %d steps", n)
	}
	m.Steps = make([]InputStep, 0, n)
	for i := 0; i < n; i++ {
		h := r.U8()
		if h > headMax {
			return m, fmt.Errorf("protocol: bad heading %d", h)
		}
		m.Steps = append(m.Steps, InputStep{Seq: firstSeq + uint32(i), Heading: h})
	}
	return m, r.Err()
}

// Ping carries an opaque client timestamp (microseconds, for sub-ms RTT
// resolution on fast paths) echoed back in Pong.
type Ping struct {
	Echo uint64
}

func (m Ping) Encode() ([]byte, error) {
	w := NewWriter(PktPing)
	w.U64(m.Echo)
	return w.Bytes()
}

func DecodePing(r *Reader) (Ping, error) {
	m := Ping{Echo: r.U64()}
	return m, r.Err()
}

// Pong answers a Ping.
type Pong struct {
	Echo       uint64 // client timestamp, returned untouched
	ServerTick uint32
}

func (m Pong) Encode() ([]byte, error) {
	w := NewWriter(PktPong)
	w.U64(m.Echo)
	w.U32(m.ServerTick)
	return w.Bytes()
}

func DecodePong(r *Reader) (Pong, error) {
	m := Pong{Echo: r.U64(), ServerTick: r.U32()}
	return m, r.Err()
}

// PlayerState is one player's authoritative kinematic state in a snapshot.
type PlayerState struct {
	ID      uint8
	X, Y    float32 // cell units; fractional
	Heading uint8
}

// CellDelta is one grid cell ownership change.
type CellDelta struct {
	Idx   uint16 // y*W + x
	Owner uint8  // 0 = unpainted
}

// Snapshot flags.
const (
	SnapKeyframe uint8 = 1 << 0 // grid payload is the full grid, not deltas
)

// Snapshot is the authoritative state broadcast. The grid portion is
// per-recipient: deltas since the tick that client last acked, or a full
// keyframe when the client is too far behind (or just joined).
type Snapshot struct {
	Tick         uint32
	LastInputSeq uint32 // newest input seq the server has applied for the recipient
	Flags        uint8
	Players      []PlayerState
	Deltas       []CellDelta // when !keyframe
	GridOwners   []byte      // when keyframe: W*H owner bytes
}

// MaxSnapshotDeltas keeps delta snapshots under the packet budget; beyond
// this a keyframe is cheaper anyway.
const MaxSnapshotDeltas = 300

func (m Snapshot) Encode() ([]byte, error) {
	w := NewWriter(PktSnapshot)
	w.U32(m.Tick)
	w.U32(m.LastInputSeq)
	w.U8(m.Flags)
	if len(m.Players) > 255 {
		return nil, errors.New("protocol: too many players")
	}
	w.U8(uint8(len(m.Players)))
	for _, p := range m.Players {
		w.U8(p.ID)
		w.F32(p.X)
		w.F32(p.Y)
		w.U8(p.Heading)
	}
	if m.Flags&SnapKeyframe != 0 {
		w.U16(uint16(len(m.GridOwners)))
		w.Raw(m.GridOwners)
	} else {
		if len(m.Deltas) > MaxSnapshotDeltas {
			return nil, fmt.Errorf("protocol: %d deltas exceeds max", len(m.Deltas))
		}
		w.U16(uint16(len(m.Deltas)))
		for _, d := range m.Deltas {
			w.U16(d.Idx)
			w.U8(d.Owner)
		}
	}
	return w.Bytes()
}

func DecodeSnapshot(r *Reader) (Snapshot, error) {
	m := Snapshot{
		Tick:         r.U32(),
		LastInputSeq: r.U32(),
		Flags:        r.U8(),
	}
	nPlayers := int(r.U8())
	m.Players = make([]PlayerState, 0, nPlayers)
	for i := 0; i < nPlayers; i++ {
		m.Players = append(m.Players, PlayerState{
			ID:      r.U8(),
			X:       r.F32(),
			Y:       r.F32(),
			Heading: r.U8(),
		})
	}
	if m.Flags&SnapKeyframe != 0 {
		n := int(r.U16())
		m.GridOwners = r.RawN(n)
	} else {
		n := int(r.U16())
		if n > MaxSnapshotDeltas {
			return m, fmt.Errorf("protocol: %d deltas exceeds max", n)
		}
		m.Deltas = make([]CellDelta, 0, n)
		for i := 0; i < n; i++ {
			m.Deltas = append(m.Deltas, CellDelta{Idx: r.U16(), Owner: r.U8()})
		}
	}
	return m, r.Err()
}

// RosterEntry names a player ID. Roster packets are re-sent periodically so
// they need no reliability layer.
type RosterEntry struct {
	ID   uint8
	Name string
}

type Roster struct {
	Entries []RosterEntry
}

func (m Roster) Encode() ([]byte, error) {
	if len(m.Entries) > 255 {
		return nil, errors.New("protocol: roster too large")
	}
	w := NewWriter(PktRoster)
	w.U8(uint8(len(m.Entries)))
	for _, e := range m.Entries {
		w.U8(e.ID)
		w.Str(e.Name)
	}
	return w.Bytes()
}

func DecodeRoster(r *Reader) (Roster, error) {
	n := int(r.U8())
	m := Roster{Entries: make([]RosterEntry, 0, n)}
	for i := 0; i < n; i++ {
		m.Entries = append(m.Entries, RosterEntry{ID: r.U8(), Name: r.Str()})
	}
	return m, r.Err()
}

// Bye is a graceful leave notification.
type Bye struct{}

func (Bye) Encode() ([]byte, error) {
	return NewWriter(PktBye).Bytes()
}

// Refuse tells a client why a join was rejected.
type Refuse struct {
	Reason string
}

func (m Refuse) Encode() ([]byte, error) {
	w := NewWriter(PktRefuse)
	w.Str(m.Reason)
	return w.Bytes()
}

func DecodeRefuse(r *Reader) (Refuse, error) {
	m := Refuse{Reason: r.Str()}
	return m, r.Err()
}
