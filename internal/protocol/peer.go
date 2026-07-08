package protocol

import (
	"errors"
	"fmt"

	"gridlock/internal/crdt"
)

// Peer packets replicate the territory CRDT between region servers. Two
// complementary mechanisms are used:
//
//   - PeerOps: op-based push. Every paint is sent to every peer immediately
//     (batched per tick). Low latency, but UDP may drop it.
//   - PeerState: state-based anti-entropy. Each server continuously cycles
//     through the grid a few rows at a time, sending full cell state
//     (owner + HLC timestamp). Because LWW merge is idempotent, this
//     repairs any loss — including entire partitions — with zero
//     bookkeeping about what was missed.

const (
	tsWireLen   = 8 + 2 + 1 // Wall + Logical + Node
	cellWireLen = 1 + tsWireLen

	// MaxPeerOps bounds one PeerOps packet.
	MaxPeerOps = 80
	// MaxPeerStateCells keeps a PeerState packet under the size budget.
	MaxPeerStateCells = 96
)

func writeTS(w *Writer, ts crdt.Timestamp) {
	w.U64(ts.Wall)
	w.U16(ts.Logical)
	w.U8(ts.Node)
}

func readTS(r *Reader) crdt.Timestamp {
	return crdt.Timestamp{Wall: r.U64(), Logical: r.U16(), Node: r.U8()}
}

// PeerOps pushes recent paint operations to a peer region.
type PeerOps struct {
	RegionID uint8
	Ops      []crdt.Op
}

func (m PeerOps) Encode() ([]byte, error) {
	if len(m.Ops) == 0 || len(m.Ops) > MaxPeerOps {
		return nil, fmt.Errorf("protocol: peer ops batch of %d", len(m.Ops))
	}
	w := NewWriter(PktPeerOps)
	w.U8(m.RegionID)
	w.U8(uint8(len(m.Ops)))
	for _, op := range m.Ops {
		w.U16(op.Idx)
		w.U8(op.Owner)
		writeTS(w, op.TS)
	}
	return w.Bytes()
}

func DecodePeerOps(r *Reader) (PeerOps, error) {
	m := PeerOps{RegionID: r.U8()}
	n := int(r.U8())
	if n > MaxPeerOps {
		return m, errors.New("protocol: peer ops batch too large")
	}
	m.Ops = make([]crdt.Op, 0, n)
	for i := 0; i < n; i++ {
		m.Ops = append(m.Ops, crdt.Op{Idx: r.U16(), Owner: r.U8(), TS: readTS(r)})
	}
	return m, r.Err()
}

// PeerState carries a contiguous band of grid cells for anti-entropy.
type PeerState struct {
	RegionID uint8
	StartIdx uint16
	Cells    []crdt.Cell
}

func (m PeerState) Encode() ([]byte, error) {
	if len(m.Cells) == 0 || len(m.Cells) > MaxPeerStateCells {
		return nil, fmt.Errorf("protocol: peer state band of %d cells", len(m.Cells))
	}
	w := NewWriter(PktPeerState)
	w.U8(m.RegionID)
	w.U16(m.StartIdx)
	w.U8(uint8(len(m.Cells)))
	for _, c := range m.Cells {
		w.U8(c.Owner)
		writeTS(w, c.TS)
	}
	return w.Bytes()
}

func DecodePeerState(r *Reader) (PeerState, error) {
	m := PeerState{RegionID: r.U8(), StartIdx: r.U16()}
	n := int(r.U8())
	if n > MaxPeerStateCells {
		return m, errors.New("protocol: peer state band too large")
	}
	m.Cells = make([]crdt.Cell, 0, n)
	for i := 0; i < n; i++ {
		m.Cells = append(m.Cells, crdt.Cell{Owner: r.U8(), TS: readTS(r)})
	}
	return m, r.Err()
}

// PeerRoster shares the names of players hosted on the sending region so
// every region can show a global scoreboard.
type PeerRoster struct {
	RegionID uint8
	Entries  []RosterEntry
}

func (m PeerRoster) Encode() ([]byte, error) {
	if len(m.Entries) > MaxPlayersPerRegion {
		return nil, errors.New("protocol: peer roster too large")
	}
	w := NewWriter(PktPeerRoster)
	w.U8(m.RegionID)
	w.U8(uint8(len(m.Entries)))
	for _, e := range m.Entries {
		w.U8(e.ID)
		w.Str(e.Name)
	}
	return w.Bytes()
}

func DecodePeerRoster(r *Reader) (PeerRoster, error) {
	m := PeerRoster{RegionID: r.U8()}
	n := int(r.U8())
	if n > MaxPlayersPerRegion {
		return m, errors.New("protocol: peer roster too large")
	}
	m.Entries = make([]RosterEntry, 0, n)
	for i := 0; i < n; i++ {
		m.Entries = append(m.Entries, RosterEntry{ID: r.U8(), Name: r.Str()})
	}
	return m, r.Err()
}
