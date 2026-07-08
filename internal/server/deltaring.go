package server

import "gridlock/internal/protocol"

// deltaRing is the server's memory of recent grid changes, used for
// per-client snapshot delta compression.
//
// Every cell change (local paint or CRDT merge from a peer) is recorded with
// the tick it happened on. Each client acks the newest snapshot tick it has
// applied; its next snapshot carries only changes after that ack. Duplicate
// delivery is harmless (setting an owner is idempotent) so no per-client
// reliability state is needed. If a client's ack has fallen out of the ring
// — it just joined, or lagged for many seconds — it gets a full keyframe.
type deltaRing struct {
	entries []deltaEntry
	head    int // next write position
	size    int
	// floorTick is the newest tick evicted from the ring: acks older than
	// this can no longer be served incrementally.
	floorTick uint32
}

type deltaEntry struct {
	tick  uint32
	idx   uint16
	owner uint8
}

// newDeltaRing sizes the ring. 8192 entries is ~9 seconds of history at the
// worst-case paint rate (every player painting a new cell every tick).
func newDeltaRing(capacity int) *deltaRing {
	return &deltaRing{entries: make([]deltaEntry, capacity)}
}

func (d *deltaRing) record(tick uint32, idx uint16, owner uint8) {
	if d.size == len(d.entries) {
		d.floorTick = d.entries[d.head].tick // evicting the oldest entry
	} else {
		d.size++
	}
	d.entries[d.head] = deltaEntry{tick: tick, idx: idx, owner: owner}
	d.head = (d.head + 1) % len(d.entries)
}

// since collects the changes after ackTick in chronological order. It
// returns needKeyframe=true when incremental catch-up is impossible or
// would be larger than a keyframe.
func (d *deltaRing) since(ackTick uint32) (deltas []protocol.CellDelta, needKeyframe bool) {
	if ackTick < d.floorTick {
		return nil, true
	}
	oldest := (d.head - d.size + len(d.entries)) % len(d.entries)
	for i := 0; i < d.size; i++ {
		e := d.entries[(oldest+i)%len(d.entries)]
		if e.tick <= ackTick {
			continue
		}
		deltas = append(deltas, protocol.CellDelta{Idx: e.idx, Owner: e.owner})
		if len(deltas) > protocol.MaxSnapshotDeltas {
			return nil, true
		}
	}
	return deltas, false
}
