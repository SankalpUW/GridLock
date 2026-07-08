// Package crdt implements the conflict-resolution layer: hybrid logical
// clocks (HLC) and a last-writer-wins grid replicated across region servers.
//
// Design: player movement is server-authoritative *per region* (classic
// netcode), but painted territory is a CRDT replicated across *all* regions.
// Each region accepts paints locally with zero cross-region latency; regions
// exchange operations asynchronously and provably converge to the same map.
package crdt

import "sync"

// Timestamp is a hybrid logical clock reading. Ordering is (Wall, Logical,
// Node); the node ID breaks ties so two distinct events are never equal,
// which makes last-writer-wins deterministic on every replica.
type Timestamp struct {
	Wall    uint64 // physical milliseconds since Unix epoch
	Logical uint16 // steps within one wall millisecond
	Node    uint8  // region ID that produced the event
}

// Before reports whether t is ordered strictly before o.
func (t Timestamp) Before(o Timestamp) bool {
	if t.Wall != o.Wall {
		return t.Wall < o.Wall
	}
	if t.Logical != o.Logical {
		return t.Logical < o.Logical
	}
	return t.Node < o.Node
}

// IsZero reports whether t is the zero timestamp (an unpainted cell).
func (t Timestamp) IsZero() bool {
	return t.Wall == 0 && t.Logical == 0 && t.Node == 0
}

// Clock is a hybrid logical clock (Kulkarni et al., 2014). It guarantees
// that timestamps are monotonically increasing on one node and never drift
// far from physical time, even when a peer's physical clock runs ahead.
type Clock struct {
	mu      sync.Mutex
	node    uint8
	nowMs   func() uint64
	wall    uint64
	logical uint16
}

// NewClock creates a clock for the given node. nowMs supplies physical time
// in Unix milliseconds (injected so tests are deterministic).
func NewClock(node uint8, nowMs func() uint64) *Clock {
	return &Clock{node: node, nowMs: nowMs}
}

// Tick produces a timestamp for a local event, strictly greater than every
// timestamp this clock has produced or observed.
func (c *Clock) Tick() Timestamp {
	c.mu.Lock()
	defer c.mu.Unlock()
	phys := c.nowMs()
	if phys > c.wall {
		c.wall = phys
		c.logical = 0
	} else {
		c.advanceLogicalLocked()
	}
	return Timestamp{Wall: c.wall, Logical: c.logical, Node: c.node}
}

// Observe folds a remote timestamp into the clock so subsequent local events
// are ordered after everything this node has seen.
func (c *Clock) Observe(remote Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	phys := c.nowMs()
	switch {
	case phys > c.wall && phys > remote.Wall:
		c.wall = phys
		c.logical = 0
	case remote.Wall > c.wall:
		c.wall = remote.Wall
		c.logical = remote.Logical
		c.advanceLogicalLocked()
	case c.wall > remote.Wall:
		c.advanceLogicalLocked()
	default: // equal walls
		if remote.Logical > c.logical {
			c.logical = remote.Logical
		}
		c.advanceLogicalLocked()
	}
}

// advanceLogicalLocked increments the logical counter, spilling into the
// wall component on (astronomically unlikely) overflow.
func (c *Clock) advanceLogicalLocked() {
	if c.logical == ^uint16(0) {
		c.wall++
		c.logical = 0
		return
	}
	c.logical++
}
