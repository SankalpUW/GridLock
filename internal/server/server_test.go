package server

import (
	"testing"

	"gridlock/internal/protocol"
)

func TestDeltaRingBasics(t *testing.T) {
	r := newDeltaRing(8)
	r.record(1, 10, 1)
	r.record(2, 11, 1)
	r.record(3, 12, 2)

	deltas, keyframe := r.since(1)
	if keyframe || len(deltas) != 2 {
		t.Fatalf("since(1): keyframe=%v deltas=%v", keyframe, deltas)
	}
	if deltas[0].Idx != 11 || deltas[1].Idx != 12 {
		t.Fatalf("wrong deltas: %v", deltas)
	}
	deltas, keyframe = r.since(3)
	if keyframe || len(deltas) != 0 {
		t.Fatalf("since(3) should be empty: keyframe=%v deltas=%v", keyframe, deltas)
	}
}

func TestDeltaRingEvictionForcesKeyframe(t *testing.T) {
	r := newDeltaRing(4)
	for tick := uint32(1); tick <= 10; tick++ {
		r.record(tick, uint16(tick), 1)
	}
	// Entries for ticks 1..6 were evicted; an ack of 5 cannot be served.
	if _, keyframe := r.since(5); !keyframe {
		t.Fatal("expected keyframe after eviction")
	}
	// An ack of 6 (the newest evicted tick) can be served: 7..10 remain.
	deltas, keyframe := r.since(6)
	if keyframe || len(deltas) != 4 {
		t.Fatalf("since(6): keyframe=%v deltas=%d", keyframe, len(deltas))
	}
}

func TestDeltaRingTooManyDeltasForcesKeyframe(t *testing.T) {
	r := newDeltaRing(protocol.MaxSnapshotDeltas * 2)
	for i := 0; i < protocol.MaxSnapshotDeltas+10; i++ {
		r.record(uint32(i+1), uint16(i), 1)
	}
	if _, keyframe := r.since(0); !keyframe {
		t.Fatal("expected keyframe when deltas exceed packet budget")
	}
}

func consumeCounting(s *session) (steps int) {
	s.consumeInputs(func(uint8) { steps++ })
	return steps
}

func TestSessionConsumesInputsInOrder(t *testing.T) {
	s := &session{future: make(map[uint32]uint8)}
	s.bufferInput(2, protocol.HeadDown)
	s.bufferInput(1, protocol.HeadUp)
	s.bufferInput(1, protocol.HeadRight) // duplicate seq: first buffered wins

	// Two buffered inputs (< backlog threshold): one consumed per tick.
	if n := consumeCounting(s); n != 1 || s.heading != protocol.HeadUp || s.lastApplied != 1 {
		t.Fatalf("first consume: steps=%d heading=%d lastApplied=%d", n, s.heading, s.lastApplied)
	}
	if n := consumeCounting(s); n != 1 || s.heading != protocol.HeadDown || s.lastApplied != 2 {
		t.Fatalf("second consume: steps=%d heading=%d lastApplied=%d", n, s.heading, s.lastApplied)
	}
	// No input this tick: no movement step, lastApplied does not advance.
	if n := consumeCounting(s); n != 0 || s.lastApplied != 2 {
		t.Fatalf("idle consume: steps=%d lastApplied=%d", n, s.lastApplied)
	}
}

func TestSessionDrainsBacklogAtTwoPerTick(t *testing.T) {
	s := &session{future: make(map[uint32]uint8)}
	for seq := uint32(1); seq <= 4; seq++ {
		s.bufferInput(seq, protocol.HeadRight)
	}
	if n := consumeCounting(s); n != 2 || s.lastApplied != 2 {
		t.Fatalf("backlog drain: steps=%d lastApplied=%d", n, s.lastApplied)
	}
}

func TestSessionSkipsGapsAndIgnoresStale(t *testing.T) {
	s := &session{future: make(map[uint32]uint8)}
	s.bufferInput(1, protocol.HeadUp)
	consumeCounting(s)
	s.bufferInput(1, protocol.HeadDown) // stale: already applied
	if len(s.future) != 0 {
		t.Fatal("stale input was buffered")
	}
	// Seqs 2..4 lost beyond the redundancy window; 5 arrives.
	s.bufferInput(5, protocol.HeadLeft)
	consumeCounting(s)
	if s.heading != protocol.HeadLeft || s.lastApplied != 5 {
		t.Fatalf("gap skip: heading=%d lastApplied=%d", s.heading, s.lastApplied)
	}
}

func TestSessionBoundsBacklog(t *testing.T) {
	s := &session{future: make(map[uint32]uint8)}
	for seq := uint32(1); seq <= 50; seq++ {
		s.bufferInput(seq, protocol.HeadRight)
	}
	consumeCounting(s)
	if len(s.future) > maxFutureInputs {
		t.Fatalf("backlog not bounded: %d queued", len(s.future))
	}
	if s.lastApplied < 50-uint32(maxFutureInputs) {
		t.Fatalf("did not skip ahead: lastApplied=%d", s.lastApplied)
	}
}
