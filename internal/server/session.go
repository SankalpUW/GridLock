package server

import (
	"net"
	"time"

	"gridlock/internal/game"
)

// session is one connected player's server-side state. Sessions are owned
// exclusively by the tick-loop goroutine.
type session struct {
	id   uint8 // globally unique player ID
	slot uint8 // local slot, 1..MaxPlayersPerRegion
	name string
	addr *net.UDPAddr
	key  string // addr.String(), the map key

	pos     game.Pos
	heading uint8

	// lastApplied is the newest input sequence consumed by the simulation;
	// it is echoed in snapshots so the client knows which predicted inputs
	// to replay on top of the authoritative position.
	lastApplied uint32
	// future holds inputs received but not yet consumed (at most one input
	// is consumed per tick, so a burst after packet loss queues briefly).
	future map[uint32]uint8

	ackTick   uint32 // newest snapshot tick the client confirmed applying
	lastHeard time.Time
}

// maxFutureInputs bounds the queue of unconsumed inputs. If a client's
// clock runs faster than the server's, its inputs accumulate; past this
// bound the server skips ahead (reconciliation on the client absorbs the
// correction).
const maxFutureInputs = 8

// bufferInput stores one input step if it is new.
func (s *session) bufferInput(seq uint32, heading uint8) {
	if seq <= s.lastApplied {
		return // already consumed (redundant resend or reordered duplicate)
	}
	if _, ok := s.future[seq]; ok {
		return
	}
	s.future[seq] = heading
}

// consumeInputs applies buffered input commands for this tick.
//
// Movement is driven by *consumed inputs*, not by server ticks: apply is
// called once per input, and each call moves the player by exactly one
// step. This is what keeps client-side prediction exact — the client
// simulates one step per input it sends, so after the server has applied
// input N, both sides have stepped the same number of times with the same
// headings, no matter how the inputs were delayed or batched in flight.
// (A player whose packets stop arriving freezes in place on the server —
// the same behavior real multiplayer games exhibit for a lagging player.)
//
// Normally exactly one input is waiting. After a jitter burst two are
// consumed per tick until the backlog drains; past maxFutureInputs the
// server skips ahead instead (client reconciliation absorbs the jump).
func (s *session) consumeInputs(apply func(heading uint8)) {
	if len(s.future) == 0 {
		return
	}
	if len(s.future) > maxFutureInputs {
		max := s.lastApplied
		for seq := range s.future {
			if seq > max {
				max = seq
			}
		}
		target := max - maxFutureInputs
		for seq := range s.future {
			if seq <= target {
				delete(s.future, seq)
			}
		}
		if target > s.lastApplied {
			s.lastApplied = target
		}
	}
	steps := 1
	if len(s.future) >= 3 {
		steps = 2 // drain backlog gradually
	}
	for i := 0; i < steps; i++ {
		// Consume the smallest buffered seq. Gaps (inputs lost beyond
		// the redundancy window) are jumped over rather than waited
		// for: the world never stalls on one client's packet loss.
		next, found := uint32(0), false
		for seq := range s.future {
			if !found || seq < next {
				next, found = seq, true
			}
		}
		if !found {
			return
		}
		s.heading = s.future[next]
		s.lastApplied = next
		delete(s.future, next)
		apply(s.heading)
	}
}
