package client

import (
	"sort"

	"gridlock/internal/game"
	"gridlock/internal/protocol"
)

// View is the render-ready projection of engine state. The engine builds it
// once per frame; renderers (terminal, tests) consume it without touching
// engine internals.
type View struct {
	Reconnecting bool
	Region       string
	SelfID       uint8
	SelfName     string
	Tick         uint32

	GridW, GridH int
	Grid         []uint8

	Players []ViewPlayer
	Ghost   *game.Pos // authoritative self position, when the ghost overlay is on

	RTTMs, JitterMs, LossPct float64
	Corrections              uint64
	MaxCorrection            float64
	Prediction, Interp       bool
	InterpDelayMs            int
	Scores                   []Score
	Roster                   map[uint8]string
}

type ViewPlayer struct {
	ID   uint8
	Name string
	Pos  game.Pos
	Self bool
}

type Score struct {
	ID    uint8
	Name  string
	Cells int
}

// interpTicks is how far behind the receive edge remote players are
// rendered: one snapshot interval (so there is always a pair of snapshots
// to interpolate between) plus configured jitter headroom.
func (e *Engine) interpTicks() float64 {
	extra := e.cfg.InterpExtraMs
	if extra <= 0 {
		extra = 100
	}
	tickMs := 1000.0 / float64(e.welcome.TickRate)
	return float64(e.welcome.SnapEvery) + float64(extra)/tickMs
}

func (e *Engine) view() *View {
	v := &View{
		Region:        e.region,
		SelfID:        e.welcome.PlayerID,
		SelfName:      e.cfg.Name,
		Tick:          e.latestTick,
		GridW:         int(e.welcome.GridW),
		GridH:         int(e.welcome.GridH),
		Grid:          e.grid,
		RTTMs:         e.rttMs,
		JitterMs:      e.rttJitMs,
		LossPct:       e.lossPct,
		Corrections:   e.corrections,
		MaxCorrection: e.maxCorrection,
		Prediction:    e.prediction,
		Interp:        e.interp,
		Roster:        e.roster,
	}
	tickMs := 1000.0 / float64(e.welcome.TickRate)
	v.InterpDelayMs = int(e.interpTicks() * tickMs)
	v.Players = e.samplePlayers()
	if e.ghost && e.spawned {
		g := e.authPos
		v.Ghost = &g
	}
	v.Scores = e.scores()
	return v
}

// samplePlayers positions every player for rendering. Self comes from
// prediction; remote players are sampled from the snapshot buffer at
// renderTick — a point far enough in the past that we almost always hold
// snapshots on both sides of it, so remote motion is a smooth interpolation
// instead of a teleport every snapshot.
func (e *Engine) samplePlayers() []ViewPlayer {
	if len(e.snaps) == 0 {
		return nil
	}
	newest := &e.snaps[len(e.snaps)-1].snap

	var out []ViewPlayer
	appendPlayer := func(id uint8, pos game.Pos, self bool) {
		name := e.roster[id]
		out = append(out, ViewPlayer{ID: id, Name: name, Pos: pos, Self: self})
	}

	// Self: predicted position (reconcile keeps it honest).
	if e.spawned {
		appendPlayer(e.welcome.PlayerID, e.predPos, true)
	}

	if !e.interp {
		// Interpolation off: raw newest state. Remote players teleport
		// between snapshots — this is the "before" half of the demo.
		for _, p := range newest.Players {
			if p.ID != e.welcome.PlayerID {
				appendPlayer(p.ID, game.Pos{X: p.X, Y: p.Y}, false)
			}
		}
		return out
	}

	renderTick := e.estTick - e.interpTicks()
	// Locate the snapshots bracketing renderTick.
	hi := sort.Search(len(e.snaps), func(i int) bool {
		return float64(e.snaps[i].snap.Tick) > renderTick
	})
	var s1, s2 *protocol.Snapshot
	switch {
	case hi == 0: // renderTick before everything buffered: clamp to oldest
		s1, s2 = &e.snaps[0].snap, &e.snaps[0].snap
	case hi == len(e.snaps): // buffer starved: clamp to newest
		s1, s2 = newest, newest
	default:
		s1, s2 = &e.snaps[hi-1].snap, &e.snaps[hi].snap
	}
	alpha := 0.0
	if s2.Tick > s1.Tick {
		alpha = (renderTick - float64(s1.Tick)) / float64(s2.Tick-s1.Tick)
		if alpha < 0 {
			alpha = 0
		} else if alpha > 1 {
			alpha = 1
		}
	}

	pos1 := make(map[uint8]game.Pos, len(s1.Players))
	for _, p := range s1.Players {
		pos1[p.ID] = game.Pos{X: p.X, Y: p.Y}
	}
	for _, p := range s2.Players {
		if p.ID == e.welcome.PlayerID {
			continue
		}
		p2 := game.Pos{X: p.X, Y: p.Y}
		if p1, ok := pos1[p.ID]; ok {
			a := float32(alpha)
			appendPlayer(p.ID, game.Pos{
				X: p1.X + (p2.X-p1.X)*a,
				Y: p1.Y + (p2.Y-p1.Y)*a,
			}, false)
		} else {
			appendPlayer(p.ID, p2, false) // just joined; no older sample
		}
	}
	return out
}

func (e *Engine) scores() []Score {
	tally := make(map[uint8]int)
	for _, owner := range e.grid {
		if owner != 0 {
			tally[owner]++
		}
	}
	out := make([]Score, 0, len(tally))
	for id, cells := range tally {
		out = append(out, Score{ID: id, Name: e.roster[id], Cells: cells})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Cells != out[j].Cells {
			return out[i].Cells > out[j].Cells
		}
		return out[i].ID < out[j].ID
	})
	return out
}
