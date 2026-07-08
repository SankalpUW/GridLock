// Package game contains the pure, deterministic simulation rules.
//
// The same Step function runs on the server (authoritatively) and on the
// client (predictively). Client-side prediction only works if both sides
// compute bit-identical results for the same inputs, which is why this
// logic lives in one shared package, takes no wall-clock time, and uses a
// fixed per-tick timestep.
package game

import "gridlock/internal/protocol"

const (
	// DefaultGridW and DefaultGridH size the arena. 48x20 renders
	// comfortably in a default terminal and keeps a full-grid keyframe
	// (960 owner bytes) inside a single unfragmented UDP packet.
	DefaultGridW = 48
	DefaultGridH = 20

	// TickRate is simulation ticks per second.
	TickRate = 30

	// Speed is player movement in cells per second.
	Speed = 10.0

	// TickDelta is movement per tick, in cells. float32 to match the wire
	// format so client and server arithmetic agree exactly.
	TickDelta = float32(Speed) / float32(TickRate)
)

// Pos is a player position in cell units. The player occupies the cell
// (int(X), int(Y)).
type Pos struct {
	X, Y float32
}

// Cell returns the grid cell containing p.
func (p Pos) Cell(w, h int) (int, int) {
	x, y := int(p.X), int(p.Y)
	// Positions are clamped to [0, dim) by Step, but guard against float
	// edge cases so callers can index a grid unconditionally.
	if x < 0 {
		x = 0
	} else if x >= w {
		x = w - 1
	}
	if y < 0 {
		y = 0
	} else if y >= h {
		y = h - 1
	}
	return x, y
}

// CellIdx returns the flat grid index of p.
func (p Pos) CellIdx(w, h int) int {
	x, y := p.Cell(w, h)
	return y*w + x
}

// Step advances one player by one tick of movement with the given heading.
// It is a pure function: same inputs, same output, on every machine.
func Step(p Pos, heading uint8, gridW, gridH int) Pos {
	switch heading {
	case protocol.HeadUp:
		p.Y -= TickDelta
	case protocol.HeadDown:
		p.Y += TickDelta
	case protocol.HeadLeft:
		p.X -= TickDelta
	case protocol.HeadRight:
		p.X += TickDelta
	}
	return clamp(p, gridW, gridH)
}

func clamp(p Pos, gridW, gridH int) Pos {
	// Keep the player's center strictly inside the grid; maxCoord is the
	// largest float32 below the boundary that still floors into the last
	// cell.
	const edge = float32(0.001)
	maxX := float32(gridW) - edge
	maxY := float32(gridH) - edge
	if p.X < 0 {
		p.X = 0
	} else if p.X > maxX {
		p.X = maxX
	}
	if p.Y < 0 {
		p.Y = 0
	} else if p.Y > maxY {
		p.Y = maxY
	}
	return p
}

// SpawnPos returns a deterministic spawn location for a player slot,
// spreading players around the arena so they don't stack on join.
func SpawnPos(playerID uint8, gridW, gridH int) Pos {
	// Halton-ish scatter: walk a coprime stride around a coarse grid.
	cols, rows := 6, 4
	n := int(playerID) * 7 % (cols * rows)
	cx := n % cols
	cy := n / cols
	return Pos{
		X: (float32(cx) + 0.5) * float32(gridW) / float32(cols),
		Y: (float32(cy) + 0.5) * float32(gridH) / float32(rows),
	}
}
