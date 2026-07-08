package game

import (
	"testing"

	"gridlock/internal/protocol"
)

func TestStepDeterministic(t *testing.T) {
	// The exact same input sequence must produce bit-identical positions —
	// this is the contract client-side prediction depends on.
	inputs := []uint8{
		protocol.HeadRight, protocol.HeadRight, protocol.HeadDown,
		protocol.HeadStop, protocol.HeadLeft, protocol.HeadUp,
	}
	run := func() Pos {
		p := SpawnPos(1, DefaultGridW, DefaultGridH)
		for i := 0; i < 200; i++ {
			p = Step(p, inputs[i%len(inputs)], DefaultGridW, DefaultGridH)
		}
		return p
	}
	a, b := run(), run()
	if a != b {
		t.Fatalf("non-deterministic step: %+v vs %+v", a, b)
	}
}

func TestStepClampsToGrid(t *testing.T) {
	p := Pos{X: 0.1, Y: 0.1}
	for i := 0; i < 1000; i++ {
		p = Step(p, protocol.HeadUp, DefaultGridW, DefaultGridH)
	}
	if p.Y < 0 {
		t.Fatalf("escaped top edge: %+v", p)
	}
	for i := 0; i < 10000; i++ {
		p = Step(p, protocol.HeadRight, DefaultGridW, DefaultGridH)
	}
	x, y := p.Cell(DefaultGridW, DefaultGridH)
	if x != DefaultGridW-1 || y != 0 {
		t.Fatalf("corner cell = (%d,%d), want (%d,0)", x, y, DefaultGridW-1)
	}
	if idx := p.CellIdx(DefaultGridW, DefaultGridH); idx != DefaultGridW-1 {
		t.Fatalf("corner idx = %d", idx)
	}
}

func TestSpawnPositionsInsideGridAndSpread(t *testing.T) {
	seen := make(map[int]bool)
	for slot := uint8(1); slot <= 8; slot++ {
		p := SpawnPos(protocol.PlayerID(0, slot), DefaultGridW, DefaultGridH)
		if p.X < 0 || p.Y < 0 || p.X >= DefaultGridW || p.Y >= DefaultGridH {
			t.Fatalf("spawn outside grid: %+v", p)
		}
		seen[p.CellIdx(DefaultGridW, DefaultGridH)] = true
	}
	if len(seen) < 6 {
		t.Fatalf("spawns too clustered: %d distinct cells for 8 players", len(seen))
	}
}
