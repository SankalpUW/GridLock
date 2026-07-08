package crdt

import (
	"math/rand/v2"
	"testing"
)

func TestTimestampTotalOrder(t *testing.T) {
	ts := []Timestamp{
		{Wall: 1, Logical: 0, Node: 0},
		{Wall: 1, Logical: 0, Node: 1},
		{Wall: 1, Logical: 1, Node: 0},
		{Wall: 2, Logical: 0, Node: 0},
	}
	for i := range ts {
		for j := range ts {
			switch {
			case i < j && !ts[i].Before(ts[j]):
				t.Errorf("ts[%d] should be before ts[%d]", i, j)
			case i >= j && ts[i].Before(ts[j]):
				t.Errorf("ts[%d] should not be before ts[%d]", i, j)
			}
		}
	}
}

func TestClockMonotonic(t *testing.T) {
	// A physical clock that stalls and even jumps backwards.
	seq := []uint64{100, 100, 100, 99, 98, 100, 101}
	i := 0
	clock := NewClock(1, func() uint64 {
		v := seq[i%len(seq)]
		i++
		return v
	})
	prev := clock.Tick()
	for n := 0; n < 20; n++ {
		cur := clock.Tick()
		if !prev.Before(cur) {
			t.Fatalf("clock went backwards: %+v then %+v", prev, cur)
		}
		prev = cur
	}
}

func TestClockObserveOrdersAfterRemote(t *testing.T) {
	// Local physical clock far behind the remote's.
	clock := NewClock(1, func() uint64 { return 50 })
	remote := Timestamp{Wall: 1000, Logical: 7, Node: 2}
	clock.Observe(remote)
	local := clock.Tick()
	if !remote.Before(local) {
		t.Fatalf("local event %+v not ordered after observed remote %+v", local, remote)
	}
}

// TestGridConvergence is the CRDT property test: N replicas apply random
// local paints, then ops are delivered to peers in random order, with
// duplication, interleaved with random anti-entropy state merges. All
// replicas must converge to identical state.
func TestGridConvergence(t *testing.T) {
	const (
		nReplicas = 3
		w, h      = 12, 8
		nOps      = 400
	)
	rng := rand.New(rand.NewPCG(7, 42))

	replicas := make([]*Grid, nReplicas)
	fakeMs := uint64(1000)
	for i := range replicas {
		node := uint8(i)
		// Same shared fake wall clock; ties are broken by node ID.
		replicas[i] = NewGrid(w, h, NewClock(node, func() uint64 { return fakeMs }))
	}

	var pending [][]Op // pending[i] = ops originated at replica i, not yet delivered everywhere
	pending = make([][]Op, nReplicas)

	for step := 0; step < nOps; step++ {
		if rng.IntN(4) == 0 {
			fakeMs++ // advance "physical" time occasionally
		}
		origin := rng.IntN(nReplicas)
		idx := rng.IntN(w * h)
		owner := uint8(1 + rng.IntN(6))
		if op, ok := replicas[origin].PaintLocal(idx, owner); ok {
			pending[origin] = append(pending[origin], op)
		}

		// Randomly deliver a batch of someone's ops to someone else,
		// sometimes twice (duplication), never removing them from
		// pending until later (reordering across batches).
		if rng.IntN(2) == 0 {
			from := rng.IntN(nReplicas)
			to := rng.IntN(nReplicas)
			times := 1 + rng.IntN(2)
			for k := 0; k < times; k++ {
				for _, op := range pending[from] {
					replicas[to].MergeOp(op)
				}
			}
		}
	}

	// Final anti-entropy: full state exchange in both directions until quiescent.
	for round := 0; round < nReplicas; round++ {
		for a := 0; a < nReplicas; a++ {
			for b := 0; b < nReplicas; b++ {
				if a == b {
					continue
				}
				for y := 0; y < h; y++ {
					row := replicas[a].Row(y)
					for x, cell := range row {
						replicas[b].MergeCell(y*w+x, cell)
					}
				}
			}
		}
	}

	base := replicas[0]
	for i := 1; i < nReplicas; i++ {
		for idx := 0; idx < w*h; idx++ {
			if replicas[i].Cell(idx) != base.Cell(idx) {
				t.Fatalf("replica %d diverged at cell %d: %+v vs %+v",
					i, idx, replicas[i].Cell(idx), base.Cell(idx))
			}
		}
	}
}

func TestMergeIdempotentAndCommutative(t *testing.T) {
	mk := func() *Grid {
		return NewGrid(4, 4, NewClock(0, func() uint64 { return 1 }))
	}
	opA := Op{Idx: 5, Owner: 1, TS: Timestamp{Wall: 10, Logical: 0, Node: 1}}
	opB := Op{Idx: 5, Owner: 2, TS: Timestamp{Wall: 10, Logical: 0, Node: 2}}

	g1 := mk()
	g1.MergeOp(opA)
	g1.MergeOp(opB)
	g1.MergeOp(opA) // late duplicate must not regress

	g2 := mk()
	g2.MergeOp(opB)
	g2.MergeOp(opA)

	if g1.Cell(5) != g2.Cell(5) {
		t.Fatalf("order-dependent merge: %+v vs %+v", g1.Cell(5), g2.Cell(5))
	}
	if g1.Cell(5).Owner != 2 {
		t.Fatalf("tie must break by node id: owner = %d, want 2", g1.Cell(5).Owner)
	}
}

func TestPaintLocalSkipsOwnCell(t *testing.T) {
	g := NewGrid(4, 4, NewClock(0, func() uint64 { return 1 }))
	if _, ok := g.PaintLocal(3, 9); !ok {
		t.Fatal("first paint should produce an op")
	}
	if _, ok := g.PaintLocal(3, 9); ok {
		t.Fatal("repainting own cell should not produce an op")
	}
	if _, ok := g.PaintLocal(3, 4); !ok {
		t.Fatal("stealing a cell should produce an op")
	}
}
