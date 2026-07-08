package crdt

// Op is a single cell-paint operation, shippable between regions.
type Op struct {
	Idx   uint16
	Owner uint8
	TS    Timestamp
}

// Cell is one grid cell's replicated state.
type Cell struct {
	Owner uint8
	TS    Timestamp
}

// Grid is a last-writer-wins-per-cell CRDT. Every region server holds a full
// replica. Local paints are applied immediately (no coordination); remote
// operations merge in via MergeOp/MergeCell. Because merge keeps the cell
// with the greatest (Wall, Logical, Node) timestamp — a deterministic total
// order — all replicas converge to identical state regardless of delivery
// order, duplication, or delay.
//
// Grid is not internally synchronized: each server confines it to the tick
// loop goroutine.
type Grid struct {
	W, H  int
	cells []Cell
	clock *Clock
}

// NewGrid creates an empty grid replica using the given clock for local
// paint timestamps.
func NewGrid(w, h int, clock *Clock) *Grid {
	return &Grid{W: w, H: h, cells: make([]Cell, w*h), clock: clock}
}

// NumCells returns W*H.
func (g *Grid) NumCells() int { return len(g.cells) }

// Cell returns the cell at idx.
func (g *Grid) Cell(idx int) Cell { return g.cells[idx] }

// Owner returns the owner of the cell at (x, y).
func (g *Grid) Owner(x, y int) uint8 { return g.cells[y*g.W+x].Owner }

// PaintLocal paints a cell on behalf of a locally hosted player. It returns
// the op to replicate to peers, or ok=false when the cell already belongs to
// that owner (repainting your own cell generates no traffic).
func (g *Grid) PaintLocal(idx int, owner uint8) (Op, bool) {
	if g.cells[idx].Owner == owner {
		return Op{}, false
	}
	ts := g.clock.Tick()
	g.cells[idx] = Cell{Owner: owner, TS: ts}
	return Op{Idx: uint16(idx), Owner: owner, TS: ts}, true
}

// MergeOp folds a remote paint into the replica. It returns whether the
// visible owner changed (callers use that to forward the change to clients).
// Merging is commutative, associative, and idempotent.
func (g *Grid) MergeOp(op Op) bool {
	g.clock.Observe(op.TS)
	return g.mergeCell(int(op.Idx), Cell{Owner: op.Owner, TS: op.TS})
}

// MergeCell folds one cell of a remote replica's state (anti-entropy path).
func (g *Grid) MergeCell(idx int, remote Cell) bool {
	if remote.TS.IsZero() {
		return false // nothing ever painted there remotely
	}
	g.clock.Observe(remote.TS)
	return g.mergeCell(idx, remote)
}

func (g *Grid) mergeCell(idx int, remote Cell) bool {
	if idx < 0 || idx >= len(g.cells) {
		return false
	}
	local := &g.cells[idx]
	if !local.TS.Before(remote.TS) {
		return false // local write wins (or duplicate delivery)
	}
	changed := local.Owner != remote.Owner
	*local = remote
	return changed
}

// Owners appends every cell's owner byte to dst (for keyframe snapshots).
func (g *Grid) Owners(dst []byte) []byte {
	for i := range g.cells {
		dst = append(dst, g.cells[i].Owner)
	}
	return dst
}

// Row returns the cells of row y (for anti-entropy exchange).
func (g *Grid) Row(y int) []Cell {
	return g.cells[y*g.W : (y+1)*g.W]
}

// Scores tallies cells owned per player.
func (g *Grid) Scores() map[uint8]int {
	s := make(map[uint8]int)
	for i := range g.cells {
		if o := g.cells[i].Owner; o != 0 {
			s[o]++
		}
	}
	return s
}
