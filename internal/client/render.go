package client

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// Renderer draws Views as ANSI frames. It repaints in place (cursor home +
// erase-to-end-of-line) rather than clearing the screen, so there is no
// flicker even over slow terminals. ASCII-only: no fonts or codepage tricks
// required, colors are standard 16-color SGR.
type Renderer struct {
	out *bufio.Writer
}

func NewRenderer(w io.Writer) *Renderer {
	return &Renderer{out: bufio.NewWriterSize(w, 32*1024)}
}

// Twelve visually distinct colors; a player's color follows from their ID,
// so it is identical on every client without coordination.
var palette = [12]int{36, 33, 35, 32, 34, 31, 96, 93, 95, 92, 94, 91}

func fg(id uint8) string { return fmt.Sprintf("\x1b[%dm", palette[int(id)%len(palette)]) }
func bg(id uint8) string { return fmt.Sprintf("\x1b[%dm", palette[int(id)%len(palette)]+10) }

const reset = "\x1b[0m"

// Setup enters the alternate screen and hides the cursor.
func (r *Renderer) Setup() {
	fmt.Fprint(r.out, "\x1b[?1049h\x1b[?25l\x1b[2J")
	r.out.Flush()
}

// Teardown restores the terminal.
func (r *Renderer) Teardown() {
	fmt.Fprint(r.out, reset+"\x1b[?25h\x1b[?1049l")
	r.out.Flush()
}

func onOff(b bool) string {
	if b {
		return "\x1b[92mON \x1b[0m"
	}
	return "\x1b[91mOFF\x1b[0m"
}

// Draw renders one frame.
func (r *Renderer) Draw(v *View) {
	w := r.out
	fmt.Fprint(w, "\x1b[H")
	line := func(format string, args ...any) {
		fmt.Fprintf(w, format, args...)
		fmt.Fprint(w, "\x1b[K\r\n")
	}

	if v.Reconnecting {
		line("")
		line("  \x1b[93mregion %s went silent — failing over via gateway...\x1b[0m", v.Region)
		fmt.Fprint(w, "\x1b[J")
		w.Flush()
		return
	}

	line(" \x1b[1mGRIDLOCK\x1b[0m  region \x1b[1m%s\x1b[0m  tick %d", v.Region, v.Tick)

	// Composite players onto the grid: cell index -> player.
	type occupant struct {
		id   uint8
		self bool
		name string
	}
	occ := make(map[int]occupant, len(v.Players))
	for _, p := range v.Players {
		idx := p.Pos.CellIdx(v.GridW, v.GridH)
		// Self wins the cell if two players overlap.
		if cur, taken := occ[idx]; !taken || (!cur.self && p.Self) {
			occ[idx] = occupant{id: p.ID, self: p.Self, name: p.Name}
		}
	}

	// The ghost marks the *authoritative* self position; the gap between
	// '+' and '@' is the misprediction window your prediction is hiding.
	ghostIdx := -1
	if v.Ghost != nil {
		ghostIdx = v.Ghost.CellIdx(v.GridW, v.GridH)
	}

	line(" +%s+", strings.Repeat("-", v.GridW))
	for y := 0; y < v.GridH; y++ {
		fmt.Fprint(w, " |")
		for x := 0; x < v.GridW; x++ {
			idx := y*v.GridW + x
			if _, taken := occ[idx]; idx == ghostIdx && !taken {
				fmt.Fprintf(w, "\x1b[97m+%s", reset)
				continue
			}
			if o, ok := occ[idx]; ok {
				ch := byte('#')
				if o.self {
					ch = '@'
				} else if o.name != "" {
					ch = o.name[0] &^ 0x20 // uppercase initial
				}
				// Player glyph over their (or the cell owner's) color.
				cell := ""
				if len(v.Grid) > idx && v.Grid[idx] != 0 {
					cell = bg(v.Grid[idx])
				}
				fmt.Fprintf(w, "%s\x1b[1m%s%c%s", cell, fg(o.id), ch, reset)
				continue
			}
			if len(v.Grid) > idx && v.Grid[idx] != 0 {
				fmt.Fprintf(w, "%s %s", bg(v.Grid[idx]), reset)
				continue
			}
			fmt.Fprint(w, ".")
		}
		fmt.Fprint(w, "|\x1b[K\r\n")
	}
	line(" +%s+", strings.Repeat("-", v.GridW))

	line(" you %s%s(@)%s  ping %s±%.0f  loss %.1f%%  corrections %d (max %.2f)",
		fg(v.SelfID), v.SelfName, reset, fmtMs(v.RTTMs), v.JitterMs, v.LossPct,
		v.Corrections, v.MaxCorrection)
	line(" [p]rediction %s  [i]nterp %s (%dms)  [g]host %s",
		onOff(v.Prediction), onOff(v.Interp), v.InterpDelayMs, onOff(v.Ghost != nil))

	var sb strings.Builder
	for i, s := range v.Scores {
		if i == 5 {
			break
		}
		name := s.Name
		if name == "" {
			name = fmt.Sprintf("id%d", s.ID)
		}
		fmt.Fprintf(&sb, "  %s%s %d%s", fg(s.ID), name, s.Cells, reset)
	}
	line(" score%s", sb.String())
	line(" \x1b[90mwasd move · space stop · q quit\x1b[0m")
	fmt.Fprint(w, "\x1b[J")
	w.Flush()
}

func fmtMs(ms float64) string {
	if ms <= 0 {
		return "--"
	}
	return fmt.Sprintf("%.0fms", ms)
}
