package client

import (
	"bytes"
	"strings"
	"testing"

	"gridlock/internal/game"
)

func testView() *View {
	grid := make([]uint8, 48*20)
	grid[5*48+10] = 2 // some painted territory
	return &View{
		Region: "us-east", SelfID: 1, SelfName: "alice", Tick: 1234,
		GridW: 48, GridH: 20, Grid: grid,
		Players: []ViewPlayer{
			{ID: 1, Name: "alice", Pos: game.Pos{X: 3.5, Y: 4.5}, Self: true},
			{ID: 2, Name: "bob", Pos: game.Pos{X: 10.2, Y: 5.7}},
		},
		RTTMs: 42.3, JitterMs: 3.1, LossPct: 1.5,
		Prediction: true, Interp: true, InterpDelayMs: 133,
		Scores: []Score{{ID: 2, Name: "bob", Cells: 9}, {ID: 1, Name: "alice", Cells: 4}},
	}
}

func TestDrawFrame(t *testing.T) {
	var buf bytes.Buffer
	r := NewRenderer(&buf)
	r.Draw(testView())
	out := buf.String()

	for _, want := range []string{"@", "B", "us-east", "42ms", "alice", "bob 9"} {
		if !strings.Contains(out, want) {
			t.Errorf("frame missing %q", want)
		}
	}
	// 20 grid rows + 2 borders + header + 4 HUD lines.
	if lines := strings.Count(out, "\r\n"); lines < 26 {
		t.Errorf("frame has %d lines", lines)
	}
}

func TestDrawReconnectingBanner(t *testing.T) {
	var buf bytes.Buffer
	r := NewRenderer(&buf)
	v := testView()
	v.Reconnecting = true
	r.Draw(v)
	if !strings.Contains(buf.String(), "failing over") {
		t.Error("reconnect banner missing")
	}
}

func TestDrawGhostMarker(t *testing.T) {
	var buf bytes.Buffer
	r := NewRenderer(&buf)
	v := testView()
	v.Ghost = &game.Pos{X: 20, Y: 10} // far from any player
	r.Draw(v)
	if !strings.Contains(buf.String(), "\x1b[97m+") {
		t.Error("ghost marker missing")
	}
}
