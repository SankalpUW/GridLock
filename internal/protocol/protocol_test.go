package protocol

import (
	"bytes"
	"reflect"
	"testing"

	"gridlock/internal/crdt"
)

func roundtrip(t *testing.T, pkt []byte, wantType byte) *Reader {
	t.Helper()
	r, typ, err := NewReader(pkt)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	if typ != wantType {
		t.Fatalf("type = %#x, want %#x", typ, wantType)
	}
	return r
}

func TestHeaderValidation(t *testing.T) {
	if _, _, err := NewReader([]byte{'G'}); err != ErrShortPacket {
		t.Errorf("short packet: %v", err)
	}
	if _, _, err := NewReader([]byte{'X', Version, PktPing, 0}); err != ErrBadMagic {
		t.Errorf("bad magic: %v", err)
	}
	if _, _, err := NewReader([]byte{Magic, 99, PktPing, 0}); err != ErrBadVersion {
		t.Errorf("bad version: %v", err)
	}
}

func TestHelloRoundtrip(t *testing.T) {
	pkt, err := Hello{Name: "alice"}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeHello(roundtrip(t, pkt, PktHello))
	if err != nil || got.Name != "alice" {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestNameTooLong(t *testing.T) {
	if _, err := (Hello{Name: "averyveryverylongname"}).Encode(); err == nil {
		t.Fatal("expected error for oversized name")
	}
}

func TestWelcomeRoundtrip(t *testing.T) {
	in := Welcome{PlayerID: 31, RegionID: 1, RegionName: "eu-west", GridW: 48, GridH: 20, TickRate: 30, SnapEvery: 2}
	pkt, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeWelcome(roundtrip(t, pkt, PktWelcome))
	if err != nil || got != in {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestInputBatchRoundtrip(t *testing.T) {
	in := InputBatch{
		AckTick: 4242,
		Steps: []InputStep{
			{Seq: 100, Heading: HeadUp},
			{Seq: 101, Heading: HeadUp},
			{Seq: 102, Heading: HeadRight},
		},
	}
	pkt, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeInputBatch(roundtrip(t, pkt, PktInput))
	if err != nil || !reflect.DeepEqual(got, in) {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestInputBatchRejectsBadHeading(t *testing.T) {
	w := NewWriter(PktInput)
	w.U32(0)
	w.U32(1)
	w.U8(1)
	w.U8(200) // invalid heading
	pkt, _ := w.Bytes()
	if _, err := DecodeInputBatch(roundtrip(t, pkt, PktInput)); err == nil {
		t.Fatal("expected heading validation error")
	}
}

func TestSnapshotDeltaRoundtrip(t *testing.T) {
	in := Snapshot{
		Tick:         999,
		LastInputSeq: 55,
		Players: []PlayerState{
			{ID: 1, X: 3.25, Y: 17.5, Heading: HeadLeft},
			{ID: 61, X: 0, Y: 0, Heading: HeadStop},
		},
		Deltas: []CellDelta{{Idx: 10, Owner: 1}, {Idx: 900, Owner: 61}},
	}
	pkt, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSnapshot(roundtrip(t, pkt, PktSnapshot))
	if err != nil || !reflect.DeepEqual(got, in) {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestSnapshotKeyframeRoundtrip(t *testing.T) {
	owners := make([]byte, 960)
	owners[0], owners[959] = 1, 31
	in := Snapshot{
		Tick:       1,
		Flags:      SnapKeyframe,
		Players:    []PlayerState{{ID: 1, X: 1, Y: 1}},
		GridOwners: owners,
	}
	pkt, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if len(pkt) > MaxPacketLen {
		t.Fatalf("keyframe packet %d bytes exceeds budget", len(pkt))
	}
	got, err := DecodeSnapshot(roundtrip(t, pkt, PktSnapshot))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.GridOwners, owners) {
		t.Fatal("grid owners mismatch")
	}
}

func TestSnapshotTruncatedFails(t *testing.T) {
	in := Snapshot{Tick: 1, Players: []PlayerState{{ID: 1}}, Deltas: []CellDelta{{Idx: 5, Owner: 2}}}
	pkt, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	for cut := HeaderLen; cut < len(pkt); cut++ {
		r, _, err := NewReader(pkt[:cut])
		if err != nil {
			continue
		}
		if _, err := DecodeSnapshot(r); err == nil {
			t.Fatalf("truncation at %d bytes decoded without error", cut)
		}
	}
}

func TestPeerOpsRoundtrip(t *testing.T) {
	in := PeerOps{
		RegionID: 2,
		Ops: []crdt.Op{
			{Idx: 7, Owner: 65, TS: crdt.Timestamp{Wall: 1700000000000, Logical: 3, Node: 2}},
		},
	}
	pkt, err := in.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePeerOps(roundtrip(t, pkt, PktPeerOps))
	if err != nil || !reflect.DeepEqual(got, in) {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestPeerStateFitsBudget(t *testing.T) {
	cells := make([]crdt.Cell, MaxPeerStateCells)
	for i := range cells {
		cells[i] = crdt.Cell{Owner: 5, TS: crdt.Timestamp{Wall: 1, Logical: 2, Node: 3}}
	}
	pkt, err := PeerState{RegionID: 1, StartIdx: 0, Cells: cells}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if len(pkt) > MaxPacketLen {
		t.Fatalf("max peer state packet is %d bytes", len(pkt))
	}
	got, err := DecodePeerState(roundtrip(t, pkt, PktPeerState))
	if err != nil || len(got.Cells) != len(cells) {
		t.Fatalf("decoded %d cells, err %v", len(got.Cells), err)
	}
}

func TestPlayerIDMapping(t *testing.T) {
	for region := uint8(0); region < MaxRegions; region++ {
		for slot := uint8(1); slot <= MaxPlayersPerRegion; slot++ {
			id := PlayerID(region, slot)
			if id == 0 {
				t.Fatalf("player id 0 allocated for region %d slot %d", region, slot)
			}
			if RegionOf(id) != region {
				t.Fatalf("RegionOf(%d) = %d, want %d", id, RegionOf(id), region)
			}
		}
	}
}
