// Package client implements the gridlock client engine: connection
// management, clock/tick synchronization, client-side prediction with
// rewind-and-replay reconciliation, and snapshot interpolation. The engine
// is deliberately free of terminal I/O (see render.go / keys.go) so its
// netcode is unit-testable.
package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"sort"
	"time"

	"gridlock/internal/game"
	"gridlock/internal/netsim"
	"gridlock/internal/protocol"
)

// Config configures an engine.
type Config struct {
	ServerAddr string // used directly when Reselect is nil
	Name       string

	Prediction bool
	Interp     bool
	// InterpExtraMs is buffered on top of one snapshot interval; it is the
	// jitter headroom of the interpolation buffer.
	InterpExtraMs int

	// Local network impairment applied to this client's own socket (both
	// directions) — lets a demo start a client with, say, 250ms RTT
	// without touching the server.
	Local netsim.Rule

	// Reselect picks a server (via the gateway), excluding a known-dead
	// region name. When set, it is called on start and again on failover.
	Reselect func(exclude string) (regionName, addr string, err error)

	// Headless disables rendering (bots, tests).
	Headless bool

	// Renderer draws frames when not headless. Injected so tests can
	// capture frames.
	Renderer func(*View)
}

// timedSnap is a received snapshot annotated with arrival time.
type timedSnap struct {
	snap protocol.Snapshot
}

// Engine is a single client. Run drives everything on one goroutine;
// network receive and keyboard goroutines only feed channels.
type Engine struct {
	cfg  Config
	conn *net.UDPConn
	cond *netsim.Conditioner
	srv  *net.UDPAddr

	rx   chan []byte
	Keys chan byte // keyboard (or bot AI) input

	// Join state.
	joined  bool
	welcome protocol.Welcome
	region  string

	// Input + prediction.
	seq      uint32
	heading  uint8
	pending  []protocol.InputStep
	predPos  game.Pos
	predHist map[uint32]game.Pos
	authPos  game.Pos // newest authoritative self position (ghost display)
	spawned  bool

	// Snapshot interpolation.
	snaps      []timedSnap // sorted by tick, deduped
	estTick    float64     // estimated receive-edge tick (self-clocking)
	latestTick uint32
	lastRecv   time.Time

	// Replicated world.
	grid     []uint8
	gridTick uint32
	roster   map[uint8]string

	// Stats.
	rttMs, rttJitMs float64
	corrections     uint64
	maxCorrection   float64
	snapsReceived   uint64
	lossPct         float64
	lossWindowStart uint32
	lossWindowRecv  int

	// Runtime toggles.
	prediction, interp, ghost bool
}

// NewEngine creates an engine; call Run.
func NewEngine(cfg Config) *Engine {
	return &Engine{
		cfg:        cfg,
		rx:         make(chan []byte, 512),
		Keys:       make(chan byte, 64),
		predHist:   make(map[uint32]game.Pos),
		roster:     make(map[uint8]string),
		prediction: cfg.Prediction,
		interp:     cfg.Interp,
	}
}

var errQuit = errors.New("quit requested")

// Run connects (selecting a region via the gateway when configured) and
// drives the client until ctx is cancelled or the player quits.
func (e *Engine) Run(ctx context.Context) error {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return fmt.Errorf("open socket: %w", err)
	}
	defer conn.Close()
	e.conn = conn
	e.cond = netsim.New(conn)
	if !e.cfg.Local.IsZero() {
		e.cond.SetRule(netsim.Wildcard, e.cfg.Local)
	}
	go e.cond.Run(func(pkt []byte, _ *net.UDPAddr) {
		select {
		case e.rx <- pkt:
		default: // shed on overload
		}
	})

	if err := e.connect(ctx, ""); err != nil {
		return err
	}

	tickInterval := time.Second / time.Duration(e.welcome.TickRate)
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	pinger := time.NewTicker(500 * time.Millisecond)
	defer pinger.Stop()
	lastTick := time.Now()

	for {
		select {
		case <-ctx.Done():
			e.sendBye()
			return nil
		case pkt := <-e.rx:
			e.handlePacket(pkt)
		case k := <-e.Keys:
			if err := e.handleKey(k); err != nil {
				e.sendBye()
				if errors.Is(err, errQuit) {
					return nil
				}
				return err
			}
		case <-pinger.C:
			e.send(protocol.Ping{Echo: nowUs()})
		case now := <-ticker.C:
			dt := now.Sub(lastTick)
			lastTick = now
			e.step(dt)
			if !e.cfg.Headless && e.cfg.Renderer != nil {
				e.cfg.Renderer(e.view())
			}
			// Failover: the region has gone silent.
			if time.Since(e.lastRecv) > 3*time.Second && e.cfg.Reselect != nil {
				if err := e.failover(ctx); err != nil {
					return err
				}
				lastTick = time.Now()
			}
		}
	}
}

func nowUs() uint64 { return uint64(time.Now().UnixMicro()) }

// connect performs region selection (when a gateway is configured) and the
// hello/welcome handshake, retrying hellos until one round-trips.
func (e *Engine) connect(ctx context.Context, exclude string) error {
	addr := e.cfg.ServerAddr
	e.region = ""
	if e.cfg.Reselect != nil {
		name, a, err := e.cfg.Reselect(exclude)
		if err != nil {
			return fmt.Errorf("region selection: %w", err)
		}
		e.region, addr = name, a
	}
	srv, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return fmt.Errorf("resolve server: %w", err)
	}
	e.srv = srv
	e.resetWorld()

	deadline := time.Now().Add(10 * time.Second)
	helloTicker := time.NewTicker(300 * time.Millisecond)
	defer helloTicker.Stop()
	e.send(protocol.Hello{Name: e.cfg.Name})
	for !e.joined {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case pkt := <-e.rx:
			e.handlePacket(pkt)
		case <-helloTicker.C:
			if time.Now().After(deadline) {
				return fmt.Errorf("no welcome from %s within 10s", addr)
			}
			e.send(protocol.Hello{Name: e.cfg.Name})
		}
	}
	return nil
}

// resetWorld clears all replicated and predicted state (used on connect and
// failover; painted territory re-arrives via the keyframe).
func (e *Engine) resetWorld() {
	e.joined = false
	e.spawned = false
	e.seq = 0
	e.heading = protocol.HeadStop
	e.pending = nil
	e.predHist = make(map[uint32]game.Pos)
	e.snaps = nil
	e.estTick = 0
	e.latestTick = 0
	e.grid = nil
	e.gridTick = 0
	e.lossWindowStart = 0
	e.lossWindowRecv = 0
	e.lastRecv = time.Now() // arm the failover timer from now
}

func (e *Engine) failover(ctx context.Context) error {
	if !e.cfg.Headless && e.cfg.Renderer != nil {
		v := e.view()
		v.Reconnecting = true
		e.cfg.Renderer(v)
	}
	dead := e.region
	if err := e.connect(ctx, dead); err != nil {
		return fmt.Errorf("failover from %s: %w", dead, err)
	}
	return nil
}

type encoder interface{ Encode() ([]byte, error) }

func (e *Engine) send(m encoder) {
	pkt, err := m.Encode()
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode: %v\n", err)
		return
	}
	e.cond.Send(pkt, e.srv)
}

func (e *Engine) sendBye() {
	if e.joined {
		e.send(protocol.Bye{})
	}
}

// ---- Per-tick step: sample input, predict, send, advance timeline ----

func (e *Engine) step(dt time.Duration) {
	if !e.joined {
		return
	}
	// One input per tick, always — the sequence number stream is what lets
	// the server tell us exactly which of our inputs it has applied.
	e.seq++
	stepIn := protocol.InputStep{Seq: e.seq, Heading: e.heading}
	e.pending = append(e.pending, stepIn)
	if len(e.pending) > 64 {
		e.pending = e.pending[len(e.pending)-64:] // server unreachable; bound memory
	}
	if e.prediction && e.spawned {
		e.predPos = game.Step(e.predPos, e.heading, int(e.welcome.GridW), int(e.welcome.GridH))
		e.predHist[e.seq] = e.predPos
	}

	// Send the newest inputs redundantly so one lost datagram doesn't lose
	// an input change.
	first := 0
	if len(e.pending) > protocol.MaxRedundantInputs {
		first = len(e.pending) - protocol.MaxRedundantInputs
	}
	e.send(protocol.InputBatch{AckTick: e.gridTick, Steps: e.pending[first:]})

	// Advance the self-clocked estimate of the server's "receive edge".
	e.estTick += dt.Seconds() * float64(e.welcome.TickRate)
}

func (e *Engine) handleKey(k byte) error {
	switch k {
	case 'w', 'W':
		e.heading = protocol.HeadUp
	case 's', 'S':
		e.heading = protocol.HeadDown
	case 'a', 'A':
		e.heading = protocol.HeadLeft
	case 'd', 'D':
		e.heading = protocol.HeadRight
	case ' ':
		e.heading = protocol.HeadStop
	case 'p', 'P':
		e.prediction = !e.prediction
		if e.prediction {
			// Restart prediction from the authoritative position.
			e.predPos = e.authPos
			e.predHist = make(map[uint32]game.Pos)
			e.pending = nil
		}
	case 'i', 'I':
		e.interp = !e.interp
	case 'g', 'G':
		e.ghost = !e.ghost
	case 'q', 'Q', 0x03: // q or Ctrl-C
		return errQuit
	}
	return nil
}

// ---- Packet handling ----

func (e *Engine) handlePacket(pkt []byte) {
	r, typ, err := protocol.NewReader(pkt)
	if err != nil {
		return
	}
	switch typ {
	case protocol.PktWelcome:
		m, err := protocol.DecodeWelcome(r)
		if err != nil {
			return
		}
		if !e.joined {
			e.welcome = m
			e.joined = true
			e.region = m.RegionName
			e.grid = make([]uint8, int(m.GridW)*int(m.GridH))
			e.lastRecv = time.Now()
		}
	case protocol.PktRefuse:
		if m, err := protocol.DecodeRefuse(r); err == nil {
			fmt.Fprintf(os.Stderr, "join refused: %s\n", m.Reason)
		}
	case protocol.PktSnapshot:
		if m, err := protocol.DecodeSnapshot(r); err == nil && e.joined {
			e.handleSnapshot(m)
		}
	case protocol.PktRoster:
		if m, err := protocol.DecodeRoster(r); err == nil {
			for _, entry := range m.Entries {
				e.roster[entry.ID] = entry.Name
			}
		}
	case protocol.PktPong:
		if m, err := protocol.DecodePong(r); err == nil && m.Echo != 0 && nowUs() >= m.Echo {
			e.observeRTT(float64(nowUs()-m.Echo) / 1000)
		}
	}
}

func (e *Engine) observeRTT(rtt float64) {
	if rtt < 0.001 {
		rtt = 0.001 // loopback can be sub-microsecond; keep "measured" distinguishable from "no data"
	}
	if e.rttMs == 0 {
		e.rttMs = rtt
	}
	e.rttJitMs = 0.8*e.rttJitMs + 0.2*math.Abs(rtt-e.rttMs)
	e.rttMs = 0.8*e.rttMs + 0.2*rtt
}

func (e *Engine) handleSnapshot(m protocol.Snapshot) {
	e.lastRecv = time.Now()
	e.snapsReceived++
	e.trackLoss(m.Tick)

	// Interpolation buffer: insert sorted by tick, dedupe.
	i := sort.Search(len(e.snaps), func(i int) bool { return e.snaps[i].snap.Tick >= m.Tick })
	if i == len(e.snaps) || e.snaps[i].snap.Tick != m.Tick {
		e.snaps = append(e.snaps, timedSnap{})
		copy(e.snaps[i+1:], e.snaps[i:])
		e.snaps[i] = timedSnap{snap: m}
	}
	if len(e.snaps) > 48 {
		e.snaps = e.snaps[len(e.snaps)-48:]
	}

	if m.Tick > e.latestTick {
		e.latestTick = m.Tick
		// Nudge (or snap) the self-clocked receive-edge estimate.
		err := float64(m.Tick) - e.estTick
		if math.Abs(err) > float64(e.welcome.TickRate) { // >1s off: hard snap
			e.estTick = float64(m.Tick)
		} else {
			e.estTick += 0.1 * err
		}
		e.reconcile(m)
	}

	// Grid payload: only apply forward in time; a newer snapshot's deltas
	// are always a superset of an older one's relative to our ack.
	if m.Tick > e.gridTick {
		if m.Flags&protocol.SnapKeyframe != 0 {
			if len(m.GridOwners) == len(e.grid) {
				copy(e.grid, m.GridOwners)
				e.gridTick = m.Tick
			}
		} else {
			for _, d := range m.Deltas {
				if int(d.Idx) < len(e.grid) {
					e.grid[d.Idx] = d.Owner
				}
			}
			e.gridTick = m.Tick
		}
	}
}

// trackLoss estimates downstream packet loss from gaps in the snapshot tick
// sequence over a ~5 second window.
func (e *Engine) trackLoss(tick uint32) {
	if e.lossWindowStart == 0 {
		e.lossWindowStart = tick
		e.lossWindowRecv = 0
		return
	}
	e.lossWindowRecv++
	span := int(tick) - int(e.lossWindowStart)
	if span >= 5*int(e.welcome.TickRate) {
		expected := span / int(e.welcome.SnapEvery)
		if expected > 0 {
			e.lossPct = 100 * (1 - float64(e.lossWindowRecv)/float64(expected))
			if e.lossPct < 0 {
				e.lossPct = 0
			}
		}
		e.lossWindowStart = tick
		e.lossWindowRecv = 0
	}
}

// reconcile is the heart of client-side prediction: the server tells us the
// last input it applied and where that left us. We compare against what we
// predicted for that same input; if they disagree (a lost input, a skipped
// tick), we rewind to the server's answer and replay the inputs it hasn't
// seen yet. Done right, corrections are invisible; the counter in the HUD
// proves how often they happen.
func (e *Engine) reconcile(m protocol.Snapshot) {
	var auth *protocol.PlayerState
	for i := range m.Players {
		if m.Players[i].ID == e.welcome.PlayerID {
			auth = &m.Players[i]
			break
		}
	}
	if auth == nil {
		return
	}
	e.authPos = game.Pos{X: auth.X, Y: auth.Y}
	if !e.spawned {
		e.spawned = true
		e.predPos = e.authPos
	}

	// Drop inputs the server has consumed.
	firstPending := 0
	for firstPending < len(e.pending) && e.pending[firstPending].Seq <= m.LastInputSeq {
		firstPending++
	}
	e.pending = e.pending[firstPending:]
	for seq := range e.predHist {
		if seq < m.LastInputSeq {
			delete(e.predHist, seq)
		}
	}

	if !e.prediction {
		e.predPos = e.authPos
		return
	}

	predicted, ok := e.predHist[m.LastInputSeq]
	misprediction := 0.0
	if ok {
		dx := float64(predicted.X - auth.X)
		dy := float64(predicted.Y - auth.Y)
		misprediction = math.Hypot(dx, dy)
	}
	if ok && misprediction < 0.001 {
		return // prediction was right; keep our smooth local view
	}
	// Rewind to the authoritative state and replay unacknowledged inputs.
	if ok {
		e.corrections++
		if misprediction > e.maxCorrection {
			e.maxCorrection = misprediction
		}
	}
	pos := e.authPos
	w, h := int(e.welcome.GridW), int(e.welcome.GridH)
	for _, in := range e.pending {
		pos = game.Step(pos, in.Heading, w, h)
		e.predHist[in.Seq] = pos
	}
	e.predPos = pos
}
