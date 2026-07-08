// Package server implements a gridlock region server: an authoritative,
// fixed-tick game simulation for the players it hosts, federated with peer
// regions through CRDT replication of the territory grid.
//
// Concurrency model — "share memory by communicating": all game state
// (sessions, grid, delta ring, roster) is owned by the single tick-loop
// goroutine and is never locked. Network receive, timers, and the admin
// HTTP server run on other goroutines and communicate with the tick loop
// exclusively through one event channel. This makes the simulation trivially
// race-free and keeps the hot path allocation-light.
package server

import (
	"context"
	"fmt"
	"log"
	"net"
	"sort"
	"sync/atomic"
	"time"

	"gridlock/internal/crdt"
	"gridlock/internal/game"
	"gridlock/internal/netsim"
	"gridlock/internal/protocol"
)

// PeerConfig identifies one peer region server.
type PeerConfig struct {
	Name string
	Addr string // host:port of the peer's UDP socket
}

// Config configures a region server.
type Config struct {
	RegionID   uint8
	RegionName string
	ListenAddr string // UDP listen address, e.g. ":7101"
	Advertise  string // UDP address clients should dial (defaults to 127.0.0.1:<listen port>)
	AdminAddr  string // HTTP admin listen address, e.g. "127.0.0.1:8101"
	GatewayURL string // optional matchmaker base URL, e.g. "http://127.0.0.1:8000"
	Peers      []PeerConfig

	GridW, GridH int
	TickRate     int
	SnapEvery    int // send a snapshot every N ticks
	MaxPlayers   int
}

func (c *Config) fillDefaults() {
	if c.GridW == 0 {
		c.GridW = game.DefaultGridW
	}
	if c.GridH == 0 {
		c.GridH = game.DefaultGridH
	}
	if c.TickRate == 0 {
		c.TickRate = game.TickRate
	}
	if c.SnapEvery == 0 {
		c.SnapEvery = 2
	}
	if c.MaxPlayers == 0 || c.MaxPlayers > protocol.MaxPlayersPerRegion {
		c.MaxPlayers = protocol.MaxPlayersPerRegion
	}
}

// peer is the tick-loop-owned state for one peer region.
type peer struct {
	cfg         PeerConfig
	addr        *net.UDPAddr
	lastHeard   time.Time
	partitioned bool // operator-induced via admin API (loss=100 both ways)
}

// Events posted to the tick loop.
type packetEvent struct {
	pkt  []byte
	addr *net.UDPAddr
}
type funcEvent func(*Server)

// Server is one region server instance.
type Server struct {
	cfg  Config
	log  *log.Logger
	cond *netsim.Conditioner
	conn *net.UDPConn

	events chan any

	// Tick-loop-owned state.
	tick       uint32
	grid       *crdt.Grid
	clock      *crdt.Clock
	sessions   map[string]*session // by addr string
	byID       map[uint8]*session
	slots      []bool // slot allocation, index 1..MaxPlayers
	ring       *deltaRing
	roster     map[uint8]string // all known player names, incl. remote regions
	rosterAge  int              // ticks since roster last broadcast
	pendingOps []crdt.Op        // local paints not yet pushed to peers
	peers      []*peer
	peerByKey  map[string]*peer
	aeCursor   int // anti-entropy band cursor

	// Tick-duration history for p99 (tick-loop-owned).
	tickDur    []time.Duration
	tickDurIdx int

	// Read by the heartbeat goroutine.
	statPlayers atomic.Int64
	statP99Ns   atomic.Int64
	dropEvents  atomic.Uint64

	// Closed once the UDP socket is bound (tests use ephemeral ports).
	addrReady chan struct{}
	localAddr *net.UDPAddr
}

// New creates a server; call Run to start it.
func New(cfg Config) *Server {
	cfg.fillDefaults()
	s := &Server{
		cfg:       cfg,
		log:       log.New(log.Writer(), fmt.Sprintf("[%s] ", cfg.RegionName), log.LstdFlags|log.Lmsgprefix),
		events:    make(chan any, 4096),
		sessions:  make(map[string]*session),
		byID:      make(map[uint8]*session),
		slots:     make([]bool, cfg.MaxPlayers+1),
		roster:    make(map[uint8]string),
		ring:      newDeltaRing(8192),
		tickDur:   make([]time.Duration, 128),
		peerByKey: make(map[string]*peer),
		addrReady: make(chan struct{}),
	}
	nowMs := func() uint64 { return uint64(time.Now().UnixMilli()) }
	s.clock = crdt.NewClock(cfg.RegionID, nowMs)
	s.grid = crdt.NewGrid(cfg.GridW, cfg.GridH, s.clock)
	return s
}

// Conditioner exposes the network conditioner (admin API and tests).
func (s *Server) Conditioner() *netsim.Conditioner { return s.cond }

// LocalUDPAddr blocks until the server is listening and returns its bound
// UDP address (tests run servers on ephemeral ports).
func (s *Server) LocalUDPAddr() *net.UDPAddr {
	<-s.addrReady
	return s.localAddr
}

// Run starts the server and blocks until ctx is cancelled.
func (s *Server) Run(ctx context.Context) error {
	laddr, err := net.ResolveUDPAddr("udp4", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("resolve listen addr: %w", err)
	}
	s.conn, err = net.ListenUDP("udp4", laddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer s.conn.Close()
	s.cond = netsim.New(s.conn)

	if s.cfg.Advertise == "" {
		port := s.conn.LocalAddr().(*net.UDPAddr).Port
		s.cfg.Advertise = fmt.Sprintf("127.0.0.1:%d", port)
	}
	s.localAddr = s.conn.LocalAddr().(*net.UDPAddr)
	close(s.addrReady)

	for _, pc := range s.cfg.Peers {
		addr, err := net.ResolveUDPAddr("udp4", pc.Addr)
		if err != nil {
			return fmt.Errorf("resolve peer %s: %w", pc.Name, err)
		}
		p := &peer{cfg: pc, addr: addr}
		s.peers = append(s.peers, p)
		s.peerByKey[addr.String()] = p
		// "lag all" means all *clients*; the replication mesh is only
		// impaired via explicit peer:<name> targets or partitions.
		s.cond.ExemptFromWildcard(addr.String())
	}

	// Receive path: conditioner -> event channel. The handler runs on the
	// read loop and on netsim timer goroutines; it only posts to a channel.
	go s.cond.Run(func(pkt []byte, addr *net.UDPAddr) {
		select {
		case s.events <- packetEvent{pkt: pkt, addr: addr}:
		default:
			s.dropEvents.Add(1) // overloaded: shed load rather than block
		}
	})

	if s.cfg.AdminAddr != "" {
		go s.serveAdmin(ctx)
	}
	if s.cfg.GatewayURL != "" {
		go s.heartbeatLoop(ctx)
	}

	s.log.Printf("region %d up: udp=%s advertise=%s admin=%s peers=%d grid=%dx%d tick=%dHz",
		s.cfg.RegionID, s.conn.LocalAddr(), s.cfg.Advertise, s.cfg.AdminAddr, len(s.peers), s.cfg.GridW, s.cfg.GridH, s.cfg.TickRate)

	tickDur := time.Second / time.Duration(s.cfg.TickRate)
	ticker := time.NewTicker(tickDur)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.log.Printf("shutting down")
			return nil
		case <-ticker.C:
			s.doTick(tickDur)
		case ev := <-s.events:
			switch e := ev.(type) {
			case packetEvent:
				s.handlePacket(e.pkt, e.addr)
			case funcEvent:
				e(s)
			}
		}
	}
}

// do runs fn on the tick-loop goroutine and waits for it (admin API path).
func (s *Server) do(fn func(*Server)) {
	done := make(chan struct{})
	s.events <- funcEvent(func(sv *Server) {
		fn(sv)
		close(done)
	})
	<-done
}

// ---- Packet handling (tick-loop goroutine) ----

func (s *Server) handlePacket(pkt []byte, addr *net.UDPAddr) {
	r, typ, err := protocol.NewReader(pkt)
	if err != nil {
		return // not ours; ignore
	}
	switch typ {
	case protocol.PktPing:
		if m, err := protocol.DecodePing(r); err == nil {
			s.send(protocol.Pong{Echo: m.Echo, ServerTick: s.tick}, addr)
		}
	case protocol.PktHello:
		if m, err := protocol.DecodeHello(r); err == nil {
			s.handleHello(m, addr)
		}
	case protocol.PktInput:
		if m, err := protocol.DecodeInputBatch(r); err == nil {
			s.handleInput(m, addr)
		}
	case protocol.PktBye:
		if sess, ok := s.sessions[addr.String()]; ok {
			s.dropSession(sess, "left")
		}
	case protocol.PktPeerOps:
		if m, err := protocol.DecodePeerOps(r); err == nil {
			s.handlePeerOps(m, addr)
		}
	case protocol.PktPeerState:
		if m, err := protocol.DecodePeerState(r); err == nil {
			s.handlePeerState(m, addr)
		}
	case protocol.PktPeerRoster:
		if m, err := protocol.DecodePeerRoster(r); err == nil {
			s.handlePeerRoster(m, addr)
		}
	}
}

type encoder interface{ Encode() ([]byte, error) }

func (s *Server) send(m encoder, addr *net.UDPAddr) {
	pkt, err := m.Encode()
	if err != nil {
		s.log.Printf("encode error: %v", err)
		return
	}
	s.cond.Send(pkt, addr)
}

func (s *Server) handleHello(m protocol.Hello, addr *net.UDPAddr) {
	key := addr.String()
	if sess, ok := s.sessions[key]; ok {
		// Duplicate hello (welcome was lost, or client retried): resend.
		s.sendWelcome(sess)
		return
	}
	slot := uint8(0)
	for i := 1; i <= s.cfg.MaxPlayers; i++ {
		if !s.slots[i] {
			slot = uint8(i)
			break
		}
	}
	if slot == 0 {
		s.send(protocol.Refuse{Reason: "region full"}, addr)
		return
	}
	name := m.Name
	if name == "" {
		name = fmt.Sprintf("p%d", slot)
	}
	s.slots[slot] = true
	id := protocol.PlayerID(s.cfg.RegionID, slot)
	sess := &session{
		id:        id,
		slot:      slot,
		name:      name,
		addr:      addr,
		key:       key,
		pos:       game.SpawnPos(id, s.cfg.GridW, s.cfg.GridH),
		future:    make(map[uint32]uint8),
		lastHeard: time.Now(),
	}
	s.sessions[key] = sess
	s.byID[id] = sess
	s.roster[id] = name
	s.rosterAge = 1 << 20 // force roster broadcast this tick
	s.log.Printf("join: %s id=%d from %s (%d players)", name, id, key, len(s.sessions))
	s.sendWelcome(sess)
}

func (s *Server) sendWelcome(sess *session) {
	s.send(protocol.Welcome{
		PlayerID:   sess.id,
		RegionID:   s.cfg.RegionID,
		RegionName: s.cfg.RegionName,
		GridW:      uint8(s.cfg.GridW),
		GridH:      uint8(s.cfg.GridH),
		TickRate:   uint8(s.cfg.TickRate),
		SnapEvery:  uint8(s.cfg.SnapEvery),
	}, sess.addr)
}

func (s *Server) handleInput(m protocol.InputBatch, addr *net.UDPAddr) {
	sess, ok := s.sessions[addr.String()]
	if !ok {
		return // input from an unknown address (stale after drop)
	}
	sess.lastHeard = time.Now()
	if m.AckTick > sess.ackTick && m.AckTick <= s.tick {
		sess.ackTick = m.AckTick
	}
	for _, step := range m.Steps {
		sess.bufferInput(step.Seq, step.Heading)
	}
}

func (s *Server) dropSession(sess *session, why string) {
	delete(s.sessions, sess.key)
	delete(s.byID, sess.id)
	s.slots[sess.slot] = false
	// The roster keeps the name: the player's territory outlives them and
	// the scoreboard should still label it.
	s.log.Printf("drop: %s id=%d (%s, %d players)", sess.name, sess.id, why, len(s.sessions))
}

// ---- Simulation (tick-loop goroutine) ----

const sessionTimeout = 5 * time.Second

func (s *Server) doTick(budget time.Duration) {
	start := time.Now()
	s.tick++

	// Advance every player. Movement happens once per consumed input (see
	// consumeInputs for why that exactness matters), painting the cell the
	// player lands on.
	for _, sess := range s.sessions {
		sess.consumeInputs(func(heading uint8) {
			sess.pos = game.Step(sess.pos, heading, s.cfg.GridW, s.cfg.GridH)
			idx := sess.pos.CellIdx(s.cfg.GridW, s.cfg.GridH)
			if op, ok := s.grid.PaintLocal(idx, sess.id); ok {
				s.ring.record(s.tick, op.Idx, op.Owner)
				s.pendingOps = append(s.pendingOps, op)
			}
		})
	}

	s.flushPeerOps()
	if s.tick%3 == 0 {
		s.sendAntiEntropyBand()
	}
	if s.tick%uint32(s.cfg.TickRate) == 0 { // 1 Hz housekeeping
		s.timeoutSessions()
		s.sendPeerRoster()
	}
	if s.tick%uint32(s.cfg.SnapEvery) == 0 {
		s.broadcastSnapshots()
	}
	s.rosterAge++
	if s.rosterAge >= s.cfg.TickRate { // roster at 1 Hz, sooner when dirty
		s.broadcastRoster()
		s.rosterAge = 0
	}

	// Bookkeeping: tick-duration stats and overload warnings.
	elapsed := time.Since(start)
	s.tickDur[s.tickDurIdx] = elapsed
	s.tickDurIdx = (s.tickDurIdx + 1) % len(s.tickDur)
	if elapsed > budget {
		s.log.Printf("tick %d overran budget: %v > %v", s.tick, elapsed, budget)
	}
	if s.tick%uint32(s.cfg.TickRate) == 0 {
		s.statPlayers.Store(int64(len(s.sessions)))
		s.statP99Ns.Store(s.tickP99().Nanoseconds())
	}
}

func (s *Server) timeoutSessions() {
	now := time.Now()
	for _, sess := range s.sessions {
		if now.Sub(sess.lastHeard) > sessionTimeout {
			s.dropSession(sess, "timeout")
		}
	}
}

func (s *Server) tickP99() time.Duration {
	durs := make([]time.Duration, 0, len(s.tickDur))
	for _, d := range s.tickDur {
		if d > 0 {
			durs = append(durs, d)
		}
	}
	if len(durs) == 0 {
		return 0
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	return durs[len(durs)*99/100]
}

// broadcastSnapshots sends each client its personalized snapshot: shared
// player states plus a grid payload compressed against that client's ack.
func (s *Server) broadcastSnapshots() {
	players := make([]protocol.PlayerState, 0, len(s.sessions))
	for _, sess := range s.sessions {
		players = append(players, protocol.PlayerState{
			ID: sess.id, X: sess.pos.X, Y: sess.pos.Y, Heading: sess.heading,
		})
	}
	sort.Slice(players, func(i, j int) bool { return players[i].ID < players[j].ID })

	for _, sess := range s.sessions {
		snap := protocol.Snapshot{
			Tick:         s.tick,
			LastInputSeq: sess.lastApplied,
			Players:      players,
		}
		deltas, needKeyframe := s.ring.since(sess.ackTick)
		if needKeyframe {
			snap.Flags |= protocol.SnapKeyframe
			snap.GridOwners = s.grid.Owners(make([]byte, 0, s.grid.NumCells()))
		} else {
			snap.Deltas = deltas
		}
		s.send(snap, sess.addr)
	}
}

func (s *Server) broadcastRoster() {
	if len(s.roster) == 0 || len(s.sessions) == 0 {
		return
	}
	entries := make([]protocol.RosterEntry, 0, len(s.roster))
	for id, name := range s.roster {
		entries = append(entries, protocol.RosterEntry{ID: id, Name: name})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	// A roster packet holds ~60 entries within budget; chunk if ever larger.
	const chunk = 60
	for start := 0; start < len(entries); start += chunk {
		end := min(start+chunk, len(entries))
		m := protocol.Roster{Entries: entries[start:end]}
		for _, sess := range s.sessions {
			s.send(m, sess.addr)
		}
	}
}

// ---- Peer replication (tick-loop goroutine) ----

func (s *Server) flushPeerOps() {
	if len(s.pendingOps) == 0 || len(s.peers) == 0 {
		s.pendingOps = s.pendingOps[:0]
		return
	}
	for start := 0; start < len(s.pendingOps); start += protocol.MaxPeerOps {
		end := min(start+protocol.MaxPeerOps, len(s.pendingOps))
		m := protocol.PeerOps{RegionID: s.cfg.RegionID, Ops: s.pendingOps[start:end]}
		for _, p := range s.peers {
			s.send(m, p.addr)
		}
	}
	s.pendingOps = s.pendingOps[:0]
}

// sendAntiEntropyBand pushes the next band of full cell state to all peers.
// Op push handles the common case with low latency; this loop guarantees
// convergence after loss or partition with zero bookkeeping.
func (s *Server) sendAntiEntropyBand() {
	if len(s.peers) == 0 {
		return
	}
	n := s.grid.NumCells()
	start := s.aeCursor
	end := min(start+protocol.MaxPeerStateCells, n)
	cells := make([]crdt.Cell, 0, end-start)
	for i := start; i < end; i++ {
		cells = append(cells, s.grid.Cell(i))
	}
	s.aeCursor = end % n
	m := protocol.PeerState{RegionID: s.cfg.RegionID, StartIdx: uint16(start), Cells: cells}
	for _, p := range s.peers {
		s.send(m, p.addr)
	}
}

func (s *Server) sendPeerRoster() {
	if len(s.peers) == 0 || len(s.sessions) == 0 {
		return
	}
	entries := make([]protocol.RosterEntry, 0, len(s.sessions))
	for _, sess := range s.sessions {
		entries = append(entries, protocol.RosterEntry{ID: sess.id, Name: sess.name})
	}
	m := protocol.PeerRoster{RegionID: s.cfg.RegionID, Entries: entries}
	for _, p := range s.peers {
		s.send(m, p.addr)
	}
}

func (s *Server) peerFrom(regionID uint8, addr *net.UDPAddr) *peer {
	p, ok := s.peerByKey[addr.String()]
	if !ok || regionID == s.cfg.RegionID {
		return nil // not a configured peer (or a loopback echo)
	}
	p.lastHeard = time.Now()
	return p
}

// Peer merges run in the event window *between* ticks, after tick s.tick's
// snapshots may already be on the wire (and acked). Recording them at
// s.tick would let a client that acked s.tick skip them forever, so they
// are tagged s.tick+1 to ride the next snapshot. Ring order stays
// monotonic: the next simulation records also happen at s.tick+1.

func (s *Server) handlePeerOps(m protocol.PeerOps, addr *net.UDPAddr) {
	if s.peerFrom(m.RegionID, addr) == nil {
		return
	}
	for _, op := range m.Ops {
		if s.grid.MergeOp(op) {
			s.ring.record(s.tick+1, op.Idx, op.Owner)
		}
	}
}

func (s *Server) handlePeerState(m protocol.PeerState, addr *net.UDPAddr) {
	if s.peerFrom(m.RegionID, addr) == nil {
		return
	}
	for i, cell := range m.Cells {
		idx := int(m.StartIdx) + i
		if idx >= s.grid.NumCells() {
			break
		}
		if s.grid.MergeCell(idx, cell) {
			s.ring.record(s.tick+1, uint16(idx), cell.Owner)
		}
	}
}

func (s *Server) handlePeerRoster(m protocol.PeerRoster, addr *net.UDPAddr) {
	if s.peerFrom(m.RegionID, addr) == nil {
		return
	}
	for _, e := range m.Entries {
		if s.roster[e.ID] != e.Name {
			s.roster[e.ID] = e.Name
			s.rosterAge = 1 << 20 // broadcast updated roster promptly
		}
	}
}
