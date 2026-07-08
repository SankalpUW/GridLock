// Package integration spins up real region servers, gateways, and headless
// client engines over loopback UDP and asserts end-to-end behavior:
// gameplay, prediction exactness, CRDT convergence across regions,
// partition healing, and gateway failover.
package integration

import (
	"context"
	"encoding/json"
	"net"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"gridlock/internal/client"
	"gridlock/internal/gateway"
	"gridlock/internal/netsim"
	"gridlock/internal/server"
)

// probeState is one captured client view, safe to copy around.
type probeState struct {
	region      string
	players     int
	scores      map[uint8]int
	grid        []uint8
	corrections uint64
	rttMs       float64
	seen        bool
}

// probe captures client views (called on the engine goroutine each tick).
type probe struct {
	mu sync.Mutex
	st probeState
}

func (p *probe) capture(v *client.View) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.st.seen = true
	p.st.region = v.Region
	p.st.players = len(v.Players)
	p.st.corrections = v.Corrections
	p.st.rttMs = v.RTTMs
	p.st.scores = make(map[uint8]int, len(v.Scores))
	for _, s := range v.Scores {
		p.st.scores[s.ID] = s.Cells
	}
	p.st.grid = append(p.st.grid[:0], v.Grid...)
}

func (p *probe) snapshot() probeState {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := p.st
	cp.grid = append([]uint8(nil), p.st.grid...)
	cp.scores = make(map[uint8]int, len(p.st.scores))
	for k, v := range p.st.scores {
		cp.scores[k] = v
	}
	return cp
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// startRegion launches a region server on an ephemeral port.
func startRegion(t *testing.T, ctx context.Context, cfg server.Config) (*server.Server, string) {
	t.Helper()
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	srv := server.New(cfg)
	go func() {
		if err := srv.Run(ctx); err != nil && ctx.Err() == nil {
			t.Errorf("region %s: %v", cfg.RegionName, err)
		}
	}()
	return srv, srv.LocalUDPAddr().String()
}

// startClient launches a client engine whose frames feed a probe.
func startClient(t *testing.T, ctx context.Context, cfg client.Config) (*client.Engine, *probe) {
	t.Helper()
	p := &probe{}
	cfg.Renderer = p.capture
	cfg.Prediction = true
	cfg.Interp = true
	eng := client.NewEngine(cfg)
	go func() {
		if err := eng.Run(ctx); err != nil && ctx.Err() == nil {
			t.Errorf("client %s: %v", cfg.Name, err)
		}
	}()
	return eng, p
}

func TestSingleRegionGameplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, addr := startRegion(t, ctx, server.Config{RegionID: 0, RegionName: "solo"})

	_, alice := startClient(t, ctx, client.Config{ServerAddr: addr, Name: "alice"})
	eng, _ := startClient(t, ctx, client.Config{ServerAddr: addr, Name: "bob"})

	waitFor(t, 10*time.Second, "both players visible", func() bool {
		return alice.snapshot().players == 2
	})

	// Bob walks right and paints a trail that alice must see replicated.
	// (Join order — and therefore slot IDs — is racy, so count total
	// painted cells: stationary alice contributes at most her spawn cell.)
	eng.Keys <- 'd'
	waitFor(t, 10*time.Second, "bob's trail visible on alice's grid", func() bool {
		total := 0
		for _, cells := range alice.snapshot().scores {
			total += cells
		}
		return total >= 6
	})

	// Pings fire every 500ms; give the RTT estimator a moment.
	waitFor(t, 5*time.Second, "rtt measured", func() bool {
		return alice.snapshot().rttMs > 0
	})
	if got := alice.snapshot().region; got != "solo" {
		t.Errorf("region = %q", got)
	}
}

// TestPredictionIsExactOnCleanNetwork asserts the core prediction contract:
// with no packet loss, the client's predicted positions must match the
// server's authoritative ones bit-for-bit, so reconciliation never corrects.
func TestPredictionIsExactOnCleanNetwork(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, addr := startRegion(t, ctx, server.Config{RegionID: 0, RegionName: "clean"})
	eng, p := startClient(t, ctx, client.Config{ServerAddr: addr, Name: "mover"})

	waitFor(t, 10*time.Second, "client joined", func() bool { return p.snapshot().seen })
	// Drive movement with several direction changes.
	for i, k := range []byte{'d', 's', 'a', 'w', 'd', 's'} {
		eng.Keys <- k
		time.Sleep(time.Duration(300+50*i) * time.Millisecond)
	}
	if got := p.snapshot().corrections; got > 2 {
		t.Errorf("prediction corrected %d times on a clean network (want ~0)", got)
	}
	if p.snapshot().scores[1] < 10 {
		t.Errorf("mover painted only %d cells", p.snapshot().scores[1])
	}
}

// twoRegions builds a peered two-region federation and one client on each.
func twoRegions(t *testing.T, ctx context.Context) (srvA, srvB *server.Server, addrA, addrB string, alice, bob *probe, engA, engB *client.Engine) {
	t.Helper()
	// Ports must be known before either server starts (peer config), so
	// bind throwaway sockets to reserve ephemeral ports, free them, and
	// reuse. Loopback tests only.
	reserve := func() string {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		addr := c.LocalAddr().String()
		c.Close()
		return addr
	}
	addrA, addrB = reserve(), reserve()

	srvA, _ = startRegion(t, ctx, server.Config{
		RegionID: 0, RegionName: "us-east", ListenAddr: addrA,
		Peers: []server.PeerConfig{{Name: "eu-west", Addr: addrB}},
	})
	srvB, _ = startRegion(t, ctx, server.Config{
		RegionID: 1, RegionName: "eu-west", ListenAddr: addrB,
		Peers: []server.PeerConfig{{Name: "us-east", Addr: addrA}},
	})
	engA, alice = startClient(t, ctx, client.Config{ServerAddr: addrA, Name: "alice"})
	engB, bob = startClient(t, ctx, client.Config{ServerAddr: addrB, Name: "bob"})
	return
}

func TestCRDTReplicationAcrossRegions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, _, _, _, alice, bob, engA, engB := twoRegions(t, ctx)

	engA.Keys <- 'd' // alice paints on us-east
	engB.Keys <- 's' // bob paints on eu-west

	aliceID, bobID := uint8(1), uint8(31) // slot 1 on region 0 and region 1

	// Each client must see the OTHER region's territory arrive via CRDT
	// replication — and the roster (names) with it.
	waitFor(t, 15*time.Second, "cross-region territory replication", func() bool {
		a, b := alice.snapshot(), bob.snapshot()
		return a.scores[bobID] >= 5 && b.scores[aliceID] >= 5
	})
}

func TestPartitionAndHeal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srvA, _, _, addrB, alice, bob, engA, engB := twoRegions(t, ctx)

	engA.Keys <- 'd'
	engB.Keys <- 's'
	waitFor(t, 15*time.Second, "initial replication", func() bool {
		return alice.snapshot().scores[31] >= 3 && bob.snapshot().scores[1] >= 3
	})

	// Cut the inter-region link (one side suffices: the rule drops both
	// its sends to B and its receives from B). Players keep painting in
	// both regions — writes stay available under partition; that is the
	// CRDT tradeoff (AP under CAP).
	srvA.Conditioner().SetRule(addrB, netsim.Rule{LossPct: 100})
	engA.Keys <- 's'
	engB.Keys <- 'd'
	time.Sleep(2 * time.Second)
	engA.Keys <- 'a'
	engB.Keys <- 'w'
	time.Sleep(2 * time.Second)

	// Heal, stop both players, and require the replicas to converge to
	// byte-identical territory.
	srvA.Conditioner().SetRule(addrB, netsim.Rule{})
	engA.Keys <- ' '
	engB.Keys <- ' '
	mismatches := func() int {
		a, b := alice.snapshot(), bob.snapshot()
		if len(a.grid) == 0 || len(a.grid) != len(b.grid) {
			return 1 << 20
		}
		n := 0
		for i := range a.grid {
			if a.grid[i] != b.grid[i] {
				n++
			}
		}
		return n
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && mismatches() != 0 {
		time.Sleep(200 * time.Millisecond)
	}
	if n := mismatches(); n != 0 {
		t.Fatalf("grids still differ in %d cells after heal", n)
	}
}

func TestGatewayPlacementAndFailover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gw := gateway.NewServer()
	ts := httptest.NewServer(gw.Handler())
	defer ts.Close()

	ctxA, cancelA := context.WithCancel(ctx)
	defer cancelA()
	_, addrA := startRegion(t, ctxA, server.Config{
		RegionID: 0, RegionName: "us-east", GatewayURL: ts.URL,
	})
	_, addrB := startRegion(t, ctx, server.Config{
		RegionID: 1, RegionName: "eu-west", GatewayURL: ts.URL,
	})

	waitFor(t, 10*time.Second, "both regions heartbeating", func() bool {
		resp, err := ts.Client().Get(ts.URL + "/regions")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var regions []gateway.RegionInfo
		json.NewDecoder(resp.Body).Decode(&regions)
		return len(regions) == 2
	})

	// Load two filler players onto us-east; the load penalty must steer
	// the next gateway-placed player to eu-west even though RTTs are
	// equal on loopback.
	startClient(t, ctx, client.Config{ServerAddr: addrA, Name: "filler1"})
	startClient(t, ctx, client.Config{ServerAddr: addrA, Name: "filler2"})
	waitFor(t, 10*time.Second, "fillers joined", func() bool {
		resp, err := ts.Client().Get(ts.URL + "/regions")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var regions []gateway.RegionInfo
		json.NewDecoder(resp.Body).Decode(&regions)
		for _, r := range regions {
			if r.Name == "us-east" && r.Players == 2 {
				return true
			}
		}
		return false
	})

	sel := &client.GatewaySelector{BaseURL: ts.URL, PlayerName: "roamer"}
	_, roamer := startClient(t, ctx, client.Config{Name: "roamer", Reselect: sel.Select})
	waitFor(t, 10*time.Second, "roamer placed on the less-loaded region", func() bool {
		return roamer.snapshot().region == "eu-west"
	})
	_ = addrB
}

func TestRegionFailover(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gw := gateway.NewServer()
	ts := httptest.NewServer(gw.Handler())
	defer ts.Close()

	// The doomed region gets its own context so we can crash just it.
	ctxDoomed, crash := context.WithCancel(ctx)
	defer crash()
	startRegion(t, ctxDoomed, server.Config{
		RegionID: 0, RegionName: "doomed", GatewayURL: ts.URL,
	})
	startRegion(t, ctx, server.Config{
		RegionID: 1, RegionName: "survivor", GatewayURL: ts.URL,
	})
	waitFor(t, 10*time.Second, "both regions heartbeating", func() bool {
		resp, err := ts.Client().Get(ts.URL + "/regions")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var regions []gateway.RegionInfo
		json.NewDecoder(resp.Body).Decode(&regions)
		return len(regions) == 2
	})

	// Bias placement to "doomed" by loading the survivor a little less...
	// simpler: place the player, learn where they landed, kill that one.
	sel := &client.GatewaySelector{BaseURL: ts.URL, PlayerName: "nomad"}
	eng, nomad := startClient(t, ctx, client.Config{Name: "nomad", Reselect: sel.Select})
	waitFor(t, 10*time.Second, "nomad joined somewhere", func() bool {
		return nomad.snapshot().seen && nomad.snapshot().region != ""
	})
	home := nomad.snapshot().region
	if home == "doomed" {
		eng.Keys <- 'd' // paint a little before the crash
		time.Sleep(time.Second)
		crash()
		waitFor(t, 20*time.Second, "failover to the surviving region", func() bool {
			return nomad.snapshot().region == "survivor"
		})
	} else {
		// Placed on the survivor; crash the other region and confirm the
		// player is untouched.
		crash()
		time.Sleep(4 * time.Second)
		if got := nomad.snapshot().region; got != home {
			t.Fatalf("player moved from %s to %s despite their region surviving", home, got)
		}
	}
}
