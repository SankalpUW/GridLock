package netsim

import (
	"net"
	"sync"
	"testing"
	"time"
)

// pipe builds two conditioned UDP sockets on loopback talking to each other.
func pipe(t *testing.T) (a, b *Conditioner, aAddr, bAddr *net.UDPAddr) {
	t.Helper()
	mk := func() (*net.UDPConn, *net.UDPAddr) {
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return conn, conn.LocalAddr().(*net.UDPAddr)
	}
	connA, addrA := mk()
	connB, addrB := mk()
	return New(connA), New(connB), addrA, addrB
}

// collect runs the conditioner's read loop, forwarding packets to a channel.
func collect(c *Conditioner) <-chan []byte {
	ch := make(chan []byte, 256)
	go c.Run(func(pkt []byte, _ *net.UDPAddr) { ch <- pkt })
	return ch
}

func TestPassThroughWithoutRules(t *testing.T) {
	a, b, _, bAddr := pipe(t)
	got := collect(b)
	a.Send([]byte("hello"), bAddr)
	select {
	case pkt := <-got:
		if string(pkt) != "hello" {
			t.Fatalf("got %q", pkt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("packet never arrived")
	}
}

func TestTotalLossDropsEverything(t *testing.T) {
	a, b, _, bAddr := pipe(t)
	got := collect(b)
	a.SetRule(bAddr.String(), Rule{LossPct: 100})
	for i := 0; i < 50; i++ {
		a.Send([]byte{byte(i)}, bAddr)
	}
	select {
	case <-got:
		t.Fatal("packet leaked through 100% loss")
	case <-time.After(200 * time.Millisecond):
	}
	if dropped, _ := a.Stats(); dropped != 50 {
		t.Fatalf("dropped = %d, want 50", dropped)
	}
}

func TestDelayIsApplied(t *testing.T) {
	a, b, _, bAddr := pipe(t)
	got := collect(b)
	// 200ms RTT rule → 100ms one-way.
	a.SetRule(bAddr.String(), Rule{DelayMs: 200})
	start := time.Now()
	a.Send([]byte("x"), bAddr)
	select {
	case <-got:
		elapsed := time.Since(start)
		if elapsed < 80*time.Millisecond {
			t.Fatalf("arrived after %v, expected ~100ms one-way delay", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("packet never arrived")
	}
}

func TestInboundRuleAppliesOnReceive(t *testing.T) {
	a, b, aAddr, bAddr := pipe(t)
	got := collect(b)
	// Impair on the RECEIVING side: b drops everything from a.
	b.SetRule(aAddr.String(), Rule{LossPct: 100})
	for i := 0; i < 20; i++ {
		a.Send([]byte{1}, bAddr)
	}
	select {
	case <-got:
		t.Fatal("inbound rule not applied")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestWildcardRule(t *testing.T) {
	a, b, _, bAddr := pipe(t)
	got := collect(b)
	a.SetRule(Wildcard, Rule{LossPct: 100})
	a.Send([]byte{1}, bAddr)
	select {
	case <-got:
		t.Fatal("wildcard rule not applied")
	case <-time.After(200 * time.Millisecond):
	}
	// An exact zero-impairment rule cannot be stored (zero rules delete),
	// but clearing the wildcard restores traffic.
	a.SetRule(Wildcard, Rule{})
	a.Send([]byte{2}, bAddr)
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("traffic did not resume after clearing wildcard")
	}
}

func TestConcurrentRuleAccess(t *testing.T) {
	a, _, _, bAddr := pipe(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				a.SetRule(bAddr.String(), Rule{DelayMs: n})
				a.Send([]byte{1}, bAddr)
				a.Rules()
			}
		}(i)
	}
	wg.Wait()
}
