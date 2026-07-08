// Package netsim is a per-endpoint network conditioner for UDP sockets.
//
// Every packet a server sends or receives passes through a Conditioner,
// which can add latency, jitter, and packet loss per remote address — live,
// while a match is running. This is how real netcode teams test (nobody
// waits for a genuinely bad network), and it makes demos deterministic:
// "give this player 250ms and 10% loss" is one netctl command.
//
// Rule semantics: DelayMs is *added round-trip time* — half is applied to
// each direction. JitterMs adds a uniform random 0..Jitter/2 per direction
// (so RTT varies by up to JitterMs), which also naturally reorders packets,
// exactly like a congested link. LossPct drops that percentage of packets
// independently in each direction.
package netsim

import (
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Rule is the impairment applied to one remote endpoint.
type Rule struct {
	DelayMs  int     `json:"delay_ms"`  // added round-trip delay
	JitterMs int     `json:"jitter_ms"` // added round-trip jitter (uniform)
	LossPct  float64 `json:"loss_pct"`  // per-direction packet loss, 0..100
}

// IsZero reports whether the rule impairs nothing.
func (r Rule) IsZero() bool {
	return r.DelayMs == 0 && r.JitterMs == 0 && r.LossPct == 0
}

// Wildcard matches any remote address without an exact rule.
const Wildcard = "*"

// Conditioner wraps a UDP socket. All sends and receives go through it.
// Safe for concurrent use.
type Conditioner struct {
	conn *net.UDPConn

	mu     sync.RWMutex
	rules  map[string]Rule
	exempt map[string]bool // addrs the wildcard never matches (peer links)

	dropped atomic.Uint64
	delayed atomic.Uint64
}

// New wraps conn. The conditioner does not own the socket; closing conn
// terminates Run.
func New(conn *net.UDPConn) *Conditioner {
	return &Conditioner{conn: conn, rules: make(map[string]Rule), exempt: make(map[string]bool)}
}

// ExemptFromWildcard excludes a remote address from the wildcard rule.
// Servers exempt their peer links so "lag all" targets clients, not the
// replication mesh (which has its own explicit "peer:<name>" targets).
// An exact rule on the address still applies.
func (c *Conditioner) ExemptFromWildcard(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.exempt[addr] = true
}

// SetRule installs (or, for a zero rule, removes) the impairment for a
// remote address string ("ip:port"), or Wildcard for all unmatched remotes.
func (c *Conditioner) SetRule(addr string, r Rule) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.IsZero() {
		delete(c.rules, addr)
		return
	}
	c.rules[addr] = r
}

// Rules returns a copy of the active rule set.
func (c *Conditioner) Rules() map[string]Rule {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]Rule, len(c.rules))
	for k, v := range c.rules {
		out[k] = v
	}
	return out
}

// Stats returns cumulative packets dropped and delayed by the conditioner.
func (c *Conditioner) Stats() (dropped, delayed uint64) {
	return c.dropped.Load(), c.delayed.Load()
}

func (c *Conditioner) ruleFor(addr string) Rule {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if r, ok := c.rules[addr]; ok {
		return r
	}
	if c.exempt[addr] {
		return Rule{}
	}
	return c.rules[Wildcard]
}

// oneWay decides one direction's fate under the rule: drop, or deliver
// after d.
func oneWay(r Rule) (drop bool, d time.Duration) {
	if r.LossPct > 0 && rand.Float64()*100 < r.LossPct {
		return true, 0
	}
	ms := float64(r.DelayMs) / 2
	if r.JitterMs > 0 {
		ms += rand.Float64() * float64(r.JitterMs) / 2
	}
	return false, time.Duration(ms * float64(time.Millisecond))
}

// Send transmits pkt to addr, applying the outbound half of the rule. pkt
// is copied if delivery is deferred, so callers may reuse the buffer.
func (c *Conditioner) Send(pkt []byte, addr *net.UDPAddr) {
	rule := c.ruleFor(addr.String())
	if rule.IsZero() {
		c.conn.WriteToUDP(pkt, addr)
		return
	}
	drop, delay := oneWay(rule)
	if drop {
		c.dropped.Add(1)
		return
	}
	if delay <= 0 {
		c.conn.WriteToUDP(pkt, addr)
		return
	}
	c.delayed.Add(1)
	cp := make([]byte, len(pkt))
	copy(cp, pkt)
	time.AfterFunc(delay, func() {
		c.conn.WriteToUDP(cp, addr)
	})
}

// Run reads datagrams until the socket is closed, applying the inbound half
// of each remote's rule, then invoking handler. Delayed packets are handed
// to handler from timer goroutines, so handler must be safe for concurrent
// use (typically it just forwards into a channel).
func (c *Conditioner) Run(handler func(pkt []byte, addr *net.UDPAddr)) {
	buf := make([]byte, 2048)
	for {
		n, addr, err := c.conn.ReadFromUDP(buf)
		if err != nil {
			return // socket closed
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])

		rule := c.ruleFor(addr.String())
		if rule.IsZero() {
			handler(pkt, addr)
			continue
		}
		drop, delay := oneWay(rule)
		if drop {
			c.dropped.Add(1)
			continue
		}
		if delay <= 0 {
			handler(pkt, addr)
			continue
		}
		c.delayed.Add(1)
		a := addr
		time.AfterFunc(delay, func() { handler(pkt, a) })
	}
}
