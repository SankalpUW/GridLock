package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"gridlock/internal/gateway"
	"gridlock/internal/protocol"
)

// GatewaySelector implements latency- and load-aware region selection:
// fetch the live region list from the gateway, measure real RTT to each
// region with UDP pings, then let the gateway score RTT against load.
// It satisfies Config.Reselect, so the same path runs on start and on
// failover.
type GatewaySelector struct {
	BaseURL    string
	PlayerName string
	// Verbose logs the measured RTTs and the gateway's decision to stderr
	// (before the alternate screen opens).
	Logf func(format string, args ...any)
}

func (g *GatewaySelector) logf(format string, args ...any) {
	if g.Logf != nil {
		g.Logf(format, args...)
	}
}

// Select picks a region, excluding one known-dead region name (empty for
// none).
func (g *GatewaySelector) Select(exclude string) (regionName, addr string, err error) {
	base := strings.TrimSuffix(g.BaseURL, "/")
	httpc := &http.Client{Timeout: 3 * time.Second}

	resp, err := httpc.Get(base + "/regions")
	if err != nil {
		return "", "", fmt.Errorf("gateway unreachable: %w", err)
	}
	defer resp.Body.Close()
	var regions []gateway.RegionInfo
	if err := json.NewDecoder(resp.Body).Decode(&regions); err != nil {
		return "", "", fmt.Errorf("bad region list: %w", err)
	}
	if len(regions) == 0 {
		return "", "", fmt.Errorf("gateway reports no live regions")
	}

	// Measure RTT to every candidate region in parallel.
	rtts := make(map[string]float64)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, r := range regions {
		if r.Name == exclude {
			continue
		}
		wg.Add(1)
		go func(r gateway.RegionInfo) {
			defer wg.Done()
			if rtt, err := MeasureRTT(r.UDPAddr, 3, time.Second); err == nil {
				mu.Lock()
				rtts[r.Name] = rtt
				mu.Unlock()
				g.logf("  ping %-10s %6.1fms", r.Name, rtt)
			} else {
				g.logf("  ping %-10s unreachable (%v)", r.Name, err)
			}
		}(r)
	}
	wg.Wait()
	if len(rtts) == 0 {
		return "", "", fmt.Errorf("no region answered pings")
	}

	req := gateway.AssignRequest{PlayerName: g.PlayerName, RTTsMs: rtts}
	if exclude != "" {
		req.Exclude = []string{exclude}
	}
	body, _ := json.Marshal(req)
	resp2, err := httpc.Post(base+"/assign", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", "", fmt.Errorf("assign failed: %w", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("assign: gateway returned %s", resp2.Status)
	}
	var a gateway.AssignResponse
	if err := json.NewDecoder(resp2.Body).Decode(&a); err != nil {
		return "", "", fmt.Errorf("bad assign response: %w", err)
	}
	g.logf("  gateway placed us on %s (%s): %s", a.Name, a.UDPAddr, a.Reason)
	return a.Name, a.UDPAddr, nil
}

// MeasureRTT sends count pings to a region server from a throwaway socket
// and returns the minimum observed RTT in milliseconds. Minimum, not mean:
// queueing jitter only ever adds latency, so the minimum is the cleanest
// estimate of the path.
func MeasureRTT(addr string, count int, timeout time.Duration) (float64, error) {
	raddr, err := net.ResolveUDPAddr("udp4", addr)
	if err != nil {
		return 0, err
	}
	conn, err := net.DialUDP("udp4", nil, raddr)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(timeout))

	best := -1.0
	buf := make([]byte, 64)
	for i := 0; i < count; i++ {
		start := time.Now()
		ping, _ := protocol.Ping{Echo: uint64(start.UnixMicro())}.Encode()
		if _, err := conn.Write(ping); err != nil {
			return 0, err
		}
		n, err := conn.Read(buf)
		if err != nil {
			break // timeout: report what we have (if anything)
		}
		if _, typ, err := protocol.NewReader(buf[:n]); err != nil || typ != protocol.PktPong {
			continue
		}
		rtt := float64(time.Since(start).Microseconds()) / 1000
		if best < 0 || rtt < best {
			best = rtt
		}
	}
	if best < 0 {
		return 0, fmt.Errorf("no pong from %s", addr)
	}
	return best, nil
}
