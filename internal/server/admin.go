package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"gridlock/internal/gateway"
	"gridlock/internal/netsim"
)

// The admin API is the operator's control plane, driven by the netctl CLI:
// live latency/jitter/loss injection per player or peer link, region
// partitioning, and stats. JSON over HTTP: this path is low-rate and worth
// keeping curl-able.

// NetsimRequest sets the impairment for a target: a player name, "all"
// (wildcard for clients without a specific rule), "peer:<region>", or a raw
// "ip:port".
type NetsimRequest struct {
	Target string `json:"target"`
	netsim.Rule
}

// PartitionRequest cuts (or heals) the link to a peer region.
type PartitionRequest struct {
	Peer string `json:"peer"`
	Heal bool   `json:"heal"`
}

// StatsPlayer, StatsPeer and Stats form the /stats response.
type StatsPlayer struct {
	ID    uint8   `json:"id"`
	Name  string  `json:"name"`
	Addr  string  `json:"addr"`
	Cells int     `json:"cells"`
	X     float32 `json:"x"`
	Y     float32 `json:"y"`
}

type StatsPeer struct {
	Name        string `json:"name"`
	Addr        string `json:"addr"`
	LastHeardMs int64  `json:"last_heard_ms"` // -1 if never heard
	Partitioned bool   `json:"partitioned"`
}

type Stats struct {
	Region        string                 `json:"region"`
	RegionID      uint8                  `json:"region_id"`
	Tick          uint32                 `json:"tick"`
	Advertise     string                 `json:"advertise"`
	Players       []StatsPlayer          `json:"players"`
	TickP99Ms     float64                `json:"tick_p99_ms"`
	EventsDropped uint64                 `json:"events_dropped"`
	Peers         []StatsPeer            `json:"peers"`
	NetsimRules   map[string]netsim.Rule `json:"netsim_rules"`
	NetsimDropped uint64                 `json:"netsim_dropped"`
	NetsimDelayed uint64                 `json:"netsim_delayed"`
}

func (s *Server) serveAdmin(ctx context.Context) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stats", s.adminStats)
	mux.HandleFunc("POST /netsim", s.adminNetsim)
	mux.HandleFunc("POST /partition", s.adminPartition)

	srv := &http.Server{Addr: s.cfg.AdminAddr, Handler: mux}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		s.log.Printf("admin server: %v", err)
	}
}

func (s *Server) adminStats(w http.ResponseWriter, _ *http.Request) {
	var st Stats
	s.do(func(sv *Server) {
		scores := sv.grid.Scores()
		st = Stats{
			Region:        sv.cfg.RegionName,
			RegionID:      sv.cfg.RegionID,
			Tick:          sv.tick,
			Advertise:     sv.cfg.Advertise,
			TickP99Ms:     float64(sv.tickP99().Nanoseconds()) / 1e6,
			EventsDropped: sv.dropEvents.Load(),
			NetsimRules:   sv.cond.Rules(),
		}
		st.NetsimDropped, st.NetsimDelayed = sv.cond.Stats()
		for _, sess := range sv.sessions {
			st.Players = append(st.Players, StatsPlayer{
				ID: sess.id, Name: sess.name, Addr: sess.key,
				Cells: scores[sess.id], X: sess.pos.X, Y: sess.pos.Y,
			})
		}
		for _, p := range sv.peers {
			sp := StatsPeer{Name: p.cfg.Name, Addr: p.addr.String(), Partitioned: p.partitioned, LastHeardMs: -1}
			if !p.lastHeard.IsZero() {
				sp.LastHeardMs = time.Since(p.lastHeard).Milliseconds()
			}
			st.Peers = append(st.Peers, sp)
		}
	})
	writeJSON(w, st)
}

func (s *Server) adminNetsim(w http.ResponseWriter, r *http.Request) {
	var req NetsimRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.LossPct < 0 || req.LossPct > 100 || req.DelayMs < 0 || req.JitterMs < 0 {
		http.Error(w, "delay/jitter must be >= 0 and loss in [0,100]", http.StatusBadRequest)
		return
	}
	var key, errMsg string
	s.do(func(sv *Server) {
		key, errMsg = sv.resolveTarget(req.Target)
	})
	if errMsg != "" {
		http.Error(w, errMsg, http.StatusNotFound)
		return
	}
	s.cond.SetRule(key, req.Rule)
	s.log.Printf("netsim: %s (%s) -> +%dms rtt, +%dms jitter, %.1f%% loss",
		req.Target, key, req.DelayMs, req.JitterMs, req.LossPct)
	writeJSON(w, map[string]string{"target": req.Target, "applied_to": key})
}

// resolveTarget maps a human target name to a conditioner rule key.
// Runs on the tick loop (reads sessions/peers).
func (s *Server) resolveTarget(target string) (key, errMsg string) {
	switch {
	case target == "":
		return "", "empty target"
	case target == "all":
		return netsim.Wildcard, ""
	case strings.HasPrefix(target, "peer:"):
		name := strings.TrimPrefix(target, "peer:")
		for _, p := range s.peers {
			if p.cfg.Name == name {
				return p.addr.String(), ""
			}
		}
		return "", fmt.Sprintf("unknown peer %q", name)
	}
	for _, sess := range s.sessions {
		if sess.name == target {
			return sess.key, ""
		}
	}
	// Fall back to a raw address.
	if _, err := net.ResolveUDPAddr("udp4", target); err == nil && strings.Contains(target, ":") {
		return target, ""
	}
	return "", fmt.Sprintf("no player, peer, or address matches %q", target)
}

func (s *Server) adminPartition(w http.ResponseWriter, r *http.Request) {
	var req PartitionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var found bool
	s.do(func(sv *Server) {
		for _, p := range sv.peers {
			if p.cfg.Name == req.Peer {
				found = true
				p.partitioned = !req.Heal
				if req.Heal {
					sv.cond.SetRule(p.addr.String(), netsim.Rule{})
				} else {
					sv.cond.SetRule(p.addr.String(), netsim.Rule{LossPct: 100})
				}
			}
		}
	})
	if !found {
		http.Error(w, fmt.Sprintf("unknown peer %q", req.Peer), http.StatusNotFound)
		return
	}
	verb := "partitioned from"
	if req.Heal {
		verb = "healed with"
	}
	s.log.Printf("admin: %s peer %s", verb, req.Peer)
	writeJSON(w, map[string]any{"peer": req.Peer, "healed": req.Heal})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}

// heartbeatLoop reports this region's load to the gateway once a second.
func (s *Server) heartbeatLoop(ctx context.Context) {
	client := &http.Client{Timeout: 2 * time.Second}
	url := strings.TrimSuffix(s.cfg.GatewayURL, "/") + "/heartbeat"
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	healthy := true // assume, so the first failure logs
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hb := gateway.Heartbeat{
				Name:      s.cfg.RegionName,
				UDPAddr:   s.cfg.Advertise,
				AdminAddr: s.cfg.AdminAddr,
				Players:   int(s.statPlayers.Load()),
				Capacity:  s.cfg.MaxPlayers,
				TickP99Ms: float64(s.statP99Ns.Load()) / 1e6,
			}
			body, _ := json.Marshal(hb)
			resp, err := client.Post(url, "application/json", bytes.NewReader(body))
			if err == nil {
				resp.Body.Close()
			}
			ok := err == nil && resp.StatusCode == http.StatusOK
			if ok != healthy {
				if ok {
					s.log.Printf("gateway heartbeat restored")
				} else {
					s.log.Printf("gateway heartbeat failing: %v", err)
				}
				healthy = ok
			}
		}
	}
}
