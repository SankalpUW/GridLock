package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"
)

// liveness is how long a region stays eligible after its last heartbeat.
// Heartbeats arrive every second, so three misses marks a region dead —
// the same signal that triggers client failover.
const liveness = 3 * time.Second

// Placement scoring weights. RTT is measured by the client in milliseconds;
// load converts to "equivalent milliseconds" so the two trade off directly:
// one occupied slot costs the same as 15ms of ping, and a region whose p99
// tick time exceeds half its tick budget is heavily penalized (it is about
// to start stuttering for everyone on it).
const (
	msPerPlayer    = 15.0
	tickBudgetMs   = 1000.0 / 30
	overloadFactor = 10.0
)

type regionState struct {
	hb       Heartbeat
	lastSeen time.Time
	// pending counts players assigned here since the last heartbeat.
	// Heartbeat player counts are up to a second stale, so without this a
	// burst of joins all lands on the same region (each one scored
	// against the same stale count). Each heartbeat resets it: by then
	// the assigned players either show up in the count or never joined.
	pending int
}

// Server is the matchmaker.
type Server struct {
	log *log.Logger

	mu      sync.Mutex
	regions map[string]*regionState
}

func NewServer() *Server {
	return &Server{
		log:     log.New(log.Writer(), "[gateway] ", log.LstdFlags|log.Lmsgprefix),
		regions: make(map[string]*regionState),
	}
}

// Handler returns the gateway's HTTP API (exposed for tests).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /heartbeat", s.handleHeartbeat)
	mux.HandleFunc("GET /regions", s.handleRegions)
	mux.HandleFunc("POST /assign", s.handleAssign)
	return mux
}

// Run serves the gateway HTTP API until ctx is cancelled.
func (s *Server) Run(ctx context.Context, addr string) error {
	srv := &http.Server{Addr: addr, Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.Shutdown(shutdownCtx)
	}()
	s.log.Printf("listening on %s", addr)
	err := srv.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

func (s *Server) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var hb Heartbeat
	if err := json.NewDecoder(r.Body).Decode(&hb); err != nil || hb.Name == "" || hb.UDPAddr == "" {
		http.Error(w, "bad heartbeat", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	st, known := s.regions[hb.Name]
	if !known {
		st = &regionState{}
		s.regions[hb.Name] = st
	}
	wasLive := known && time.Since(st.lastSeen) < liveness
	st.hb = hb
	st.lastSeen = time.Now()
	st.pending = 0
	s.mu.Unlock()
	if !wasLive {
		s.log.Printf("region %s is up (%s, %d/%d players)", hb.Name, hb.UDPAddr, hb.Players, hb.Capacity)
	}
	w.WriteHeader(http.StatusOK)
}

// live returns the currently live regions.
func (s *Server) live() []RegionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	out := make([]RegionInfo, 0, len(s.regions))
	for _, st := range s.regions {
		if now.Sub(st.lastSeen) >= liveness {
			continue
		}
		out = append(out, RegionInfo{
			Name:      st.hb.Name,
			UDPAddr:   st.hb.UDPAddr,
			Players:   st.hb.Players,
			Capacity:  st.hb.Capacity,
			TickP99Ms: st.hb.TickP99Ms,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (s *Server) handleRegions(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, s.live())
}

// handleAssign is the load balancer: it combines the client's measured RTTs
// with server-reported load into one score and places the player on the
// cheapest region. A nearby-but-busy region loses to a slightly-farther
// idle one — exactly the tradeoff a real matchmaker makes.
func (s *Server) handleAssign(w http.ResponseWriter, r *http.Request) {
	var req AssignRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad assign request", http.StatusBadRequest)
		return
	}
	excluded := make(map[string]bool, len(req.Exclude))
	for _, name := range req.Exclude {
		excluded[name] = true
	}

	s.mu.Lock()
	var best *AssignResponse
	var bestState *regionState
	now := time.Now()
	for _, st := range s.regions {
		region := st.hb
		if now.Sub(st.lastSeen) >= liveness || excluded[region.Name] {
			continue
		}
		rtt, pinged := req.RTTsMs[region.Name]
		if !pinged {
			continue // client couldn't reach it; don't place them there
		}
		occupancy := region.Players + st.pending
		if region.Capacity > 0 && occupancy >= region.Capacity {
			continue
		}
		loadMs := msPerPlayer * float64(occupancy)
		overloadMs := 0.0
		if over := region.TickP99Ms - tickBudgetMs/2; over > 0 {
			overloadMs = overloadFactor * over
		}
		score := rtt + loadMs + overloadMs
		if best == nil || score < best.Score {
			best = &AssignResponse{
				Name:    region.Name,
				UDPAddr: region.UDPAddr,
				Score:   score,
				Reason: fmt.Sprintf("score %.1f = rtt %.1fms + load %.0fms (%d players) + overload %.0fms",
					score, rtt, loadMs, occupancy, overloadMs),
			}
			bestState = st
		}
	}
	if best != nil {
		bestState.pending++
	}
	s.mu.Unlock()
	if best == nil {
		http.Error(w, "no eligible region", http.StatusServiceUnavailable)
		return
	}
	name := req.PlayerName
	if name == "" {
		name = "player"
	}
	s.log.Printf("assign %s -> %s (%s)", name, best.Name, best.Reason)
	writeJSON(w, best)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}
