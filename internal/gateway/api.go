// Package gateway implements the matchmaker: region servers heartbeat their
// load to it, and clients ask it which region to join.
//
// Control plane vs data plane: the gateway and admin endpoints speak
// HTTP+JSON (low rate, debuggability matters), while all game traffic is
// binary UDP (high rate, latency matters).
package gateway

// Heartbeat is POSTed by each region server every second.
type Heartbeat struct {
	Name      string  `json:"name"`
	UDPAddr   string  `json:"udp_addr"`   // address clients dial for game traffic
	AdminAddr string  `json:"admin_addr"` // region's admin HTTP endpoint
	Players   int     `json:"players"`
	Capacity  int     `json:"capacity"`
	TickP99Ms float64 `json:"tick_p99_ms"`
}

// RegionInfo describes one live region to clients (GET /regions).
type RegionInfo struct {
	Name      string  `json:"name"`
	UDPAddr   string  `json:"udp_addr"`
	Players   int     `json:"players"`
	Capacity  int     `json:"capacity"`
	TickP99Ms float64 `json:"tick_p99_ms"`
}

// AssignRequest asks the gateway to place a player. The client measures its
// own RTT to every live region (UDP pings) and reports the results; the
// gateway combines RTT with load, which it observes from heartbeats.
type AssignRequest struct {
	PlayerName string             `json:"player_name"`
	RTTsMs     map[string]float64 `json:"rtts_ms"`
	Exclude    []string           `json:"exclude,omitempty"` // regions the client knows are dead
}

// AssignResponse is the gateway's placement decision.
type AssignResponse struct {
	Name    string  `json:"name"`
	UDPAddr string  `json:"udp_addr"`
	Score   float64 `json:"score"`
	Reason  string  `json:"reason"` // human-readable scoring breakdown for the demo
}
