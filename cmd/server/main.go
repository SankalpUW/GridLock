// Command server runs one gridlock region server.
//
// A three-region local federation looks like:
//
//	server -region us-east -region-id 0 -listen :7101 -admin 127.0.0.1:8101 -gateway http://127.0.0.1:8000 -peers "eu-west@127.0.0.1:7102,ap-south@127.0.0.1:7103"
//	server -region eu-west -region-id 1 -listen :7102 -admin 127.0.0.1:8102 -gateway http://127.0.0.1:8000 -peers "us-east@127.0.0.1:7101,ap-south@127.0.0.1:7103"
//	server -region ap-south -region-id 2 -listen :7103 -admin 127.0.0.1:8103 -gateway http://127.0.0.1:8000 -peers "us-east@127.0.0.1:7101,eu-west@127.0.0.1:7102"
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"

	"gridlock/internal/protocol"
	"gridlock/internal/server"
)

func main() {
	var cfg server.Config
	var regionID, maxPlayers, snapEvery int
	var peers string

	flag.StringVar(&cfg.RegionName, "region", "local", "region name")
	flag.IntVar(&regionID, "region-id", 0, fmt.Sprintf("unique region id, 0..%d", protocol.MaxRegions-1))
	flag.StringVar(&cfg.ListenAddr, "listen", ":7101", "UDP listen address for game traffic")
	flag.StringVar(&cfg.Advertise, "advertise", "", "UDP address clients dial (default 127.0.0.1:<listen port>)")
	flag.StringVar(&cfg.AdminAddr, "admin", "127.0.0.1:8101", "HTTP admin address (netctl talks to this)")
	flag.StringVar(&cfg.GatewayURL, "gateway", "", "gateway base URL for heartbeats (optional)")
	flag.StringVar(&peers, "peers", "", "peer regions: name@host:port, comma separated")
	flag.IntVar(&snapEvery, "snap-every", 2, "send a snapshot every N ticks")
	flag.IntVar(&maxPlayers, "max-players", protocol.MaxPlayersPerRegion, "player capacity")
	flag.Parse()

	if regionID < 0 || regionID >= protocol.MaxRegions {
		log.Fatalf("region-id must be 0..%d", protocol.MaxRegions-1)
	}
	cfg.RegionID = uint8(regionID)
	cfg.SnapEvery = snapEvery
	cfg.MaxPlayers = maxPlayers

	if peers != "" {
		for _, spec := range strings.Split(peers, ",") {
			name, addr, ok := strings.Cut(strings.TrimSpace(spec), "@")
			if !ok {
				log.Fatalf("bad peer %q, want name@host:port", spec)
			}
			cfg.Peers = append(cfg.Peers, server.PeerConfig{Name: name, Addr: addr})
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := server.New(cfg).Run(ctx); err != nil {
		log.Fatal(err)
	}
}
