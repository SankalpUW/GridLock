// Command bot runs headless load-generation clients: full netcode (inputs,
// prediction, acks), no rendering. Useful for filling regions during demos
// and for load tests.
//
//	bot -gateway http://127.0.0.1:8000 -count 8
//	bot -server 127.0.0.1:7101 -count 4 -lag 150
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"time"

	"gridlock/internal/client"
)

func main() {
	var base client.Config
	var gatewayURL, prefix string
	var count int

	flag.StringVar(&base.ServerAddr, "server", "", "region server address (host:port)")
	flag.StringVar(&gatewayURL, "gateway", "", "gateway base URL (overrides -server)")
	flag.StringVar(&prefix, "prefix", "bot", "bot name prefix")
	flag.IntVar(&count, "count", 4, "number of bots")
	flag.IntVar(&base.Local.DelayMs, "lag", 0, "simulate added round-trip latency (ms)")
	flag.IntVar(&base.Local.JitterMs, "jitter", 0, "simulate added round-trip jitter (ms)")
	flag.Float64Var(&base.Local.LossPct, "loss", 0, "simulate packet loss (%, per direction)")
	flag.Parse()

	if gatewayURL == "" && base.ServerAddr == "" {
		fmt.Fprintln(os.Stderr, "need -server or -gateway")
		flag.Usage()
		os.Exit(2)
	}
	base.Headless = true
	base.Prediction = true
	base.Interp = true

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		cfg := base
		cfg.Name = fmt.Sprintf("%s%d", prefix, i+1)
		if gatewayURL != "" {
			sel := &client.GatewaySelector{BaseURL: gatewayURL, PlayerName: cfg.Name}
			cfg.Reselect = sel.Select
		}
		engine := client.NewEngine(cfg)

		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			if err := engine.Run(ctx); err != nil && ctx.Err() == nil {
				log.Printf("%s: %v", name, err)
			}
		}(cfg.Name)

		// Random-walk AI: hold a heading for a while, then turn or stop.
		wg.Add(1)
		go func(e *client.Engine) {
			defer wg.Done()
			headings := []byte{'w', 'a', 's', 'd', 'w', 'a', 's', 'd', ' '}
			for {
				select {
				case <-ctx.Done():
					return
				case <-time.After(time.Duration(400+rand.IntN(1100)) * time.Millisecond):
					e.Keys <- headings[rand.IntN(len(headings))]
				}
			}
		}(engine)

		// Stagger joins so a bot fleet doesn't arrive as one thundering herd.
		time.Sleep(150 * time.Millisecond)
	}
	log.Printf("%d bots running; Ctrl-C to stop", count)
	wg.Wait()
}
