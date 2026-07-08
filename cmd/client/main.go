// Command client is the interactive terminal client.
//
// Direct connection:
//
//	client -server 127.0.0.1:7101 -name alice
//
// Via the gateway (latency+load-aware placement, automatic failover):
//
//	client -gateway http://127.0.0.1:8000 -name alice
//
// Simulate a bad connection locally (no netctl needed):
//
//	client -server 127.0.0.1:7101 -name bob -lag 250 -jitter 40 -loss 5
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"

	"gridlock/internal/client"
)

func main() {
	var cfg client.Config
	var gatewayURL string
	var noPrediction, noInterp bool

	flag.StringVar(&cfg.ServerAddr, "server", "", "region server address (host:port)")
	flag.StringVar(&gatewayURL, "gateway", "", "gateway base URL (overrides -server)")
	flag.StringVar(&cfg.Name, "name", "", "player name (max 12 chars)")
	flag.BoolVar(&noPrediction, "no-prediction", false, "start with client-side prediction off")
	flag.BoolVar(&noInterp, "no-interp", false, "start with entity interpolation off")
	flag.IntVar(&cfg.InterpExtraMs, "interp-ms", 100, "interpolation jitter headroom in ms")
	flag.IntVar(&cfg.Local.DelayMs, "lag", 0, "simulate added round-trip latency (ms)")
	flag.IntVar(&cfg.Local.JitterMs, "jitter", 0, "simulate added round-trip jitter (ms)")
	flag.Float64Var(&cfg.Local.LossPct, "loss", 0, "simulate packet loss (%, per direction)")
	flag.Parse()

	cfg.Prediction = !noPrediction
	cfg.Interp = !noInterp
	if cfg.Name == "" {
		cfg.Name = fmt.Sprintf("p%03d", rand.IntN(1000))
	}
	if gatewayURL == "" && cfg.ServerAddr == "" {
		fmt.Fprintln(os.Stderr, "need -server or -gateway")
		flag.Usage()
		os.Exit(2)
	}
	if gatewayURL != "" {
		sel := &client.GatewaySelector{
			BaseURL:    gatewayURL,
			PlayerName: cfg.Name,
			Logf: func(format string, args ...any) {
				fmt.Fprintf(os.Stderr, format+"\n", args...)
			},
		}
		cfg.Reselect = sel.Select
	}

	terminal, err := client.OpenTerminal()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	renderer := client.NewRenderer(os.Stdout)
	// Restore the terminal no matter how we exit: normal return, error,
	// or panic. A raw-mode terminal left behind is unusable.
	restore := func() {
		renderer.Teardown()
		terminal.Close()
	}
	defer restore()
	defer func() {
		if r := recover(); r != nil {
			restore()
			panic(r)
		}
	}()

	cfg.Renderer = renderer.Draw
	engine := client.NewEngine(cfg)
	go client.ReadKeys(engine.Keys)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	renderer.Setup()
	if err := engine.Run(ctx); err != nil {
		restore()
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
