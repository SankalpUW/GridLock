// Command gateway runs the gridlock matchmaker: region servers heartbeat
// their load to it and clients ask it for latency+load-aware placement.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"

	"gridlock/internal/gateway"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8000", "HTTP listen address")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := gateway.NewServer().Run(ctx, *listen); err != nil {
		log.Fatal(err)
	}
}
