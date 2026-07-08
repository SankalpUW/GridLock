// Command netctl is the operator CLI for a region server's admin API:
// live network impairment, region partitioning, and stats.
//
//	netctl -admin 127.0.0.1:8101 stats
//	netctl -admin 127.0.0.1:8101 lag alice -delay 250 -jitter 40 -loss 5
//	netctl -admin 127.0.0.1:8101 lag all -delay 100
//	netctl -admin 127.0.0.1:8101 clear alice
//	netctl -admin 127.0.0.1:8101 partition eu-west
//	netctl -admin 127.0.0.1:8101 heal eu-west
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"gridlock/internal/server"
)

func usage() {
	fmt.Fprintf(os.Stderr, `usage: netctl -admin host:port <command>

commands:
  stats                                  show region stats
  lag <target> [-delay ms] [-jitter ms] [-loss pct]
                                         impair a player, "all", "peer:<region>", or ip:port
  clear <target>                         remove impairment
  partition <peer-region>                cut the link to a peer region
  heal <peer-region>                     restore the link
`)
	os.Exit(2)
}

func main() {
	admin := flag.String("admin", "127.0.0.1:8101", "region server admin address")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	base := "http://" + *admin

	switch args[0] {
	case "stats":
		get(base + "/stats")
	case "lag":
		if len(args) < 2 {
			usage()
		}
		fs := flag.NewFlagSet("lag", flag.ExitOnError)
		req := server.NetsimRequest{Target: args[1]}
		fs.IntVar(&req.DelayMs, "delay", 0, "added round-trip delay (ms)")
		fs.IntVar(&req.JitterMs, "jitter", 0, "added round-trip jitter (ms)")
		fs.Float64Var(&req.LossPct, "loss", 0, "packet loss (%, per direction)")
		fs.Parse(args[2:])
		post(base+"/netsim", req)
	case "clear":
		if len(args) != 2 {
			usage()
		}
		post(base+"/netsim", server.NetsimRequest{Target: args[1]})
	case "partition":
		if len(args) != 2 {
			usage()
		}
		post(base+"/partition", server.PartitionRequest{Peer: args[1]})
	case "heal":
		if len(args) != 2 {
			usage()
		}
		post(base+"/partition", server.PartitionRequest{Peer: args[1], Heal: true})
	default:
		usage()
	}
}

var httpc = &http.Client{Timeout: 3 * time.Second}

func get(url string) {
	resp, err := httpc.Get(url)
	dump(resp, err)
}

func post(url string, body any) {
	b, _ := json.Marshal(body)
	resp, err := httpc.Post(url, "application/json", bytes.NewReader(b))
	dump(resp, err)
}

func dump(resp *http.Response, err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	os.Stdout.Write(body)
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "\nHTTP %s\n", resp.Status)
		os.Exit(1)
	}
}
