# gridlock

A multi-region, server-authoritative multiplayer game backend — in the terminal.

Players move around a shared arena and paint territory, in real time, from
plain terminal windows. Underneath is the actual project: the netcode and
distributed-systems machinery that makes real-time multiplayer work when
players are hundreds of milliseconds apart — and a built-in network
simulator so you can *watch* each technique earn its keep, deterministically,
on one laptop.

```
                       ┌───────────────┐
      players ───────► │    gateway    │  latency + load aware placement,
                       │ (matchmaker)  │  liveness, failover           HTTP/JSON
                       └───────┬───────┘
             ┌─────────────────┼─────────────────┐         heartbeats (1 Hz)
       ┌─────▼─────┐     ┌─────▼─────┐     ┌─────▼─────┐
       │  us-east  │     │  eu-west  │     │  ap-south │   authoritative 30 Hz
       │  region   │◄───►│  region   │◄───►│  region   │   simulation per region
       └─────┬─────┘     └─────┬─────┘     └─────┬─────┘
             │    CRDT territory replication     │          binary UDP
             │   (op push + anti-entropy sweep)  │
        ┌────▼────┐       ┌────▼────┐       ┌────▼────┐
        │ clients │       │ clients │       │ clients │    prediction, reconciliation,
        └─────────┘       └─────────┘       └─────────┘    interpolation, failover
```

Built in Go with two dependencies (`x/term`, `x/sys` — raw terminal mode).
Everything else — wire protocol, CRDTs, network conditioner, netcode — is
implemented from scratch, because implementing it is the point.

## What it demonstrates

**Concurrency.** Each region server runs a fixed 30 Hz tick loop that owns
*all* game state — sessions, grid, replication buffers — with zero locks.
Network receive, netsim timers, and the admin API run on other goroutines and
communicate with the loop through one event channel ("share memory by
communicating"). Tick overruns are measured (p99) and reported to the
matchmaker, so an overloaded server is a *load-balancing input*, not just a
log line. The client engine mirrors the pattern: one goroutine owns
everything; sockets and the keyboard feed channels.

**Distributed systems.** Multiple region servers federate. Player movement is
server-authoritative *per region* (classic netcode), but painted territory is
a **CRDT replicated across all regions**: a last-writer-wins register per
cell, ordered by **hybrid logical clocks** (Wall, Logical, NodeID — a total
order, so every replica resolves every conflict identically). Two replication
paths cooperate: immediate op-push for latency, and a continuous anti-entropy
sweep that repairs any loss — including full partitions — with zero
bookkeeping, because LWW merge is commutative, associative, and idempotent.
Regions accept writes during a partition (AP under CAP) and provably converge
on heal; the integration suite asserts byte-identical replicas.

**Load balancing.** The gateway places players by *score* = measured RTT +
occupancy cost + tick-time overload penalty, so a nearby-but-busy region
loses to a slightly-farther idle one. Clients measure their own RTT to every
region with UDP pings; servers report load via heartbeats. Placement
reservations prevent the thundering-herd on stale heartbeats, three missed
heartbeats mark a region dead, and clients whose region goes silent fail over
through the gateway automatically — territory intact, because the CRDT
already lives everywhere.

**Netcode.** The parts of multiplayer people ask about in interviews,
implemented and toggleable at runtime:

- *Client-side prediction* — your own movement is applied locally the instant
  you press a key; the server stays authoritative.
- *Reconciliation (rewind & replay)* — every snapshot tells the client the
  last input the server applied and where that left it; the client compares
  against its prediction history, and on mismatch rewinds to the
  authoritative state and replays unacknowledged inputs. Movement is
  simulated by *consumed input commands*, not wall-clock ticks, so with no
  packet loss the prediction is **bit-exact** (a test asserts zero
  corrections on a clean network — the HUD counts them live).
- *Entity interpolation* — remote players render ~100 ms in the past,
  interpolated between snapshots on a self-clocked timeline, so they glide
  instead of teleporting.
- *Delta-compressed snapshots* — each client acks the last tick it applied;
  the server sends only cell changes since that ack (a ring buffer of recent
  changes), falling back to a full keyframe when the client is too far
  behind. Input packets carry the last 8 inputs redundantly, so one lost
  datagram almost never loses an input.

**The network simulator is the demo engine.** Every packet through a server
passes a per-endpoint conditioner: added delay, jitter (which reorders, like
a real congested link), and loss — adjustable *live* per player or per peer
link via `netctl`, with partitions as a special case. This is how real
netcode teams test, and it makes every scenario below reproducible.

## Quickstart

Requires Go 1.22+. From the repo root:

```
go build -o bin/ ./cmd/...
```

Single machine, single region, two players (two terminals):

```
bin/server -region local
bin/client -server 127.0.0.1:7101 -name alice     # terminal 1
bin/client -server 127.0.0.1:7101 -name bob       # terminal 2
```

Move with WASD (or arrows), space to stop, `q` to quit. Runtime toggles:
`p` prediction, `i` interpolation, `g` ghost (shows the server's
authoritative position under your predicted one).

Full three-region federation + gateway + bots:

```
powershell scripts/demo.ps1        # Windows
sh scripts/demo.sh                 # macOS / Linux
bin/client -gateway http://127.0.0.1:8000 -name you
```

## The demo script

Everything below runs on one machine and is worth doing in front of an
audience. Full setup: `scripts/demo.ps1`, then join clients via the gateway.

**1. Same game, wildly different pings.** Start two clients, one clean, one
awful — the second one is still perfectly playable:

```
bin/client -gateway http://127.0.0.1:8000 -name alice
bin/client -gateway http://127.0.0.1:8000 -name bob -lag 250 -jitter 40 -loss 5
```

Both HUDs show live RTT, jitter, measured loss, and how many times
reconciliation had to correct the prediction.

**2. Toggle the tech off — the money shot.** In bob's laggy client press `p`
(prediction off): every keypress now takes a full round trip to matter, and
you *feel* 250 ms. Press `p` again — instant response returns, while the `g`
ghost shows the server trailing behind your predicted position. Press `i`
(interpolation off): other players teleport between snapshots; on again, they
glide. That before/after is the whole argument for netcode, live.

**3. Turn the pain up while they play.** Impair anyone from a third terminal,
no restarts:

```
bin/netctl -admin 127.0.0.1:8101 lag alice -delay 400 -jitter 80 -loss 10
bin/netctl -admin 127.0.0.1:8101 stats
bin/netctl -admin 127.0.0.1:8101 clear alice
```

Watch alice's HUD degrade gracefully — corrections tick up, motion stays
coherent — then recover.

**4. Partition two regions, then heal them.** Players in different regions
keep painting during the partition (writes never block on the WAN), the maps
diverge, and on heal they converge to the identical map — steal-conflicts
resolved the same way on every replica by HLC order:

```
bin/netctl -admin 127.0.0.1:8101 partition eu-west
bin/netctl -admin 127.0.0.1:8101 stats        # peer last_heard_ms climbing
bin/netctl -admin 127.0.0.1:8101 heal eu-west
```

**5. Kill a region mid-game.** Ctrl-C a region server whose players are
painting. Within ~3 seconds the gateway marks it dead, its clients re-run
placement (excluding the corpse), reconnect to a surviving region, and the
territory is still there — it was replicated all along.

**6. Load-aware placement.** Fill one region with bots
(`bin/bot -server 127.0.0.1:7101 -count 8`), then join via the gateway: the
assignment log shows the RTT-vs-load arithmetic choosing the emptier region.

## Design notes

**Why split authority (server-authoritative movement, CRDT territory)?**
Continuous state with high-rate conflicting writes (positions, collisions)
wants a single authority per arena — that's the classic game-server model,
and it's why each region is authoritative for its own players. Territory is
different: it must be *one world-wide map* written from every region, and
making cross-region paints wait on a WAN round trip would defeat the point of
regional servers. A per-cell LWW register is a legitimately good CRDT fit —
commutative merge, tiny state, and "last writer wins" is also the *game
rule*, so the conflict semantics are honest. Cross-region avatars don't
render (position streams stay regional); the replicated artifact is the map.

**Why UDP + a binary protocol?** Game state is real-time: a retransmitted
stale snapshot is worse than the next fresh one (head-of-line blocking is why
TCP is wrong here). Loss is handled semantically instead — inputs by
redundant send, grid state by ack-based deltas + keyframes, everything else
by periodic re-send. Every packet fits in one datagram (≤1200 B) so nothing
fragments; a full-grid keyframe is 960 owner bytes. Control planes (gateway,
admin) are HTTP/JSON on purpose: low-rate, curl-able, debuggable.

**Why is prediction bit-exact?** The movement step lives in one pure package
(`internal/game`) compiled into both binaries, uses float32 like the wire
format, fixed per-tick deltas, and — critically — the server moves players
only when it *consumes an input command*, one step per command. However
inputs are delayed or batched by the network, both sides apply the same
commands to the same state. Corrections happen only when inputs are truly
lost (beyond the redundancy window) or the server skips ahead — which is
exactly what reconciliation is for, and the HUD counts them so you can see
it working (or press `p` and see what life without it feels like).

**Interpolation timeline.** The client self-clocks against snapshot arrival:
an estimated "receive edge" advances at tick rate and is nudged toward the
newest received tick, and remote players render `snapEvery + ~100ms` behind
it — far enough that a pair of bracketing snapshots almost always exists,
close enough to feel live. No absolute clock sync required.

**Failure handling, precisely.** Session timeout 5 s (server side); gateway
liveness 3 missed heartbeats; client failover after 3 s of snapshot silence;
anti-entropy sweeps the full grid roughly once per second per peer. A
recovering or rejoining client is just "a client whose ack is stale": it gets
a keyframe, because catch-up and join are the same code path.

**One fencepost worth confessing.** Peer merges arrive between ticks, after
that tick's snapshots may already be acked; recording them at the current
tick made repaired territory invisible to up-to-date clients forever. They're
recorded at `tick+1`. The partition/heal integration test exists because it
caught this.

## Testing

```
go test ./...
```

- **Unit**: protocol round-trips (including truncation fuzzing per byte),
  HLC monotonicity under a clock that runs *backwards*, CRDT convergence
  under random op orders/duplication/interleaved anti-entropy, conditioner
  loss/delay/direction semantics, delta-ring eviction → keyframe fallback,
  input buffering (gaps, duplicates, backlog bounds).
- **Integration** (`internal/integration`): real servers + headless client
  engines over loopback UDP — gameplay end-to-end, zero prediction
  corrections on a clean network, cross-region CRDT replication, partition →
  concurrent writes → heal → byte-identical replicas, gateway load-aware
  placement, and kill-a-region client failover.

## Layout

```
cmd/server      region server binary        internal/protocol   binary wire format + codec
cmd/client      terminal client             internal/game       pure deterministic simulation
cmd/gateway     matchmaker                  internal/crdt       HLC + LWW grid
cmd/bot         headless load generator     internal/netsim     per-endpoint network conditioner
cmd/netctl      admin CLI                   internal/server     tick loop, sessions, replication, admin
scripts/        demo launchers              internal/client     prediction, interpolation, renderer
                                            internal/gateway    heartbeats, scoring, liveness
```

## Roadmap

- Interest management (spatial hashing) so snapshot size scales with what a
  client can see, not world size — the current arena fits in one packet, so
  it would be speculative complexity today.
- Adaptive interpolation delay driven by measured jitter (the plumbing — live
  jitter estimates — already exists).
- Lag-compensated hit detection (server-side rewind) if a shooting mechanic
  is added: the snapshot history buffer is already the data structure needed.
- Multiple arenas per region process; the tick loop is already per-arena
  state, so this is mostly routing.
