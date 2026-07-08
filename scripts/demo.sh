#!/bin/sh
# Launches the full gridlock federation locally: gateway + three peered
# region servers + bots, backgrounded into one process group.
#
#   sh scripts/demo.sh          # start everything (Ctrl-C stops it all)
#
# Then join from other terminals:
#   bin/client -gateway http://127.0.0.1:8000 -name you
#   bin/client -gateway http://127.0.0.1:8000 -name laggy -lag 250 -jitter 40 -loss 5
set -e
cd "$(dirname "$0")/.."

echo "building..."
go build -o bin/ ./cmd/...

GATEWAY=http://127.0.0.1:8000
trap 'kill 0' INT TERM EXIT

bin/gateway -listen 127.0.0.1:8000 &
bin/server -region us-east  -region-id 0 -listen 127.0.0.1:7101 -admin 127.0.0.1:8101 \
    -gateway $GATEWAY -peers "eu-west@127.0.0.1:7102,ap-south@127.0.0.1:7103" &
bin/server -region eu-west  -region-id 1 -listen 127.0.0.1:7102 -admin 127.0.0.1:8102 \
    -gateway $GATEWAY -peers "us-east@127.0.0.1:7101,ap-south@127.0.0.1:7103" &
bin/server -region ap-south -region-id 2 -listen 127.0.0.1:7103 -admin 127.0.0.1:8103 \
    -gateway $GATEWAY -peers "us-east@127.0.0.1:7101,eu-west@127.0.0.1:7102" &

sleep 2  # let regions heartbeat in before bots ask for placement
bin/bot -gateway $GATEWAY -count 6 &

echo
echo "federation up. join with:"
echo "  bin/client -gateway $GATEWAY -name you"
echo "  bin/client -gateway $GATEWAY -name laggy -lag 250 -jitter 40 -loss 5"
echo "Ctrl-C stops everything."
wait
