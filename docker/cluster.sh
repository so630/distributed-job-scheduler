#!/bin/sh
# runs the scheduler, workers and clients in separate containers on one private network, like separate machines
# usage: sh docker/cluster.sh <build|up|client|logs|kill|pause|unpause|drain|cut|heal|ps|down> [name]
set -u

# docker by default, podman if that is what this machine has, override with ENGINE=podman
ENGINE=${ENGINE:-$(command -v docker >/dev/null 2>&1 && echo docker || echo podman)}
IMAGE=${IMAGE:-osn-cluster}
NETWORK=osn-net
SUBNET=172.28.5.0/24
SCHEDULER_IP=172.28.5.10
PORT=${PORT:-8080}
SCHEDULER_ARGS=${SCHEDULER_ARGS:-"$PORT PRIORITY"}
WORKER_ARGS=${WORKER_ARGS:-"-cores 2 -ram 1024"}
WORKERS=${WORKERS:-2}

# fixed addresses so the fallback ip is known in advance, discovery still runs first
worker_ip() { echo "172.28.5.$((20 + $1))"; }

start_worker() {
    n=$1
    $ENGINE run -d --name "worker$n" --hostname "worker$n" --network "$NETWORK" --ip "$(worker_ip "$n")" \
        "$IMAGE" ./worker "$SCHEDULER_IP" "$PORT" $WORKER_ARGS
}

case "${1:-}" in
build)
    # run from the repo root so the whole repo is the build context
    $ENGINE build -f docker/Dockerfile -t "$IMAGE" .
    ;;
up)
    # a user defined bridge gives each container its own ip and passes udp broadcast between them
    $ENGINE network inspect "$NETWORK" >/dev/null 2>&1 || $ENGINE network create --subnet "$SUBNET" "$NETWORK"
    $ENGINE run -d --name scheduler --hostname scheduler --network "$NETWORK" --ip "$SCHEDULER_IP" \
        "$IMAGE" ./scheduler $SCHEDULER_ARGS
    sleep 1
    n=1
    while [ "$n" -le "$WORKERS" ]; do start_worker "$n"; n=$((n + 1)); done
    echo "scheduler at $SCHEDULER_IP:$PORT, $WORKERS workers, now: sh docker/cluster.sh client <name>"
    ;;
worker)
    # adds one more worker later, for example: sh docker/cluster.sh worker 3
    start_worker "${2:?worker number}"
    ;;
client)
    # interactive, removed on quit, the address is only the fallback if discovery gets no answer
    # anything after the name goes straight to ./client, for example -discovery-port 9100
    shift
    user=${1:-soham}
    [ $# -gt 0 ] && shift
    $ENGINE run -it --rm --name "client-$user" --hostname "client-$user" --network "$NETWORK" \
        "$IMAGE" ./client "$SCHEDULER_IP" "$PORT" -user "$user" "$@"
    ;;
logs)
    $ENGINE logs -f "${2:-scheduler}"
    ;;
kill)
    # the process dies at once like a crash, the scheduler sees the connection drop
    $ENGINE kill "${2:?container name}"
    ;;
pause)
    # freezes every process but keeps the connection open, so only missed heartbeats reveal it
    $ENGINE pause "${2:?container name}"
    ;;
unpause)
    $ENGINE unpause "${2:?container name}"
    ;;
drain)
    # sends ctrl+c to the worker, which is how a drain is started
    $ENGINE kill --signal=INT "${2:?worker name}"
    ;;
cut)
    # pulls the network cable, nothing is sent or received until heal
    $ENGINE network disconnect "$NETWORK" "${2:?container name}"
    ;;
heal)
    name=${2:?container name}
    case "$name" in
        scheduler) ip=$SCHEDULER_IP ;;
        worker*) ip=$(worker_ip "${name#worker}") ;;
        *) ip="" ;;
    esac
    if [ -n "$ip" ]; then
        $ENGINE network connect --ip "$ip" "$NETWORK" "$name"
    else
        $ENGINE network connect "$NETWORK" "$name"
    fi
    ;;
ps)
    $ENGINE ps -a --filter "network=$NETWORK"
    ;;
down)
    # removes every container on the network, then the network itself, the image is kept
    ids=$($ENGINE ps -aq --filter "network=$NETWORK")
    [ -n "$ids" ] && $ENGINE rm -f $ids >/dev/null
    $ENGINE network rm "$NETWORK" >/dev/null 2>&1
    echo "cluster removed"
    ;;
*)
    sed -n '2,3p' "$0"
    exit 1
    ;;
esac