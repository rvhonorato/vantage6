#!/usr/bin/env bash
# n2n relay PoC: a local v6 sandbox on minikube, with the relay at the hub.
# Usage: vantage6-relay/dev.sh up | rebuild [node|relay] | check | down
set -euo pipefail

PROFILE=v6-sandbox
NAME=n2n
DATA="$HOME/v6-sandbox-data"
HUB_CONFIG="$HOME/.config/vantage6/hub/$NAME.sandbox.yaml"
RELAY_PORT=30770
RELAY_IN_CLUSTER="vantage6-$NAME-user-hub-relay.default.svc.cluster.local:7700"
TEST_JOB=999001
K8S=(--context "$PROFILE" --namespace default)

cd "$(dirname "$0")/.."

log() { printf '\n== %s\n' "$*"; }

need_tools() {
    for tool in docker minikube helm uv python3 curl; do
        command -v "$tool" >/dev/null || { echo "missing: $tool" >&2; exit 1; }
    done
}

start_cluster() {
    if minikube -p "$PROFILE" status >/dev/null 2>&1; then
        log "minikube profile $PROFILE is running"
        return
    fi
    log "start minikube profile $PROFILE"
    mkdir -p "$DATA"
    local ports=()
    for port in 30760 30761 30762 30763 30764 "$RELAY_PORT"; do
        ports+=(--ports="$port:$port")
    done
    minikube start -p "$PROFILE" --driver=docker --container-runtime=docker --cni=calico \
        --cpus=6 --memory=12g "${ports[@]}" \
        --mount --mount-string="$DATA:$DATA"
}

build() {
    local what=${1:-all}
    # Build inside minikube, so the sandbox needs no registry
    eval "$(minikube -p "$PROFILE" docker-env)"
    if [[ $what == all || $what == node ]]; then
        log "build n2n-node"
        docker build -t n2n-node -f docker/node-and-hq.Dockerfile .
        docker run --rm --entrypoint python n2n-node -c \
            "from vantage6.common.globals import ContainerEnvNames; ContainerEnvNames.JOB_ID"
    fi
    if [[ $what == all || $what == relay ]]; then
        log "build vantage6-relay:dev"
        docker build -t vantage6-relay:dev -f docker/relay.Dockerfile .
    fi
}

restart_sandbox() {
    log "restart the sandbox"
    uv run v6 sandbox stop --name "$NAME" "${K8S[@]}"
    uv run v6 sandbox start --name "$NAME" "${K8S[@]}" \
        --local-chart-dir charts --data-dir "$DATA"
}

up() {
    need_tools
    uv sync
    start_cluster
    build all
    if [[ -f $HUB_CONFIG ]]; then
        log "sandbox $NAME exists"
    else
        log "create sandbox $NAME: a browser opens, sign in with admin/admin"
        uv run v6 sandbox new --name "$NAME" --node-image n2n-node \
            --local-chart-dir charts --data-dir "$DATA" "${K8S[@]}"
    fi
    # v6 sandbox new cannot enable the relay, so add it to the hub config
    if ! grep -q '^relay:' "$HUB_CONFIG"; then
        log "enable the relay in $HUB_CONFIG"
        cat >>"$HUB_CONFIG" <<EOF

# n2n relay poc
relay:
  enabled: true
  relay:
    service:
      type: NodePort
      nodePort: $RELAY_PORT
EOF
    fi
    setup_sites
    restart_sandbox
    check
}

# Each node is one site, with its own task namespace and a gateway. For the
# test job, node 2 serves an echo and node 1 dials it through the relay.
setup_sites() {
    local n config
    for n in 1 2 3; do
        config="$HOME/.config/vantage6/node/$NAME-node-$n.sandbox.yaml"
        sed -i "s/^  taskNamespace: vantage6-tasks$/  taskNamespace: vantage6-tasks-$n/" "$config"
        grep -q '^gateway:' "$config" && continue
        log "add a gateway to node $n"
        printf '\n# n2n gateway poc\ngateway:\n  relay: %s\n  nodeId: %s\n' \
            "$RELAY_IN_CLUSTER" "$n" >>"$config"
        case $n in
            1) cat >>"$config" <<EOF
  jobs:
  - jobId: $TEST_JOB
    forward: [{listenPort: 9000, peerNode: 2, port: 8080}]
  test: {client: true}
EOF
            ;;
            2) cat >>"$config" <<EOF
  jobs:
  - jobId: $TEST_JOB
    expose: [{port: 8080}]
  test: {server: true}
EOF
            ;;
            *) echo "  jobs: []" >>"$config" ;;
        esac
    done
}

check() {
    log "check (expect 200, 401 and bad hello)"
    curl -s -o /dev/null -w "ui     %{http_code}\n" localhost:30760
    curl -s -o /dev/null -w "hq     %{http_code}\n" localhost:30761/hq/version
    python3 - "$RELAY_PORT" <<'EOF'
import socket, sys
s = socket.create_connection(("localhost", int(sys.argv[1])), 3)
s.sendall(b"{}\n")
print("relay ", s.recv(200).decode().strip())
EOF
    log "check node 1 to node 2 through the gateways and the relay"
    # No --logs: helm looks for the pod in the release namespace, not the task namespace
    helm test "vantage6-$NAME-node-1-user-node" --kube-context "$PROFILE" --namespace default
}

down() {
    log "remove sandbox $NAME and minikube profile $PROFILE"
    uv run v6 sandbox stop --name "$NAME" "${K8S[@]}" || true
    # remove crashes with --data-dir, so clean the data folder below
    uv run v6 sandbox remove --name "$NAME" || true
    # Files in the data folder belong to container users
    docker run --rm --user 0 -v "$DATA:/d" alpine sh -c 'rm -rf /d/* /d/.[!.]*'
    minikube delete -p "$PROFILE"
}

case ${1:-} in
    up) up ;;
    rebuild) build "${2:-all}"; restart_sandbox; check ;;
    check) check ;;
    down) down ;;
    *) echo "usage: $0 up | rebuild [node|relay] | check | down" >&2; exit 2 ;;
esac
