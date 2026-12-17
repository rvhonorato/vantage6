#!/usr/bin/env bash
# n2n relay PoC: a local v6 sandbox on minikube, with the relay at the hub.
# Usage: vantage6-relay/dev.sh up | rebuild [node|relay|flower] | check | flower | down
set -euo pipefail

PROFILE=v6-sandbox
NAME=n2n
DATA="$HOME/v6-sandbox-data"
HUB_CONFIG="$HOME/.config/vantage6/hub/$NAME.sandbox.yaml"
RELAY_PORT=30770
RELAY_IN_CLUSTER="vantage6-$NAME-user-hub-relay.default.svc.cluster.local:7700"
TEST_JOB=999001
FLOWER_IMAGE=v6-flower
FLOWER_PORT=8000
FLOWER_FORWARD=9100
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
        docker build -t vantage6-relay:dev -f docker/relay.Dockerfile vantage6-relay
    fi
    if [[ $what == all || $what == flower ]]; then
        log "build $FLOWER_IMAGE"
        docker build -t "$FLOWER_IMAGE" vantage6-relay/algorithms/flower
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
# test job, node 2 serves an echo and node 1 dials it through the relay. With a
# Flower job id ($1), node 1 exposes the SuperLink and nodes 2 and 3 dial it.
setup_sites() {
    local flower_job=${1:-} n config
    for n in 1 2 3; do
        config="$HOME/.config/vantage6/node/$NAME-node-$n.sandbox.yaml"
        sed -i "s/^  taskNamespace: vantage6-tasks$/  taskNamespace: vantage6-tasks-$n/" "$config"
        # Use the local algorithm image
        sed -i "s/^    require_algorithm_pull: true$/    require_algorithm_pull: false/" "$config"
        sed -i '/^# n2n gateway poc$/,$d' "$config"
        gateway_config "$n" "$flower_job" >>"$config"
    done
}

gateway_config() {
    local n=$1 flower_job=$2 jobs=""
    case $n in
        1) jobs+="  - {jobId: $TEST_JOB, forward: [{listenPort: 9000, peerNode: 2, port: 8080}]}"$'\n' ;;
        2) jobs+="  - {jobId: $TEST_JOB, expose: [{port: 8080}]}"$'\n' ;;
    esac
    if [[ -n $flower_job && $n == 1 ]]; then
        jobs+="  - {jobId: $flower_job, expose: [{port: $FLOWER_PORT}]}"$'\n'
    elif [[ -n $flower_job ]]; then
        jobs+="  - {jobId: $flower_job, forward: [{listenPort: $FLOWER_FORWARD, peerNode: 1, port: $FLOWER_PORT}]}"$'\n'
    fi
    printf '# n2n gateway poc\ngateway:\n  relay: %s\n  nodeId: %s\n' "$RELAY_IN_CLUSTER" "$n"
    if [[ -n $jobs ]]; then printf '  jobs:\n%s' "$jobs"; else echo "  jobs: []"; fi
    case $n in
        1) echo "  test: {client: true}" ;;
        2) echo "  test: {server: true}" ;;
    esac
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

# M5: a Flower FedAvg run as a vantage6 task. The gateway config is static, so
# predict the job id (HQ gives max + 1), configure it and restart the nodes
# first. Do not create other tasks during the run.
flower() {
    build flower
    local job
    job=$(next_job_id)
    log "configure the gateways for Flower job $job"
    setup_sites "$job"
    for n in 1 2 3; do
        uv run v6 node stop --name "$NAME-node-$n" --sandbox "${K8S[@]}"
        uv run v6 node start --name "$NAME-node-$n" --sandbox --local-chart-dir charts "${K8S[@]}"
    done
    log "start the Flower task: a browser opens, sign in with admin/admin"
    uv run python - "$job" "$FLOWER_IMAGE" "$FLOWER_FORWARD" <<'EOF'
import sys

from vantage6.client import Client

job, image, port = int(sys.argv[1]), sys.argv[2], sys.argv[3]
client = Client(hq_url="http://localhost:30761/hq", auth_url="http://localhost:30764")
client.authenticate()
org = {o["name"]: o["id"] for o in client.organization.list(per_page=100)["data"]}
# Node n belongs to org_n; nodes 2 and 3 dial the SuperLink through their gateway
superlink_by_org = {
    str(org[f"org_{n}"]): f"vantage6-n2n-node-{n}-user-node-gateway.default.svc.cluster.local:{port}"
    for n in (2, 3)
}
task = client.task.create(
    collaboration=1,
    organizations=[org["org_1"]],
    name="flower-fedavg",
    image=image,
    description="n2n M5: Flower FedAvg through the relay",
    method="train",
    arguments={"superlink_by_org": superlink_by_org},
    session=1,
    action="central_compute",
)
if task["job_id"] != job:
    sys.exit(f"job id is {task['job_id']}, not {job}: run `dev.sh flower` again")
print("result", client.wait_for_results(task["id"]))
for t in client.request("task", params={"job_id": job})["data"]:
    for run in client.request("run", params={"task_id": t["id"]})["data"]:
        print(f"\n--- task {t['id']} ({t['name']}) run {run['id']}: {run['status']}")
        print(run.get("log") or "")
EOF
}

next_job_id() {
    eval "$(minikube -p "$PROFILE" docker-env)"
    local db
    db=$(docker ps -q --filter "name=k8s_postgres_vantage6-$NAME-user-hub-hq-postgres")
    [[ -n $db ]] || { echo "the HQ database is not running: run $0 up" >&2; exit 1; }
    docker exec "$db" \
        sh -c 'psql -tA -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "select coalesce(max(job_id), 0) + 1 from task"'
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
    flower) flower ;;
    down) down ;;
    *) echo "usage: $0 up | rebuild [node|relay|flower] | check | flower | down" >&2; exit 2 ;;
esac
