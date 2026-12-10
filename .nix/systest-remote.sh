#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

BUILD_DIR="$(realpath -m "${NES_BUILD_DIR:-cmake-build-debug}")"
RUNS_DIR="$BUILD_DIR/systest-remote"
WORKER_BIN="$BUILD_DIR/nes-single-node-worker/nes-single-node-worker"
SYSTEST_BIN="$BUILD_DIR/nes-systests/systest/systest"

# Workers get SUBNET.1 upwards, the bridge takes the last host address of the /24.
SUBNET="10.0.0"
PREFIX_LEN=24
BRIDGE="br0"
BRIDGE_IP="$SUBNET.254"
MAX_WORKERS=253

worker_ip() {
    echo "$SUBNET.$(($1 + 1))"
}

die() {
    echo "systest-remote: $*" >&2
    exit 1
}

# Only ever removes run directories this script created: direct children named by mktemp
# that carry our lock file. No -f, so anything unexpected surfaces as an error.
prune() {
    local dir
    for dir in "$RUNS_DIR"/tmp.*; do
        if [ ! -d "$dir" ] || [ -L "$dir" ] || [ ! -f "$dir/lock" ]; then
            continue
        fi
        # A live run holds the lock for as long as any of its processes exists.
        if ! flock -n "$dir/lock" true; then
            echo "skipping $dir: run is still active"
            continue
        fi
        rm -r --one-file-system -- "$dir"
        echo "removed $dir"
    done
    if [ -L "$RUNS_DIR/latest" ] && [ ! -e "$RUNS_DIR/latest" ]; then
        rm -- "$RUNS_DIR/latest"
    fi
}

usage() {
    cat <<EOF
Run systests on a topology of real worker processes, each in its own network namespace.

Usage:
  nix run .#systest-remote -- -c <topology.yaml> [systest options...]
  nix run .#systest-remote -- prune

  -c, --clusterConfig <path>   topology to start and run against (required)
  prune                        delete the run directories of finished runs
  -h, --help                   show this help (anywhere before a '--')

Everything else is passed to systest, for example:
  -t <file.test>[:<n>] ...     run these tests; without a selection, all tests run
  -g <group> ...               run these groups
  -e <group> ...               exclude these groups

Environment:
  NES_BUILD_DIR                CMake build directory (default: cmake-build-debug)

Run directories are kept under \$NES_BUILD_DIR/systest-remote/; 'latest' points to the newest.
EOF
}

# The script re-executes itself twice below with the same arguments, so everything up to
# the first re-execution runs in every stage and must stay cheap and free of side effects.
original_args=("$@")
topology=""
systest_args=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        -h | --help)
            usage
            exit 0
            ;;
        -c | --clusterConfig)
            [ "$#" -ge 2 ] || die "$1 requires a path"
            topology="$2"
            shift 2
            ;;
        --)
            systest_args+=("$@")
            break
            ;;
        *)
            systest_args+=("$1")
            shift
            ;;
    esac
done

if [ "${original_args[0]:-}" = "prune" ]; then
    prune
    exit 0
fi

[ -n "$topology" ] || die "no topology given; pass -c <topology.yaml>"
[ -f "$topology" ] || die "topology file not found: $topology"
topology="$(realpath "$topology")"
for binary in "$WORKER_BIN" "$SYSTEST_BIN"; do
    [ -x "$binary" ] || die "$binary not found; build the targets nes-single-node-worker and systest, or set NES_BUILD_DIR"
done

# 1. Enter the dev shell

# The worker and systest binaries resolve their libraries from the dev shell, which also
# provides yq, unshare and ip.
if [ -z "${IN_NIX_RUN:-}" ]; then
    unshare --user true 2> /dev/null \
        || die "unprivileged user namespaces are not available on this host"
    exec ./.nix/nix-run.sh "$0" "${original_args[@]}"
fi

# 2. Enter the outer namespace

# Re-executes this script inside fresh namespaces that last for the whole run.
#   --user --map-root-user   root inside the namespace only, so the network setup needs no sudo
#   --net                    empty network stack; nothing on the host's ports is visible
#   --mount                  mounts stay private, so /etc/hosts can be replaced
#   --pid --fork             the script becomes process 1; the kernel kills every other
#                            process in the namespace when it exits
#   --mount-proc             /proc shows the new process tree
#   --kill-child             the script is killed if unshare itself dies
#   --forward-signals        unshare passes SIGINT and SIGTERM on and waits, so workers
#                            still get their grace period
enter_namespace() {
    exec env SYSTEST_REMOTE_IN_NAMESPACE=1 unshare \
        --user --map-root-user --net --mount --pid --fork --mount-proc \
        --kill-child --forward-signals \
        "$0" "$@"
}

if [ -z "${SYSTEST_REMOTE_IN_NAMESPACE:-}" ]; then
    enter_namespace "${original_args[@]}"
fi
unset SYSTEST_REMOTE_IN_NAMESPACE

worker_pids=()

# Lets workers flush their logs. The 10s grace period matches Docker's default stop timeout,
# which the Compose suite relies on. Anything still running after that is killed by the
# kernel when the PID namespace ends.
stop_workers() {
    trap '' INT TERM
    kill -TERM "${worker_pids[@]}" 2> /dev/null || true
    for _ in {1..100}; do
        kill -0 "${worker_pids[@]}" 2> /dev/null || break
        sleep 0.1
    done
}
trap stop_workers EXIT
# Without handlers, process 1 of a PID namespace ignores these, and the EXIT trap never runs.
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$RUNS_DIR"
run_dir="$(mktemp -d -p "$RUNS_DIR")"
# Every process of the run inherits this descriptor, so the lock is held until the last
# of them is gone and prune can tell a live run from a finished one.
exec 9> "$run_dir/lock"
flock -n 9
ln -sfn "$(basename "$run_dir")" "$RUNS_DIR/latest"

# 3. Parse the topology file

names=()
grpc_addrs=()
data_addrs=()
required_bytes=0
mkdir "$run_dir/configs"
echo "127.0.0.1 localhost" > "$run_dir/hosts"

while IFS=$'\t' read -r grpc data memory; do
    # A file without a workers list yields one empty row.
    [ -n "$grpc" ] || continue
    i="${#names[@]}"
    [ "$grpc" != "null" ] || die "workers[$i] has no host"
    [ "$data" != "null" ] || die "workers[$i] has no data_address"

    name="${grpc%%:*}"
    # A second name would need its own hosts entry.
    [ "${data%%:*}" = "$name" ] || die "workers[$i]: host and data_address use different names"
    for seen in "${names[@]}"; do
        [ "$seen" != "$name" ] || die "workers[$i]: duplicate worker name $name"
    done

    # The worker reads its settings only from a file.
    yq ".workers[$i].config" "$topology" > "$run_dir/configs/$name.yaml"
    if [ "$(cat "$run_dir/configs/$name.yaml")" = "null" ]; then
        rm -- "$run_dir/configs/$name.yaml"
    fi
    echo "$(worker_ip "$i") $name" >> "$run_dir/hosts"
    required_bytes=$((required_bytes + memory))

    names+=("$name")
    grpc_addrs+=("$grpc")
    data_addrs+=("$data")
done < <(yq -r '.workers[] | [(.host // "null"), (.data_address // "null"), (.config.worker.total_memory_in_bytes // 0)] | @tsv' "$topology")

[ "${#names[@]}" -ge 1 ] || die "$topology defines no workers"
[ "${#names[@]}" -le "$MAX_WORKERS" ] || die "$topology defines more than $MAX_WORKERS workers"

# All workers run on this one host, so it has to back the sum of their declared budgets.
host_bytes="$(awk '/^MemTotal:/ {printf "%d", $2 * 1024}' /proc/meminfo)"
[ "$required_bytes" -le "$host_bytes" ] \
    || die "workers declare $required_bytes bytes of memory in total, host has $host_bytes"

echo "run directory: $run_dir"
echo "declared worker memory: $required_bytes of $host_bytes bytes"

# 4. Build the network and start the workers

# Runs as the first process of a worker's network namespace. The namespace starts empty;
# the caller pushes eth0 into it from outside, so wait for that before starting the worker.
worker_main() {
    local name="$1" address="$2" grpc="$3" data="$4"
    ip link set lo up
    until ip link show eth0 > /dev/null 2>&1; do
        sleep 0.05
    done
    ip addr add "$address" dev eth0
    ip link set eth0 up

    local config_args=()
    if [ -f "$run_dir/configs/$name.yaml" ]; then
        config_args=("--workerConfig=$run_dir/configs/$name.yaml")
    fi
    # Own working directory, so a relative path in a query cannot collide between workers.
    cd "$run_dir/$name"
    exec "$WORKER_BIN" "${config_args[@]}" -- --grpc="$grpc" --data_address="$data"
}

require_alive() {
    kill -0 "${worker_pids[$1]}" 2> /dev/null \
        || die "worker ${names[$1]} exited during startup; see $run_dir/${names[$1]}.log"
}

# A connection attempt to an address that is not up yet blocks, hence the short timeout.
port_open() {
    timeout 0.2 bash -c "exec 3<>/dev/tcp/$1/$2" 2> /dev/null
}

ip link set lo up
# Topology hostnames resolve through this file in every namespace of the run.
mount --bind "$run_dir/hosts" /etc/hosts
# The bridge joins all workers; its address is how this namespace (and systest) reaches them.
ip link add "$BRIDGE" type bridge
ip addr add "$BRIDGE_IP/$PREFIX_LEN" dev "$BRIDGE"
ip link set "$BRIDGE" up

outer_netns="$(readlink /proc/self/ns/net)"
for i in "${!names[@]}"; do
    name="${names[i]}"
    mkdir "$run_dir/$name"
    # unshare --net gives the worker a network stack of its own, so every worker can bind
    # the same port. unshare and bash exec in place, so $! is the worker's own PID.
    (
        trap - EXIT INT TERM
        export -f worker_main
        export run_dir WORKER_BIN
        exec unshare --net bash -c 'worker_main "$@"' bash \
            "$name" "$(worker_ip "$i")/$PREFIX_LEN" "${grpc_addrs[i]}" "${data_addrs[i]}"
    ) > "$run_dir/$name.log" 2>&1 &
    worker_pids+=("$!")

    # The process exists before it has switched namespaces; a veth end pushed too early
    # would land in this namespace instead.
    until [ "$(readlink "/proc/${worker_pids[i]}/ns/net" 2> /dev/null)" != "$outer_netns" ]; do
        require_alive "$i"
        sleep 0.05
    done
    ip link add "veth$i" type veth peer name eth0 netns "${worker_pids[i]}"
    ip link set "veth$i" master "$BRIDGE" up
done

for i in "${!names[@]}"; do
    port="${grpc_addrs[i]##*:}"
    deadline=$((SECONDS + 60))
    until port_open "$(worker_ip "$i")" "$port"; do
        require_alive "$i"
        [ "$SECONDS" -lt "$deadline" ] || die "worker ${names[i]} did not open port $port within 60s"
        sleep 0.1
    done
    echo "worker ${names[i]} ready: ip=$(worker_ip "$i") grpc=${grpc_addrs[i]} data=${data_addrs[i]}"
done

# 5. Run systest

status=0
"$SYSTEST_BIN" \
    --remote \
    --clusterConfig "$topology" \
    --workingDir "$run_dir/systest-workdir" \
    --log-path "$run_dir/systest.log" \
    "${systest_args[@]}" || status=$?

if [ "$status" -ne 0 ]; then
    echo "systest exited with status $status" >&2
    for name in "${names[@]}"; do
        echo "--- $name (last lines of $run_dir/$name.log) ---" >&2
        tail -n 20 "$run_dir/$name.log" >&2
    done
fi
exit "$status"
