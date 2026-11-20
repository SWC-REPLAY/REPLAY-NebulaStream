# Nix Remote Systests

Run systests against real worker processes, one process per topology worker, from the Nix dev shell.
No Docker daemon, no images, no root.

This complements the Docker suite (`systest-remote-test`, see [systests.md](../development/systests.md#docker-based-remote-testing)).
It does not replace it: everything still runs on one kernel, one filesystem and one clock.

## Usage

Build the two binaries first:

```shell
./.nix/nix-cmake.sh --build cmake-build-debug --target systest nes-single-node-worker
```

Then, from the repository root:

```shell
# one query on two workers
nix run .#systest-remote -- -c nes-systests/configs/topologies/two-node.yaml -t nes-systests/function/arithmetical/FunctionAdd.test:1

# every discovered test on eight workers
nix run .#systest-remote -- -c nes-systests/configs/topologies/8-node.yaml

# delete the run directories of finished runs
nix run .#systest-remote -- prune

nix run .#systest-remote -- --help
```

`-c` is required. Everything else is passed to systest (`-t`, `-g`, `-e`, a trailing `-- --worker.x=y`, ...).
`NES_BUILD_DIR` selects a build directory other than `cmake-build-debug`.

## Where the code lives

| File | Role |
|---|---|
| `flake.nix`, `systestRemoteRunner` + `apps.systest-remote` | thin wrapper, executes the script |
| `flake.nix`, `devTools` | `yq-go`, `util-linux`, `iproute2` come from the dev shell |
| `.nix/systest-remote.sh` | all logic |

## What the script does

| Step | What happens |
|---|---|
| before anything | argument parsing, `--help`, `prune`, and the checks that the topology file and both binaries exist |
| 1. dev shell | re-executes itself through `.nix/nix-run.sh`, unless already inside |
| 2. outer namespace | re-executes itself under `unshare` (user, net, mount, pid) |
| 3. topology | reads `host`, `data_address`, `config` per worker with `yq`; writes `configs/<name>.yaml` and `hosts`; checks declared memory against host RAM |
| 4. network and workers | bridge `br0`; per worker a network namespace, a veth pair and an IP; starts the worker; waits for its gRPC port |
| 5. systest | `systest --remote --clusterConfig <topology>` from the outer namespace |
| exit | SIGTERM to the workers, up to 10s grace; the kernel kills the rest with the namespace |

```
host
+-- outer namespace               script is process 1
    |   br0 10.0.0.254, generated /etc/hosts
    +-- netns  sink-node          worker, 10.0.0.1, <-veth-> br0
    +-- netns  source-node        worker, 10.0.0.2, <-veth-> br0
    +-- systest --remote
```

The topology file is read twice: by the script (to start workers) and by systest (to place queries).
It is used unmodified, so both agree on the worker addresses.

## Run directory

One per invocation, `mktemp` under `<build>/systest-remote/`, never deleted implicitly:

```
<build>/systest-remote/
  latest -> tmp.XXXXXXXXXX
  tmp.XXXXXXXXXX/
    lock                   held by every process of the run; prune skips a run that still holds it
    hosts                  mounted over /etc/hosts
    configs/<name>.yaml    per-worker config from the topology
    <name>/                worker working directory
    <name>.log
    systest-workdir/       sink output
    systest.log
```

## Requirements and limits

- Unprivileged user namespaces must be enabled. Ubuntu with AppArmor restrictions: `sysctl kernel.apparmor_restrict_unprivileged_userns=0`.
- No memory or CPU limits per worker (no cgroups). Only the sum of declared `total_memory_in_bytes` is checked against host RAM.
- Name resolution relies on `/etc/hosts` being consulted first (`hosts: files ...` in nsswitch, no nscd).
- systest runs in the outer namespace, not in a namespace of its own.

## Alternatives considered

| Option | Why not |
|---|---|
| Plain processes on loopback (`1bdb37674c`) | topology must be rewritten onto free ports; cleanup depends on an exit trap |
| devenv processes (`devenv up`) | supervisor only, no isolation; processes are static at eval time, the worker count comes from the topology |
| devenv containers | `devenv container run` uses Docker; needs the standalone CLI and a second lock file |
| Nix-built images + Compose | image must be a derivation, so every source edit is a clean Release build; daemon is back |
| NixOS test driver (VM or nspawn) | a full NixOS system per node; interactive runs need root |
| NixNet as a dependency | same mechanism, but topology is declared in Nix, ours is chosen at run time |

## Open questions

- Fault injection (link down, `tc netem` on a worker's veth).
- The `tcp` test group: excluded in the Docker suite, not yet tried here.
- A flake check that runs `shellcheck` on the script.
- Topology parsing and the memory check now exist three times (here, `distributed.bats`, `create_compose.sh`); a shared library would remove that.

## References

- NixNet: <https://github.com/birneee/nixnet>, <https://nixnet.org>
- Istio ztunnel tests: <https://blog.howardjohn.info/posts/ztunnel-testing/>
- Kubernetes kube-proxy userns tests: <https://github.com/kubernetes/kubernetes/pull/138993>
- NixOS test driver nspawn support: <https://github.com/NixOS/nixpkgs/pull/478109>
- devenv: <https://devenv.sh/processes/>, <https://devenv.sh/containers/>, <https://devenv.sh/guides/using-with-flakes/>
