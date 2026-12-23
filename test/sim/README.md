# Simulation tests

These tests run the plugin's own controller code against a model of the Proxmox API. They need no cluster, no root and no network.

```bash
go test ./test/sim/                                    # everything, about a minute
go test -short ./test/sim/                             # fewer random runs, and no build of the controller
go test -race ./test/sim/
SIM_STRICT=1 go test ./test/sim/ -run Known            # every known bug as an ordinary failure
SIM_SEEDS=2000 go test ./test/sim/ -run 'TestSwarm$'   # more random runs
SIM_SEED=35 SIM_TRACE=1 go test -v ./test/sim/ -run TestSwarm   # replay one run
go test -v ./test/sim/ -run TestCost                   # API requests, bytes and time per CSI call
go test ./test/sim/ -run '^$' -bench . -benchmem       # CPU and memory of the controller
SIM_CONTROLLER=/path/to/binary go test ./test/sim/ -run TestBinary   # another build, or a port
```

## What is in it

| File | Content |
| --- | --- |
| `world.go`, `api.go` | The model: nodes, VMs with current and pending config, storages, volumes, tasks, replication jobs |
| `harness.go`, `client.go` | The scheduler and the CSI calls |
| `swarm_test.go` | Random workloads with random timing, errors, lost replies, hotplug failures, abandoned calls, held VM locks, a storage that is unknown or inactive, attaches to a second VM, and a second controller process. Invariants are checked after every API request |
| `known_test.go` | Directed tests for overlapping calls, and one `TestKnown…` test per bug that exists today |
| `safety_test.go` | Directed tests for cluster states where the plugin must not attach twice or report work that is not done |
| `realclock_test.go` | The VM lock, and the node plugin with a fake mounter and a fake `cryptsetup` |
| `blackbox_test.go` | The real binary over real sockets, with a check for memory and goroutine growth |
| `bench_test.go` | Costs and benchmarks |
| `lab_test.go` | The real binary against a real, disposable Proxmox VE. Skipped without `LAB_PVE_URL` |

## How a run stays deterministic

The controller runs in a `testing/synctest` bubble, which has a fake clock. Its HTTP transport parks every request. The scheduler picks the next one with a seeded random generator, so a run is a function of its seed. `TestSwarmIsDeterministic` checks this.

## Known bugs

A `TestKnown…` test passes while its bug reproduces and fails when it does not. To fix a bug, change the code, see the test fail, then turn its condition round so that it guards the fix.

## Tests on a real Proxmox VE

The `TestLab…` tests check that a bug and its fix are real, not a property of the model. They create, attach and delete volumes, and one of them stops a Proxmox daemon, so use a machine that you can throw away. A virtual machine with nested virtualisation is enough. It needs:

- the node name `pve-lab`
- a shared storage `san` (LVM on a second disk, with `shared 1`)
- two running VMs, 101 `worker-1` and 102 `worker-2`, with `virtio-scsi-single` and no volume from `san`
- the API token `kubernetes-csi@pve!csi` with the role from `docs/install.md`

```bash
export LAB_PVE_URL=https://127.0.0.1:8006 LAB_PVE_TOKEN=…     # the token's secret
go test -v ./test/sim/ -run 'TestLab(Publish|Expand|Modify|Overtaken)'   # about 2 minutes
go test -v ./test/sim/ -run TestLabCost                        # time per CSI call
LAB_STATS=./stats.sh go test -v ./test/sim/ -run TestLabStorageUnknown   # about 6 minutes
```

`LAB_STATS` is a command that takes `stop` or `start` and does that to `pvestatd` on the node. Proxmox reports a storage as `unknown` about five minutes after the daemon stops. `SIM_CONTROLLER` selects another binary, for example a release, and `LAB_PREFIX` keeps its volume names apart. The controller talks to Proxmox through a proxy in the test, which holds one chosen request so that the second call always arrives in the middle of the first.

## Limits

- The model follows the Proxmox source (`qemu-server`, `pve-storage`, `pve-manager`), not a recording of a live cluster. A bug that depends on something the model leaves out does not show.
- A goroutine that waits for a `sync.Mutex` stops the fake clock. The VM lock is a channel for that reason too: with a mutex, tests that overlap two calls for one VM hang.
- The sidecars and the kubelet are not modelled. Tests call the CSI methods in the order these programs would.
- `realclock_test.go` does not touch real devices. Its `cryptsetup` is a script that follows the exit codes of the real one.
- `NewService` puts the transport into an unexported field of the client library with `reflect` and `unsafe`, because the library has no option for it. An upgrade of the library can break this; it fails at once and says so.
- When a request has `background_delay` or `delay`, the model holds the reply until the task ends, as Proxmox does. The worker's exit wakes Proxmox at once: on Proxmox VE 9.3 an attach takes 0.6 seconds in total.
- An abandoned request reaches the model at once or never. The change that it starts can still wait for the VM lock.
- The model has no permissions. Proxmox leaves a VM without `VM.Audit` out of its list, and the check before an attach cannot see it.
- Every drive option applies at once. Proxmox keeps a change of `discard` on a running VM pending.
- The model detaches a disk at once. A real detach takes about 1.3 seconds, because Proxmox checks once per second whether the guest has let go.
