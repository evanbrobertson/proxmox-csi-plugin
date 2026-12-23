/*
Copyright 2023 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sim

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// swarmConfig bounds one random run.
type swarmConfig struct {
	actions int // CSI calls to start before the drain
	workers int // calls in flight at once
	faults  Faults
	// hotplug is the chance per call that the guest's next disk change fails and stays pending.
	hotplug float64
	// statsLoss is the chance per call that the shared storage turns unknown on every node, or
	// back, and the same for one VM.
	statsLoss float64
	// abandon is the chance per step that the caller of a random call is gone.
	abandon float64
	// lock is the chance per call that another worker holds the lock of a VM for a while.
	lock float64
	// splitPods runs expand and modify in a second controller process.
	splitPods bool
}

type volume struct {
	name, storage, id string
	vc                map[string]string
	size, maxSize     int64
	node              string // worker it is, or may be, published to
	slot              string // set while the volume must be attached
	uncertain         bool   // the last publish failed: it may be attached
	deleted           bool
	op                *Op
	after             func(err error)
	failures          int
}

// sideOp is an expand or modify that does not keep its volume busy.
type sideOp struct {
	op    *Op
	after func(err error)
}

type swarm struct {
	*Sim

	cfg       swarmConfig
	vols      []*volume
	side      []sideOp
	started   int
	draining  bool
	violation string
}

func (v *volume) disk() string  { return "vm-9999-" + v.name }
func (v *volume) volid() string { return v.storage + ":" + v.disk() }

func workerVM(node string) int {
	n, _ := strconv.Atoi(strings.TrimPrefix(node, "worker-")) //nolint:errcheck

	return 100 + n
}

func (w *swarm) failf(format string, a ...any) {
	if w.violation == "" {
		w.violation = fmt.Sprintf(format, a...)
	}
}

// check holds after every single request, not only between CSI calls.
func (w *swarm) check() {
	for _, id := range sortedKeys(w.W.VMs) {
		if got, want := w.W.Slot(id, "scsi0"), fmt.Sprintf("system:vm-%d-disk-0", id); got != want {
			w.failf("root disk of VM %d is %q", id, got)
		}
	}

	for _, v := range w.vols {
		attached := []int{}

		for _, id := range sortedKeys(w.W.VMs) {
			for range w.W.DiskSlots(id, v.volid()) {
				attached = append(attached, id)
			}
		}

		if len(attached) > 1 {
			w.failf("%s is attached %d times: VMs %v", v.name, len(attached), attached)
		}

		if v.slot != "" {
			if got := w.W.Slot(workerVM(v.node), v.slot); got != v.volid() {
				w.failf("%s must be on %s %s, which holds %q", v.name, v.node, v.slot, got)
			}
		}

		if disk := w.W.Vol(v.storage, "pve-1", v.disk()); disk != nil && disk.Size > v.maxSize {
			w.failf("%s is %d bytes, but no call asked for more than %d", v.name, disk.Size, v.maxSize)
		}
	}
}

// start begins the next CSI call a volume needs, or a random one it allows.
func (w *swarm) start(v *volume) {
	switch {
	case v.id == "":
		w.create(v)
	case v.uncertain && (w.draining || w.Rand.IntN(2) == 0), v.slot != "" && (w.draining || w.Rand.IntN(3) == 0):
		w.detach(v)
	case v.uncertain:
		w.attach(v, v.node)
	case v.slot != "" && v.storage == "san" && w.Rand.IntN(3) == 0:
		w.rival(v)
	case v.slot != "":
		w.change(v)
	case w.draining || w.Rand.IntN(5) == 0:
		w.remove(v)
	default:
		node := "worker-1"
		if v.storage == "san" {
			node = fmt.Sprintf("worker-%d", 1+w.Rand.IntN(3))
		}

		w.attach(v, node)
	}
}

func (w *swarm) begin(v *volume, op *Op, after func(err error)) {
	v.op, v.after = op, after
	w.started++
}

func (w *swarm) create(v *volume) {
	zone := ""
	if v.storage == "local" {
		zone = "pve-1"
	}

	req := createReq(v.name, v.storage, zone, v.size)

	var id string

	w.begin(v, w.Go("create "+v.name, w.createFn(req, &id, &v.vc)), func(err error) {
		if err == nil {
			v.id = id

			if disk := w.W.Vol(v.storage, "pve-1", v.disk()); disk == nil || disk.Size < v.size || disk.Partial {
				w.failf("create %s succeeded with volume %+v", v.name, disk)
			}
		}
	})
}

func (w *swarm) attach(v *volume, node string) {
	v.node, v.uncertain = node, true

	var pc map[string]string

	w.begin(v, w.Go(fmt.Sprintf("attach %s to %s", v.name, node), w.publishFn(v.id, node, v.vc, &pc)), func(err error) {
		if err == nil {
			v.uncertain, v.slot = false, "scsi"+pc["lun"]

			wwn := strings.TrimPrefix(pc["DevicePath"], "/dev/disk/by-id/wwn-")
			if !strings.Contains(w.W.Drive(workerVM(node), v.slot), "wwn="+wwn) {
				w.failf("attach %s returned WWN %s for drive %q", v.name, wwn, w.W.Drive(workerVM(node), v.slot))
			}
		}
	})
}

// rival attaches an attached volume to another VM, as Kubernetes does when a pod moves and the
// detach is late.
func (w *swarm) rival(v *volume) {
	node := fmt.Sprintf("worker-%d", 1+(workerVM(v.node)-100+w.Rand.IntN(2))%3)

	w.begin(v, w.Go(fmt.Sprintf("rival attach %s to %s", v.name, node), w.publishFn(v.id, node, v.vc, nil)), func(err error) {
		if err == nil {
			w.failf("attach %s to %s succeeded while it is on %s", v.name, node, v.node)
		}
	})
}

func (w *swarm) detach(v *volume) {
	v.slot, v.uncertain = "", true

	w.begin(v, w.Go(fmt.Sprintf("detach %s from %s", v.name, v.node), w.unpublishFn(v.id, v.node)), func(err error) {
		if err == nil {
			if slots := w.W.DiskSlots(workerVM(v.node), v.volid()); len(slots) > 0 {
				w.failf("detach %s from %s succeeded, but it is still on %v", v.name, v.node, slots)
			}

			v.uncertain, v.node = false, ""
		}
	})
}

func (w *swarm) change(v *volume) {
	// These calls do not keep the volume busy: the resizer and the attacher are separate
	// processes, and neither waits for the other.
	begin := func(op *Op, after func(err error)) {
		w.side = append(w.side, sideOp{op, after})
		w.started++
	}

	if w.Rand.IntN(2) == 0 {
		begin(w.Go("modify "+v.name, w.modifyFn(v.id, map[string]string{"diskIOPS": strconv.Itoa(100 + w.Rand.IntN(900))})), func(error) {})

		return
	}

	size := v.maxSize + gib
	v.maxSize = size

	begin(w.Go("expand "+v.name, w.expandFn(v.id, size)), func(err error) {
		if err != nil {
			return
		}

		// A concurrent remove may have deleted the volume while expand's final poll was in flight.
		if disk := w.W.Vol(v.storage, "pve-1", v.disk()); disk != nil && disk.Size < size {
			w.failf("expand %s to %d succeeded, but it is %d", v.name, size, disk.Size)
		}
	})
}

func (w *swarm) remove(v *volume) {
	w.begin(v, w.Go("delete "+v.name, w.deleteFn(v.id)), func(err error) {
		if err == nil {
			v.deleted = true

			if w.W.Vol(v.storage, "pve-1", v.disk()) != nil {
				w.failf("delete %s succeeded, but the volume exists", v.name)
			}
		}
	})
}

func (w *swarm) reap() {
	w.side = slices.DeleteFunc(w.side, func(o sideOp) bool {
		ended := w.ended(o.op)
		if ended {
			w.logf("op%d end %s err=%v", o.op.ID, o.op.Name, o.op.Err)
			o.after(o.op.Err)
		}

		return ended
	})

	for _, v := range w.vols {
		if v.op == nil || !w.ended(v.op) {
			continue
		}

		w.logf("op%d end %s err=%v", v.op.ID, v.op.Name, v.op.Err)
		op, after := v.op, v.after
		v.op, v.after = nil, nil
		after(op.Err)

		if op.Err == nil {
			v.failures = 0
		} else if v.failures++; w.draining && v.failures > 5 {
			w.failf("%s keeps failing without faults: %v", op.Name, op.Err)
		} else if w.draining {
			// The sidecars wait before a retry too. A change that waits for a lock ends meanwhile.
			time.Sleep(3 * time.Second)
		}
	}
}

func (w *swarm) inflight() int {
	n := len(w.side)

	for _, v := range w.vols {
		if v.op != nil {
			n++
		}
	}

	return n
}

func (w *swarm) disturb() {
	if vm := w.W.VMs[101+w.Rand.IntN(3)]; w.Rand.Float64() < w.cfg.hotplug {
		if w.Rand.IntN(2) == 0 {
			vm.FailHotplug = 1
		} else {
			vm.FailUnplug = 1
		}
	}

	if w.Rand.Float64() < w.cfg.statsLoss {
		st := w.W.Storages["san"]

		switch {
		case len(st.NoStats)+len(st.Inactive) > 0:
			clear(st.NoStats)
			clear(st.Inactive)
		case w.Rand.IntN(2) == 0:
			storageUnknown(w.W)
		default:
			storageInactive(w.W)
		}
	}

	if w.Rand.Float64() < w.cfg.lock {
		w.W.HoldLock(101+w.Rand.IntN(3), time.Duration(w.Rand.Int64N(int64(8*time.Second))))
	}

	if vm := w.W.VMs[101+w.Rand.IntN(3)]; w.Rand.Float64() < w.cfg.statsLoss {
		vm.NoStats = !vm.NoStats
	}
}

// abandonOne ends the context of a random call, as a sidecar that restarts does. What the call
// asked Proxmox for goes on.
func (w *swarm) abandonOne() {
	var ops []*Op

	for _, v := range w.vols {
		if v.op != nil {
			ops = append(ops, v.op)
		}
	}

	for _, o := range w.side {
		ops = append(ops, o.op)
	}

	if len(ops) > 0 {
		op := ops[w.Rand.IntN(len(ops))]
		w.logf("op%d abandoned", op.ID)
		op.cancel()
	}
}

func (w *swarm) idleVolumes() []*volume {
	var out []*volume

	for _, v := range w.vols {
		if v.op == nil && !v.deleted {
			out = append(out, v)
		}
	}

	return out
}

func (w *swarm) run() {
	w.Faults = w.cfg.faults

	for w.violation == "" {
		w.reap()

		if !w.draining && w.started >= w.cfg.actions {
			// From here every call must succeed: nothing is broken any more.
			w.draining, w.Faults = true, Faults{MaxLatency: w.cfg.faults.MaxLatency}
			clear(w.W.Storages["san"].NoStats)
			clear(w.W.Storages["san"].Inactive)

			for _, vm := range w.W.VMs {
				vm.FailHotplug, vm.FailUnplug, vm.NoStats = 0, 0, false
			}

			for _, v := range w.vols {
				v.failures = 0
			}
		}

		idle := w.idleVolumes()

		if len(idle) == 0 && w.inflight() == 0 {
			if !w.draining {
				w.vols = append(w.vols, w.newVolume())

				continue
			}

			break
		}

		if !w.draining && len(w.vols) < 1+w.started/6 {
			w.vols = append(w.vols, w.newVolume())
		}

		if len(idle) > 0 && w.inflight() < w.cfg.workers && (w.inflight() == 0 || w.Rand.IntN(4) == 0) {
			if !w.draining {
				w.disturb()
			}

			w.start(idle[w.Rand.IntN(len(idle))])
		}

		if !w.draining && w.Rand.Float64() < w.cfg.abandon {
			w.abandonOne()
		}

		if w.inflight() > 0 {
			w.Step()
		}
	}

	if w.violation == "" {
		for _, id := range sortedKeys(w.W.VMs) {
			if view := w.W.VMs[id].pendingView(); len(view) != 2 {
				w.failf("VM %d ends with leftovers: %v", id, view)
			}
		}
	}
}

func (w *swarm) newVolume() *volume {
	v := &volume{name: fmt.Sprintf("pvc-%04d", len(w.vols)), storage: "san", size: int64(1+w.Rand.IntN(4)) * gib}
	if w.Rand.IntN(3) == 0 {
		v.storage = "local"
	}

	v.maxSize = v.size

	return v
}

// runSwarm returns the violated property, or "", and the run's hash.
func runSwarm(t *testing.T, seed uint64, cfg swarmConfig) (violation string, hash uint64, trace string) {
	t.Helper()

	world := cluster()
	world.ConfigTime, world.DeleteTime, world.ResizeTime = 300*time.Millisecond, 2*time.Second, time.Second

	s := Run(t, seed, world, func(s *Sim) {
		w := &swarm{Sim: s, cfg: cfg}
		s.Check = w.check

		if cfg.splitPods {
			s.SplitPods()
		}

		w.run()
		violation = w.violation
	})

	return violation, s.Hash(), s.Trace()
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}

	return def
}

var swarmProfiles = map[string]swarmConfig{
	"calm":    {actions: 60, workers: 4},
	"slow":    {actions: 60, workers: 6, faults: Faults{MaxLatency: 2 * time.Second}},
	"errors":  {actions: 60, workers: 4, faults: Faults{Error: 0.05, Lost: 0.05, MaxLatency: 200 * time.Millisecond}},
	"hotplug": {actions: 60, workers: 4, hotplug: 0.3, faults: Faults{MaxLatency: 100 * time.Millisecond}},
	"overlap": {actions: 150, workers: 8, faults: Faults{MaxLatency: 200 * time.Millisecond}},
	"pods":    {actions: 150, workers: 8, splitPods: true, faults: Faults{MaxLatency: 200 * time.Millisecond}},
	"abandon": {actions: 80, workers: 6, abandon: 0.02, lock: 0.3, faults: Faults{MaxLatency: 200 * time.Millisecond}},
	"storage": {actions: 60, workers: 4, statsLoss: 0.1},
	"hostile": {actions: 80, workers: 8, splitPods: true, abandon: 0.01, lock: 0.1, hotplug: 0.2, statsLoss: 0.1, faults: Faults{Error: 0.1, Lost: 0.1, MaxLatency: time.Second}},
}

// TestSwarm runs random workloads that stay clear of the known bugs. SIM_SEED replays one
// seed, SIM_SEEDS sets how many run per profile and SIM_FROM the first of them.
func TestSwarm(t *testing.T) {
	t.Parallel()

	defCount := 40
	if testing.Short() {
		defCount = 5
	}

	from, count := envInt("SIM_FROM", 1), envInt("SIM_SEEDS", defCount)
	if seed := envInt("SIM_SEED", 0); seed > 0 {
		from, count = seed, 1
	}

	for _, name := range sortedKeys(swarmProfiles) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			for seed := from; seed < from+count; seed++ {
				if v, _, trace := runSwarm(t, uint64(seed), swarmProfiles[name]); v != "" {
					t.Fatalf("seed %d: %s\nreplay: SIM_SEED=%d go test ./test/sim -run 'TestSwarm/%s' -v\n%s", seed, v, seed, name, trace)
				}
			}
		})
	}
}

// TestSwarmIsDeterministic runs seeds twice: equal hashes mean every request, reply, fault and
// time was the same.
func TestSwarmIsDeterministic(t *testing.T) {
	seeds := uint64(20)
	if testing.Short() {
		seeds = 4
	}

	for seed := range seeds {
		_, a, _ := runSwarm(t, seed, swarmProfiles["hostile"])
		_, b, _ := runSwarm(t, seed, swarmProfiles["hostile"])

		if a != b {
			t.Errorf("seed %d: runs differ: %x and %x", seed, a, b)
		}
	}
}
