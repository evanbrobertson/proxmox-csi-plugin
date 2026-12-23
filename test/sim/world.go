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

// Package sim runs the CSI controller against a stateful model of a Proxmox VE
// cluster, under a fake clock and a seeded scheduler. See README.md.
package sim

import (
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
)

const (
	statusRunning = "running"
	exitOK        = "OK"
	sharedNode    = "" // volume key of a storage every node sees
)

// World is the state of one simulated Proxmox cluster. Its transitions follow
// the Proxmox VE sources (pve-storage, qemu-server, pve-manager); the comment
// on each transition names the rule it models.
type World struct {
	mu sync.Mutex

	Now     func() time.Time
	Nodes   []string        // members of the cluster; a VM on another node is a leftover config
	Offline map[string]bool // nodes that left the cluster
	// NodeNoStats holds the nodes that are listed as "unknown": they have sent no statistics,
	// and still answer.
	NodeNoStats map[string]bool
	VMs         map[int]*VM
	Storages    map[string]*Storage
	Tasks       map[string]*Task
	Jobs        map[string]*Job

	// Durations of background tasks. Zero completes a task before the next request.
	ConfigTime, CopyTime, DeleteTime, ResizeTime time.Duration
	// Warnings makes every successful task end in "WARNINGS: 1", which Proxmox
	// counts as success (PVE::UPID::status_is_error).
	Warnings bool
	// FailTask counts, for each kind of task, the next ones that fail without any effect.
	FailTask map[string]int

	// Kube holds Kubernetes objects that the controller can read, besides the nodes.
	Kube []runtime.Object

	taskSeq int
}

// VM is a QEMU guest. Current is the applied configuration; PendingSet and
// PendingDel are what a failed hotplug or hot-unplug leaves behind.
type VM struct {
	ID         int
	Name       string
	Node       string
	Status     string
	Current    map[string]string
	PendingSet map[string]string
	PendingDel map[string]bool

	// lockedUntil is when the last holder of the config lock gives it back.
	lockedUntil time.Time

	// NoStats is set while pvestatd has not reported the guest.
	NoStats bool

	// FailHotplug and FailUnplug count upcoming disk changes that fail and stay pending.
	FailHotplug, FailUnplug int
}

// Storage is a storage definition with its volumes, keyed by node unless Shared.
type Storage struct {
	ID     string
	Type   string
	Shared bool
	Nodes  []string // empty: every node
	Avail  int64
	Vols   map[string]map[string]*Vol
	// NoStats lists nodes whose pvestatd has not reported the storage: it is then
	// listed as "unknown" rather than "available" (PVE::API2Tools::extract_storage_stats).
	NoStats map[string]bool
	// Inactive lists nodes that cannot reach the storage, such as an LVM volume group on a SAN.
	// They still answer, with "active": 0 and an empty list, and the storage stays "available"
	// until its old statistics expire.
	Inactive map[string]bool
	// Broken lists nodes where the list of volumes fails.
	Broken map[string]bool
}

// Vol is one allocated volume.
type Vol struct {
	Name string
	Size int64
	// Partial is set while a copy is still writing into the volume. The volume is
	// listed at full size from the start: LVMPlugin::volume_import allocates it, then runs dd.
	Partial bool
}

// Task is a background worker. apply runs once, when the task ends.
type Task struct {
	UPID, Node string
	Kind, ID   string
	End        time.Time
	Exit       string
	done       bool
	apply      func() error
}

// Job is a replication job.
type Job struct {
	ID, Target string
	Guest      int
}

// NewWorld returns an empty cluster with the given nodes.
func NewWorld(nodes ...string) *World {
	return &World{
		Now:      time.Now,
		Nodes:    nodes,
		VMs:      map[int]*VM{},
		Storages: map[string]*Storage{},
		Tasks:    map[string]*Task{},
		Jobs:     map[string]*Job{},
		FailTask: map[string]int{},

		NodeNoStats: map[string]bool{},
	}
}

// AddVM adds a running guest with a root disk on scsi0.
func (w *World) AddVM(id int, name, node string) *VM {
	vm := &VM{
		ID: id, Name: name, Node: node, Status: statusRunning,
		Current:    map[string]string{keyName: name, "scsi0": fmt.Sprintf("system:vm-%d-disk-0,size=32G", id)},
		PendingSet: map[string]string{},
		PendingDel: map[string]bool{},
	}
	w.VMs[id] = vm

	return vm
}

// AddStorage adds a storage definition.
func (w *World) AddStorage(id, typ string, shared bool, nodes ...string) *Storage {
	st := &Storage{
		ID: id, Type: typ, Shared: shared, Nodes: nodes, Avail: 1 << 50,
		Vols: map[string]map[string]*Vol{}, NoStats: map[string]bool{},
		Inactive: map[string]bool{}, Broken: map[string]bool{},
	}
	w.Storages[id] = st

	return st
}

// AddVol places a complete volume on the storage as seen from node.
func (s *Storage) AddVol(node, name string, size int64) *Vol {
	v := &Vol{Name: name, Size: size}
	s.vols(node)[name] = v

	return v
}

func (s *Storage) onNode(node string) bool {
	return len(s.Nodes) == 0 || slices.Contains(s.Nodes, node)
}

func (s *Storage) key(node string) string {
	if s.Shared {
		return sharedNode
	}

	return node
}

func (s *Storage) vols(node string) map[string]*Vol {
	k := s.key(node)
	if s.Vols[k] == nil {
		s.Vols[k] = map[string]*Vol{}
	}

	return s.Vols[k]
}

// Vol returns the volume as seen from node, or nil.
func (w *World) Vol(storage, node, name string) *Vol {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.settle()

	return w.Storages[storage].vols(node)[name]
}

// DiskSlots returns the slots of the guest that currently hold volid.
func (w *World) DiskSlots(vmid int, volid string) []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.settle()

	return w.VMs[vmid].slots(volid)
}

func (vm *VM) slots(volid string) []string {
	var out []string

	for k, v := range vm.Current {
		if isDisk(k) && driveFile(v) == volid {
			out = append(out, k)
		}
	}

	slices.Sort(out)

	return out
}

// Slot returns the volume in a slot of the guest's current configuration.
func (w *World) Slot(vmid int, slot string) string {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.settle()

	return driveFile(w.VMs[vmid].Current[slot])
}

// Drive returns the raw drive string of a slot.
func (w *World) Drive(vmid int, slot string) string {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.settle()

	return w.VMs[vmid].Current[slot]
}

// HoldLock makes another worker hold the config lock of a VM for d.
func (w *World) HoldLock(vmid int, d time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if until := w.Now().Add(d); until.After(w.VMs[vmid].lockedUntil) {
		w.VMs[vmid].lockedUntil = until
	}
}

// settle ends every task whose time has come, in order of end time.
func (w *World) settle() {
	now := w.Now()

	var due []*Task

	for _, t := range w.Tasks {
		if !t.done && !t.End.After(now) {
			due = append(due, t)
		}
	}

	slices.SortFunc(due, func(a, b *Task) int {
		if c := a.End.Compare(b.End); c != 0 {
			return c
		}

		return strings.Compare(a.UPID, b.UPID)
	})

	for _, t := range due {
		t.done = true
		t.Exit = exitOK

		if w.Warnings {
			t.Exit = "WARNINGS: 1"
		}

		if w.FailTask[t.Kind] > 0 {
			w.FailTask[t.Kind]--
			t.Exit = "command failed: exit code 5"

			continue
		}

		if err := t.apply(); err != nil {
			t.Exit = err.Error()
		}
	}
}

// fork starts a background task on node, as RPCEnvironment::fork_worker does.
func (w *World) fork(node, kind string, d time.Duration, apply func() error) string {
	return w.forkFor(node, kind, "", d, apply)
}

func (w *World) forkFor(node, kind, id string, d time.Duration, apply func() error) string {
	w.taskSeq++
	upid := fmt.Sprintf("UPID:%s:%08X:00000000:00000000:%s:%s:sim@pam:", node, w.taskSeq, kind, id)
	w.Tasks[upid] = &Task{UPID: upid, Node: node, Kind: kind, ID: id, End: w.Now().Add(d), apply: apply}
	w.settle()

	return upid
}

// lockTimeout is how long a worker waits for the config lock of a VM.
const lockTimeout = 10 * time.Second

// forkVM starts a task that changes a VM. The worker takes the config lock first
// (PVE::QemuConfig->lock_config). While it waits, the change shows only as a running task.
func (w *World) forkVM(vm *VM, kind string, d time.Duration, apply func() error) string {
	id, wait := strconv.Itoa(vm.ID), max(0, vm.lockedUntil.Sub(w.Now()))

	if wait > lockTimeout {
		return w.forkFor(vm.Node, kind, id, lockTimeout, func() error {
			return fmt.Errorf("can't lock file '/var/lock/qemu-server/lock-%s.conf' - got timeout", id)
		})
	}

	vm.lockedUntil = w.Now().Add(wait + d)

	return w.forkFor(vm.Node, kind, id, wait+d, apply)
}

func isDisk(key string) bool {
	n, ok := strings.CutPrefix(key, "scsi")
	if !ok {
		return false
	}

	_, err := strconv.Atoi(n)

	return err == nil
}

func driveFile(drive string) string {
	f, _, _ := strings.Cut(drive, ",")

	return strings.TrimPrefix(f, "file=")
}

// pendingView is the default GET config view: current with pending changes applied.
func (vm *VM) pendingView() map[string]string {
	out := maps.Clone(vm.Current)
	maps.Copy(out, vm.PendingSet)

	for k := range vm.PendingDel {
		delete(out, k)
	}

	return out
}

// pendingItems is GET .../pending: PVE::GuestHelpers::config_with_pending_array.
func (vm *VM) pendingItems() []map[string]any {
	items := []map[string]any{{keyKey: "digest", "value": vm.digest()}}

	for _, k := range sortedKeys(vm.Current) {
		item := map[string]any{keyKey: k, "value": vm.Current[k]}
		if v, ok := vm.PendingSet[k]; ok {
			item["pending"] = v
		}

		if vm.PendingDel[k] {
			item["delete"] = 1
		}

		items = append(items, item)
	}

	for _, k := range sortedKeys(vm.PendingSet) {
		if _, ok := vm.Current[k]; !ok {
			items = append(items, map[string]any{keyKey: k, "pending": vm.PendingSet[k]})
		}
	}

	return items
}

// digest is the checksum of the config file, which has the pending changes too.
func (vm *VM) digest() string {
	h := fnv.New64a()
	_, _ = fmt.Fprint(h, vm.Current, vm.PendingSet, vm.PendingDel) //nolint:errcheck // a hash does not fail

	return strconv.FormatUint(h.Sum64(), 16)
}

func (vm *VM) checkDigest(q url.Values) error {
	if d := q.Get("digest"); d != "" && d != vm.digest() {
		return errors.New("checksum mismatch (file change by other user?)")
	}

	return nil
}

// setDisk applies one drive value: QemuServer::vmconfig_update_disk. A slot that
// holds a different volume is hot-unplugged first and then reused.
func (w *World) setDisk(vm *VM, slot, value string) error {
	delete(vm.PendingDel, slot)
	vm.PendingSet[slot] = value

	storageID, name, ok := strings.Cut(driveFile(value), ":")
	if !ok {
		return fmt.Errorf("400 %s: unable to parse volume ID", slot)
	}

	st := w.Storages[storageID]
	if st == nil || !st.onNode(vm.Node) || st.vols(vm.Node)[name] == nil {
		return fmt.Errorf("400 %s: volume '%s' does not exist", slot, driveFile(value))
	}

	if vm.FailHotplug > 0 && driveFile(vm.Current[slot]) != driveFile(value) {
		vm.FailHotplug--

		return fmt.Errorf("400 %s: hotplug problem - adding drive failed", slot)
	}

	vm.Current[slot] = value
	delete(vm.PendingSet, slot)

	return nil
}

// unlink removes a slot: PUT .../unlink is update_vm_api with delete=<slot>.
func (w *World) unlink(vm *VM, slot string) error {
	delete(vm.PendingSet, slot)

	if _, ok := vm.Current[slot]; !ok {
		return nil
	}

	if vm.FailUnplug > 0 {
		vm.FailUnplug--
		vm.PendingDel[slot] = true

		return fmt.Errorf("400 %s: hotplug problem - error unplugging device", slot)
	}

	delete(vm.Current, slot)
	delete(vm.PendingDel, slot)

	return nil
}

// resize grows the volume in a slot: PVE::API2::Qemu resize_vm. It resolves the
// slot when the worker runs, so it resizes whatever disk is there by then.
func (w *World) resize(vm *VM, slot string, size int64) error {
	drive, ok := vm.Current[slot]
	if !ok {
		return fmt.Errorf("disk '%s' does not exist", slot)
	}

	storageID, name, _ := strings.Cut(driveFile(drive), ":")

	v := w.Storages[storageID].vols(vm.Node)[name]
	if v == nil {
		return fmt.Errorf("volume '%s' does not exist", driveFile(drive))
	}

	if size < v.Size {
		return fmt.Errorf("shrinking disks is not supported")
	}

	v.Size = size

	return nil
}
