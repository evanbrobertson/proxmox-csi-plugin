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
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sergelogvinov/proxmox-csi-plugin/pkg/csi"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// knownBug records a behavior that is wrong today. It passes while the bug
// reproduces and fails once it does not, so a fix has to delete the entry.
// SIM_STRICT=1 turns every entry into an ordinary failing test.
func knownBug(t *testing.T, s *Sim, reproduced bool, what string) {
	t.Helper()

	switch {
	case reproduced && os.Getenv("SIM_STRICT") == "1":
		t.Errorf("%s\n%s", what, s.Trace())
	case reproduced:
		t.Logf("KNOWN BUG reproduced: %s", what)
	default:
		t.Errorf("no longer reproduces, make this an ordinary test: %s\n%s", what, s.Trace())
	}
}

func must(t testing.TB, err error) {
	t.Helper()

	if err != nil {
		t.Fatalf("setup: %v", err)
	}
}

const (
	sanA = region + "//san/vm-9999-pvc-a"
	sanB = region + "//san/vm-9999-pvc-b"
)

// sanCluster has volumes a and b on shared storage.
func sanCluster() *World {
	w := cluster()
	w.Storages["san"].AddVol("", "vm-9999-pvc-a", gib)
	w.Storages["san"].AddVol("", "vm-9999-pvc-b", gib)

	return w
}

// classObjects are a volume's PersistentVolume and the VolumeAttributesClass it names.
func classObjects(id string) []runtime.Object {
	class := &storagev1.VolumeAttributesClass{DriverName: csi.DriverName, Parameters: map[string]string{"diskIOPS": "100"}}
	class.Name = "limited"

	pv := &corev1.PersistentVolume{}
	pv.Name = strings.TrimPrefix(id[strings.LastIndex(id, "/")+1:], "vm-9999-")
	pv.Spec.VolumeAttributesClassName = &class.Name
	pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: csi.DriverName, VolumeHandle: id}

	return []runtime.Object{class, pv}
}

// A copy that outlives the sidecar timeout is still running when the retry comes.
// The retry finds the volume, at full size, and reports it as finished.
func TestPartialClone(t *testing.T) {
	w := cluster()
	w.CopyTime = 10 * time.Minute
	w.Storages["local"].AddVol("pve-1", "vm-9999-pvc-src", gib)

	req := createReq("pvc-clone", "local", "pve-1", gib)
	req.VolumeContentSource = &proto.VolumeContentSource{Type: &proto.VolumeContentSource_Volume{
		Volume: &proto.VolumeContentSource_VolumeSource{VolumeId: region + "/pve-1/local/vm-9999-pvc-src"},
	}}

	Run(t, 1, w, func(s *Sim) {
		if _, err := s.Create(req); err == nil {
			t.Fatal("setup: the first call should time out")
		}

		_, err := s.Create(req)
		v := w.Vol("local", "pve-1", "vm-9999-pvc-clone")

		if err == nil || !v.Partial {
			t.Errorf("CreateVolume: %v while the copy still runs, want an error", err)
		}
	})
}

func TestPartialSnapshot(t *testing.T) {
	w := cluster()
	w.CopyTime = 10 * time.Minute
	w.Storages["local"].AddVol("pve-1", "vm-9999-pvc-src", gib)

	Run(t, 1, w, func(s *Sim) {
		var snap *proto.Snapshot

		take := func(ctx context.Context) error {
			r, err := s.Svc.CreateSnapshot(ctx, &proto.CreateSnapshotRequest{SourceVolumeId: region + "/pve-1/local/vm-9999-pvc-src", Name: "snapshot-1"})
			snap = r.GetSnapshot()

			return err
		}

		if s.Do("snapshot", take) == nil {
			t.Fatal("setup: the first call should time out")
		}

		err := s.Do("snapshot retry", take)
		v := w.Vol("local", "pve-1", "vm-9999-snapshot-1")

		if err == nil || !v.Partial {
			t.Errorf("CreateSnapshot: %v, ready %v while the copy still runs, want an error", err, snap.GetReadyToUse())
		}
	})
}

// storageUnknown stops the statistics: a storage that pvestatd has not reported is "unknown",
// not gone. A lookup that takes it for "not found" makes detach and delete succeed without
// doing anything, and the volume can then be attached to a second VM.
func storageUnknown(w *World) {
	for _, n := range w.Nodes {
		w.Storages["san"].NoStats[n] = true
	}
}

func storageInactive(w *World) {
	for _, n := range w.Nodes {
		w.Storages["san"].Inactive[n] = true
	}
}

// Whether a VM has a volume does not depend on the storage.
func TestUnpublishWithoutStorage(t *testing.T) {
	for name, lose := range map[string]func(w *World){
		"unknown":  storageUnknown,
		"inactive": storageInactive,
		"removed":  func(w *World) { delete(w.Storages, "san") },
	} {
		t.Run(name, func(t *testing.T) {
			w := sanCluster()

			Run(t, 1, w, func(s *Sim) {
				_, err := s.Publish(sanA, "worker-1", nil)
				must(t, err)
				lose(w)

				if err := s.Unpublish(sanA, "worker-1"); err != nil || len(w.DiskSlots(101, "san:vm-9999-pvc-a")) != 0 {
					t.Errorf("unpublish: %v; the volume is on %v", err, w.DiskSlots(101, "san:vm-9999-pvc-a"))
				}
			})
		})
	}
}

func TestDeleteWithoutStorage(t *testing.T) {
	for name, tc := range map[string]struct {
		lose func(w *World)
		want codes.Code
	}{
		"unknown":  {storageUnknown, codes.Unavailable},
		"inactive": {storageInactive, codes.Unavailable},
		"broken": {func(w *World) {
			for _, n := range w.Nodes {
				w.Storages["san"].Broken[n] = true
			}
		}, codes.Internal},
		"removed": {func(w *World) { delete(w.Storages, "san") }, codes.FailedPrecondition},
	} {
		t.Run(name, func(t *testing.T) {
			w := sanCluster()

			Run(t, 1, w, func(s *Sim) {
				tc.lose(w)

				if err := s.Do("delete", s.deleteFn(sanA)); status.Code(err) != tc.want {
					t.Errorf("delete: %v, want %s", err, tc.want)
				}
			})
		})
	}
}

// A replicated volume has no zone in its ID and is only on some nodes. When the storage is
// unknown on one of those, the other nodes cannot tell that the volume is gone.
func TestStorageUnknownOnOneNode(t *testing.T) {
	const disk = "vm-9999-pvc-rep"

	w := cluster()
	zfs := w.AddStorage("zfs", "zfspool", false)
	zfs.AddVol("pve-1", disk, gib)

	Run(t, 1, w, func(s *Sim) {
		id := region + "//zfs/" + disk

		_, err := s.Publish(id, "worker-1", nil)
		must(t, err)

		zfs.NoStats["pve-1"] = true

		must(t, s.Unpublish(id, "worker-1"))

		if err := s.Do("delete", s.deleteFn(id)); status.Code(err) != codes.Unavailable {
			t.Errorf("delete: %v, want Unavailable", err)
		}

		clear(zfs.NoStats)
		must(t, s.Do("delete", s.deleteFn(id)))

		if w.Vol("zfs", "pve-1", disk) != nil {
			t.Error("the retry has to delete the volume")
		}
	})
}

// Every node sees the same volumes of a shared storage, so one that can be asked is enough.
func TestSharedStorageUnknownOnOneNode(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		w.Storages["san"].NoStats["pve-1"] = true

		must(t, s.Do("delete", s.deleteFn(sanA)))
		must(t, s.Do("delete again", s.deleteFn(sanA)))
	})
}

// CSI: a volume published to another node must be refused with FAILED_PRECONDITION. This is
// the only guard: Kubernetes starts the next attach while the last detach still fails.
func TestPublishToSecondNode(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		_, err = s.Publish(sanA, "worker-1", nil)
		must(t, err) // the same node again is fine

		_, err = s.Publish(sanA, "worker-2", nil)
		if status.Code(err) != codes.FailedPrecondition || len(w.DiskSlots(102, "san:vm-9999-pvc-a")) != 0 {
			t.Errorf("publish to a second VM: %v, want FailedPrecondition; it is on %v", err, w.DiskSlots(102, "san:vm-9999-pvc-a"))
		}

		must(t, s.Unpublish(sanA, "worker-1"))
		_, err = s.Publish(sanA, "worker-2", nil)
		must(t, err)
	})
}

// Two calls for one volume hold two different VM locks.
func TestPublishToTwoNodesAtOnce(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		one := s.Go("publish 1", s.publishFn(sanA, "worker-1", nil, nil))
		s.StopBefore(one, "POST", "/config")

		two := s.Go("publish 2", s.publishFn(sanA, "worker-2", nil, nil))
		for range 100 { // as far as it gets while the first call waits
			if slices.ContainsFunc(s.pending(), func(c *call) bool { return c.op == two }) {
				s.step(func(c *call) bool { return c.op == two })
			} else {
				time.Sleep(10 * time.Millisecond)
			}
		}

		s.Finish(one)
		s.Finish(two)

		on1, on2 := w.DiskSlots(101, "san:vm-9999-pvc-a"), w.DiskSlots(102, "san:vm-9999-pvc-a")
		if one.Err != nil || status.Code(two.Err) != codes.FailedPrecondition || len(on1) != 1 || len(on2) != 0 {
			t.Errorf("publish: %v; %v, want FailedPrecondition; the volume is on %v of VM 101 and %v of VM 102", one.Err, two.Err, on1, on2)
		}
	})
}

// A config that cannot be read may hold the volume.
func TestPublishNeedsEveryConfig(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		op := s.Go("publish", s.publishFn(sanA, "worker-1", nil, nil))
		s.StopBefore(op, "GET", "/qemu/102/pending")
		s.ServeOthers(op, "/qemu/102/pending")
		delete(w.VMs, 102)
		s.Finish(op)

		if status.Code(op.Err) != codes.Unavailable || len(w.DiskSlots(101, "san:vm-9999-pvc-a")) != 0 {
			t.Errorf("publish: %v, want Unavailable", op.Err)
		}
	})
}

// A failed hotplug left in another VM's pending config will attach on its next reboot,
// so a second VM must not attach the same volume.
func TestPublishRefusesPendingOnOtherVM(t *testing.T) {
	w := sanCluster()
	w.VMs[102].PendingSet["scsi1"] = "san:vm-9999-pvc-a,size=1G"

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		if status.Code(err) != codes.FailedPrecondition || len(w.DiskSlots(101, "san:vm-9999-pvc-a")) != 0 {
			t.Errorf("publish with pending disk on VM 102: %v, want FailedPrecondition; VM 101 has %v", err, w.DiskSlots(101, "san:vm-9999-pvc-a"))
		}
	})
}

// Legacy shared-storage volume IDs still carry a zone segment; attach must still check VMs
// on every other node.
func TestPublishLegacySharedVolumeChecksAllNodes(t *testing.T) {
	w := sanCluster()
	w.VMs[102].Current["scsi1"] = "san:vm-9999-pvc-a,size=1G"
	legacyID := region + "/pve-1/san/vm-9999-pvc-a"

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(legacyID, "worker-1", nil)
		if status.Code(err) != codes.FailedPrecondition || len(w.DiskSlots(101, "san:vm-9999-pvc-a")) != 0 {
			t.Errorf("publish legacy shared volume: %v, want FailedPrecondition; VM 101 has %v", err, w.DiskSlots(101, "san:vm-9999-pvc-a"))
		}
	})
}

// A static PV whose disk name carries a real guest's VMID (vm-102-disk-1) must not skip
// that guest in the double-attach check.
func TestPublishStaticPVChecksOwnerVM(t *testing.T) {
	w := sanCluster()
	w.Storages["san"].AddVol("", "vm-102-disk-1", gib)
	w.VMs[102].Current["scsi1"] = "san:vm-102-disk-1,size=1G"
	staticID := region + "//san/vm-102-disk-1"

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(staticID, "worker-1", nil)
		if status.Code(err) != codes.FailedPrecondition || len(w.DiskSlots(101, "san:vm-102-disk-1")) != 0 {
			t.Errorf("publish static PV still on VM 102: %v, want FailedPrecondition; VM 101 has %v", err, w.DiskSlots(101, "san:vm-102-disk-1"))
		}
	})
}

// The disk of a VM that the plugin did not set up can be on any bus.
func TestPublishChecksEveryBus(t *testing.T) {
	for _, slot := range []string{"scsi1", "virtio1", "sata1", "ide1"} {
		t.Run(slot, func(t *testing.T) {
			w := sanCluster()
			w.Storages["san"].AddVol("", "vm-102-disk-1", gib)
			w.VMs[102].Current[slot] = "san:vm-102-disk-1,size=1G"

			Run(t, 1, w, func(s *Sim) {
				_, err := s.Publish(region+"//san/vm-102-disk-1", "worker-1", nil)
				if status.Code(err) != codes.FailedPrecondition || len(w.DiskSlots(101, "san:vm-102-disk-1")) != 0 {
					t.Errorf("publish: %v, want FailedPrecondition; VM 101 has %v", err, w.DiskSlots(101, "san:vm-102-disk-1"))
				}
			})
		})
	}
}

// What must not stop an attach: a node that is gone, and a disk with a similar name.
func TestPublishIgnoresOthers(t *testing.T) {
	w := sanCluster()
	w.Storages["san"].AddVol("", "vm-9999-pvc-a-2", gib)
	w.VMs[102].Current["scsi1"] = "san:vm-9999-pvc-a-2,size=1G"
	w.VMs[102].Current["scsi2"] = "local:vm-9999-pvc-a,size=1G"
	w.Offline = map[string]bool{w.VMs[103].Node: true}
	w.VMs[103].Current["scsi1"] = "san:vm-9999-pvc-b,size=1G"

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)
	})
}

// overtake tries to run detach and then attach to their ends while op waits in the middle of
// its work, then lets op finish. A lock that covers op makes them wait for it instead.
func (s *Sim) overtake(op *Op, detachFn, attachFn func(context.Context) error) {
	s.T.Helper()

	for i, fn := range []func(context.Context) error{detachFn, attachFn} {
		next := s.Go([]string{"detach", "attach"}[i], fn)

		for end := time.Now().Add(10 * time.Second); !s.ended(next) && time.Now().Before(end); synctest.Wait() {
			if slices.ContainsFunc(s.pending(), func(c *call) bool { return c.op == next }) {
				s.step(func(c *call) bool { return c.op == next })
			} else {
				time.Sleep(100 * time.Millisecond)
			}
		}

		if !s.ended(next) {
			s.Finish(op)
			s.Finish(next)
		}

		must(s.T, next.Err)
	}

	s.Finish(op)
}

// Expand looks up the slot of the volume and then resizes the slot. A detach and an attach in
// between would put another volume into it.
func TestExpandHoldsSlot(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		expand := s.Go("expand a", s.expandFn(sanA, 5*gib))
		s.StopBefore(expand, "PUT", "/resize")
		s.overtake(expand, s.unpublishFn(sanA, "worker-1"), s.publishFn(sanB, "worker-1", nil, nil))

		a, b := w.Vol("san", "", "vm-9999-pvc-a").Size, w.Vol("san", "", "vm-9999-pvc-b").Size
		if expand.Err != nil || a != 5*gib || b != gib {
			t.Errorf("expand: %v, a is %d and b is %d bytes", expand.Err, a, b)
		}
	})
}

// The volume leaves before the call has the lock: nothing may be resized.
func TestExpandAfterMove(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		expand := s.Go("expand a", s.expandFn(sanA, 5*gib))
		s.StopBefore(expand, "GET", "/qemu/103/pending")
		s.ServeOthers(expand, "/qemu/103/pending") // the lookup has read VM 101 now

		must(t, s.Unpublish(sanA, "worker-1"))
		_, err = s.Publish(sanB, "worker-1", nil)
		must(t, err)
		s.Finish(expand)

		a, b := w.Vol("san", "", "vm-9999-pvc-a").Size, w.Vol("san", "", "vm-9999-pvc-b").Size
		if status.Code(expand.Err) != codes.Aborted || a != gib || b != gib {
			t.Errorf("expand: %v, want Aborted; a is %d and b is %d bytes", expand.Err, a, b)
		}
	})
}

// The same for modify: the caller learns that the volume moved, and no drive is written.
func TestModifyAfterMove(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		modify := s.Go("modify a", s.modifyFn(sanA, map[string]string{"diskIOPS": "100"}))
		s.StopBefore(modify, "GET", "/qemu/103/pending")
		s.ServeOthers(modify, "/qemu/103/pending") // the lookup has read VM 101 now

		must(t, s.Unpublish(sanA, "worker-1"))
		_, err = s.Publish(sanB, "worker-1", nil)
		must(t, err)
		s.Finish(modify)

		a, b := w.DiskSlots(101, "san:vm-9999-pvc-a"), w.Drive(101, "scsi1")
		if status.Code(modify.Err) != codes.Aborted || len(a) != 0 || strings.Contains(b, "iops_rd") {
			t.Errorf("modify: %v, want Aborted; a is on %v and the slot of b is %q", modify.Err, a, b)
		}
	})
}

// Modify writes the drive back into the slot it read earlier, also without the lock.
func TestModifyHoldsSlot(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		modify := s.Go("modify a", s.modifyFn(sanA, map[string]string{"diskIOPS": "100"}))
		s.StopBefore(modify, "POST", "/config")
		s.overtake(modify, s.unpublishFn(sanA, "worker-1"), s.publishFn(sanB, "worker-1", nil, nil))

		a, b := w.DiskSlots(101, "san:vm-9999-pvc-a"), w.DiskSlots(101, "san:vm-9999-pvc-b")
		if modify.Err != nil || len(a) != 0 || len(b) != 1 {
			t.Errorf("modify: %v; the detached volume is on %v and the live one on %v", modify.Err, a, b)
		}
	})
}

// The same write, after the volume moved: one volume, two VMs. Two kernels that mount one
// ext4 or xfs filesystem corrupt it.
func TestModifyDoubleAttach(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		modify := s.Go("modify a", s.modifyFn(sanA, map[string]string{"diskIOPS": "100"}))
		s.StopBefore(modify, "POST", "/config")
		s.overtake(modify, s.unpublishFn(sanA, "worker-1"), s.publishFn(sanA, "worker-2", nil, nil))

		one, two := w.DiskSlots(101, "san:vm-9999-pvc-a"), w.DiskSlots(102, "san:vm-9999-pvc-a")
		if modify.Err != nil || len(one) != 0 || len(two) != 1 {
			t.Errorf("modify: %v; the volume is on %v of VM 101 and %v of VM 102", modify.Err, one, two)
		}
	})
}

// The name of one volume can be the start of the name of another one.
func TestPublishMatchesWholeName(t *testing.T) {
	w := cluster()
	w.Storages["san"].AddVol("", "vm-9999-data", gib)
	w.Storages["san"].AddVol("", "vm-9999-data-2", gib)

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(region+"//san/vm-9999-data-2", "worker-1", nil)
		must(t, err)

		pc, err := s.Publish(region+"//san/vm-9999-data", "worker-1", nil)
		must(t, err)

		if got := w.Slot(101, "scsi"+pc["lun"]); got != "san:vm-9999-data" {
			t.Errorf("publishing data returned the slot of %s", got)
		}
	})
}

func TestUnpublishMatchesStorage(t *testing.T) {
	w := sanCluster()
	w.AddStorage("san2", "lvm", true).AddVol("", "vm-9999-pvc-a", gib)

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)
		must(t, s.Unpublish(region+"//san2/vm-9999-pvc-a", "worker-1"))

		if len(w.DiskSlots(101, "san:vm-9999-pvc-a")) != 1 {
			t.Error("unpublishing the volume of san2 detached the one of san")
		}
	})
}

// With a volume on two VMs, the VM and the slot have to come from the same match.
func TestExpandWithTwoMatches(t *testing.T) {
	w := sanCluster()
	w.VMs[101].Current["scsi1"] = "san:vm-9999-pvc-a"
	w.VMs[101].Current["scsi2"] = "san:vm-9999-pvc-b"
	w.VMs[102].Current["scsi2"] = "san:vm-9999-pvc-a"

	Run(t, 1, w, func(s *Sim) {
		err := s.Do("expand a", s.expandFn(sanA, 5*gib))
		if a, b := w.Vol("san", "", "vm-9999-pvc-a").Size, w.Vol("san", "", "vm-9999-pvc-b").Size; err != nil || a != 5*gib || b != gib {
			t.Errorf("expand: %v, a is %d and b is %d bytes", err, a, b)
		}
	})
}

// A clone larger than its source is grown at publish. Only the publish that does the
// resize tells the node to grow the filesystem.
func TestKnownResizeFlagLost(t *testing.T) {
	w := cluster()
	w.Storages["local"].AddVol("pve-1", "vm-9999-pvc-a", gib)

	Run(t, 1, w, func(s *Sim) {
		vc := map[string]string{"resizeRequired": "1", "resizeSizeBytes": "5368709120"}
		id := region + "/pve-1/local/vm-9999-pvc-a"

		op := s.Go("publish", s.publishFn(id, "worker-1", vc, nil))
		for !strings.HasSuffix(s.lastServed(), "/resize -> 200") {
			s.Step()
		}

		op.cancel() // the controller restarts, or the sidecar times out
		s.Finish(op)

		pc, err := s.Publish(id, "worker-1", vc)
		knownBug(t, s, err == nil && pc["resizeRequired"] == "" && w.Vol("local", "pve-1", "vm-9999-pvc-a").Size == 5*gib,
			"the retry no longer asks for a filesystem resize: the claim says 5Gi, the filesystem stays 1Gi")
	})
}

func TestReplicatedCloneResize(t *testing.T) {
	w := cluster()
	w.AddStorage("zfs", "zfspool", false).AddVol("pve-1", "vm-9999-pvc-src", gib)

	Run(t, 1, w, func(s *Sim) {
		req := createReq("pvc-rep", "zfs", "pve-1", 5*gib)
		req.Parameters["replicate"] = "true"
		req.Parameters["replicateZones"] = "pve-1,pve-2"
		req.VolumeContentSource = &proto.VolumeContentSource{Type: &proto.VolumeContentSource_Volume{
			Volume: &proto.VolumeContentSource_VolumeSource{VolumeId: region + "/pve-1/zfs/vm-9999-pvc-src"},
		}}

		vol, err := s.Create(req)
		must(t, err)

		_, err = s.Publish(vol.GetVolumeId(), "worker-1", vol.GetVolumeContext())
		if err != nil || w.Vol("zfs", "pve-1", "vm-9999-pvc-rep") == nil && w.Vol("zfs", "pve-1", "vm-10000-pvc-rep") == nil {
			t.Errorf("publish a replicated clone that is larger than its source: %v", err)
		}
	})
}

// A CreateVolume whose reply was lost must succeed when repeated.
func TestKnownReplicationNotIdempotent(t *testing.T) {
	w := cluster()
	w.AddStorage("zfs", "zfspool", false)

	Run(t, 1, w, func(s *Sim) {
		req := createReq("pvc-rep", "zfs", "pve-1", gib)
		req.Parameters["replicate"] = "true"
		req.Parameters["replicateZones"] = "pve-1,pve-2"

		_, err := s.Create(req)
		must(t, err)

		_, err = s.Create(req)
		knownBug(t, s, err != nil && strings.Contains(err.Error(), "already exists"), "repeating CreateVolume fails: the replication job already exists")
	})
}

func TestAttributesClassAtAttach(t *testing.T) {
	w := cluster()
	w.Kube = classObjects(sanA)

	Run(t, 1, w, func(s *Sim) {
		req := createReq("pvc-a", "san", "", gib)
		req.MutableParameters = map[string]string{"diskIOPS": "100"}

		vol, err := s.Create(req)
		must(t, err)
		pc, err := s.Publish(vol.GetVolumeId(), "worker-1", vol.GetVolumeContext())
		must(t, err)

		if drive := w.Drive(101, "scsi"+pc["lun"]); !strings.Contains(drive, "iops_rd=100") {
			t.Errorf("the VolumeAttributesClass limit is missing after the attach: %s", drive)
		}
	})
}

func TestModifySurvivesReattach(t *testing.T) {
	w := sanCluster()
	w.Kube = classObjects(sanA)

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)
		must(t, s.Do("modify", s.modifyFn(sanA, map[string]string{"diskIOPS": "100"})))

		if !strings.Contains(w.Drive(101, "scsi1"), "iops_rd=100") {
			t.Fatal("setup: the limit was not applied")
		}

		must(t, s.Unpublish(sanA, "worker-1"))
		pc, err := s.Publish(sanA, "worker-2", nil)
		must(t, err)

		if drive := w.Drive(102, "scsi"+pc["lun"]); !strings.Contains(drive, "iops_rd=100") {
			t.Errorf("the modified limit is gone after the pod moved: %s", drive)
		}
	})
}

// Proxmox counts "WARNINGS: n" as success, for short tasks and for those that outlive the held reply.
func TestTaskWarningIsSuccess(t *testing.T) {
	for _, took := range []time.Duration{300 * time.Millisecond, 8 * time.Second, 40 * time.Second} {
		w := sanCluster()
		w.Warnings, w.ConfigTime = true, took

		Run(t, 1, w, func(s *Sim) {
			start := time.Now()

			if _, err := s.Publish(sanA, "worker-1", nil); err != nil {
				t.Errorf("an attach that ended with warnings after %s: %v", took, err)
			}

			if over := time.Since(start) - took; over > 5*time.Second {
				t.Errorf("an attach of %s was noticed %s late", took, over)
			}
		})
	}
}

// A volume copy that ends with "WARNINGS: n" succeeded in Proxmox and must not be deleted.
func TestCopyWarningKeepsVolume(t *testing.T) {
	w := cluster()
	w.Warnings, w.CopyTime = true, time.Second
	w.Storages["local"].AddVol("pve-1", "vm-9999-pvc-src", gib)

	req := createReq("pvc-clone", "local", "pve-1", gib)
	req.VolumeContentSource = &proto.VolumeContentSource{Type: &proto.VolumeContentSource_Volume{
		Volume: &proto.VolumeContentSource_VolumeSource{VolumeId: region + "/pve-1/local/vm-9999-pvc-src"},
	}}

	Run(t, 1, w, func(s *Sim) {
		if _, err := s.Create(req); err != nil {
			t.Fatalf("clone with task warnings failed: %v", err)
		}

		if v := w.Vol("local", "pve-1", "vm-9999-pvc-clone"); v == nil || v.Partial {
			t.Errorf("cloned volume after warning: got %+v, want complete volume", v)
		}
	})
}

func TestKnownCreateIgnoresLimitAndSize(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		req := createReq("pvc-new", "san", "", gib)
		req.CapacityRange.RequiredBytes = 600 << 20
		req.CapacityRange.LimitBytes = 700 << 20

		_, err := s.Create(req)
		over := w.Vol("san", "", "vm-9999-pvc-new").Size
		knownBug(t, s, status.Code(err) != codes.OutOfRange && over > req.CapacityRange.LimitBytes, "CreateVolume allocated more than limit_bytes")

		vol, err := s.Create(createReq("pvc-a", "san", "", 9*gib))
		knownBug(t, s, err == nil && vol.GetCapacityBytes() == 9*gib && w.Vol("san", "", "vm-9999-pvc-a").Size == gib,
			"CreateVolume reported 9Gi for an existing 1Gi volume")
	})
}

// The node plugin accepts a limit of VolumesPerNodeHardLimit; the controller has the slots
// scsi1 to scsi29.
func TestKnownSlotLimit(t *testing.T) {
	w := cluster()

	id := func(i int) string { return fmt.Sprintf("vm-9999-pvc-%03d", i) }
	for i := range csi.VolumesPerNodeHardLimit {
		w.Storages["san"].AddVol("", id(i), gib)
	}

	Run(t, 1, w, func(s *Sim) {
		attached := 0
		for ; attached < csi.VolumesPerNodeHardLimit; attached++ {
			if _, err := s.Publish(region+"//san/"+id(attached), "worker-1", nil); err != nil {
				if !strings.Contains(err.Error(), "no free lun") {
					t.Fatalf("volume %d: %v", attached, err)
				}

				break
			}
		}

		knownBug(t, s, attached < csi.VolumesPerNodeHardLimit, fmt.Sprintf("only %d of an accepted %d volumes have a slot", attached, csi.VolumesPerNodeHardLimit))
	})
}

// The attach and detach waits sleep without the call's context, inside the VM lock.
func TestCanceledDetachReleasesLock(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		op := s.Go("detach", s.unpublishFn(sanA, "worker-1"))
		s.StopBefore(op, "PUT", "/unlink")
		s.Step()

		// Another disk change puts the volume back while the detach waits, so the wait has to poll again.
		w.VMs[101].Current["scsi1"] = "san:vm-9999-pvc-a"

		for len(s.pending()) > 0 {
			s.Step()
		}

		op.cancel()

		canceled := time.Now()

		s.Finish(op)

		held := op.End.Sub(canceled)
		if held > 0 {
			t.Errorf("a canceled detach held the VM lock for another %s", held)
		}
	})
}
