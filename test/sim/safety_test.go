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
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Directed tests for states of a cluster in which the plugin must not attach a volume twice,
// must not touch another volume, and must not report work as done that is not.

// The sidecars that attach and that resize elect their leaders separately. In two pods they
// share no lock, so Proxmox has to refuse the late write.
func TestOvertakenByAnotherPod(t *testing.T) {
	for _, tc := range []struct {
		name, method, path string
		call               func(s *Sim) *Op
	}{
		{"expand", "PUT", "/resize", func(s *Sim) *Op { return s.Go("expand a", s.expandFn(sanA, 5*gib)) }},
		{"modify", "POST", "/config", func(s *Sim) *Op {
			return s.Go("modify a", s.modifyFn(sanA, map[string]string{"diskIOPS": "100"}))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := sanCluster()

			Run(t, 1, w, func(s *Sim) {
				s.SplitPods()

				_, err := s.Publish(sanA, "worker-1", nil)
				must(t, err)

				late := tc.call(s)
				s.StopBefore(late, tc.method, tc.path)

				must(t, s.Unpublish(sanA, "worker-1"))
				_, err = s.Publish(sanB, "worker-1", nil)
				must(t, err)
				s.Finish(late)

				a, b := w.DiskSlots(101, "san:vm-9999-pvc-a"), w.DiskSlots(101, "san:vm-9999-pvc-b")
				if size := w.Vol("san", "", "vm-9999-pvc-b").Size; status.Code(late.Err) != codes.Aborted || len(a) != 0 || len(b) != 1 || size != gib {
					t.Errorf("%v, want Aborted; a is on %v, b is on %v with %d bytes", late.Err, a, b, size)
				}
			})
		})
	}
}

// The controller stops while Proxmox still waits for the VM lock to do an attach. No view of the
// config shows the disk until then.
func TestUnpublishWhileAttachIsQueued(t *testing.T) {
	w := sanCluster()
	w.ConfigTime = 300 * time.Millisecond

	Run(t, 1, w, func(s *Sim) {
		w.HoldLock(101, 8*time.Second)

		attach := s.Go("publish", s.publishFn(sanA, "worker-1", nil, nil))
		for !strings.HasSuffix(s.lastServed(), "POST /nodes/pve-1/qemu/101/config -> 200") {
			s.Step()
		}

		attach.cancel()
		s.Finish(attach)

		if err := s.Unpublish(sanA, "worker-1"); status.Code(err) != codes.Aborted {
			t.Errorf("unpublish with a queued attach: %v, want Aborted", err)
		}

		time.Sleep(10 * time.Second)
		must(t, s.Unpublish(sanA, "worker-1"))

		_, err := s.Publish(sanA, "worker-2", nil)
		must(t, err)

		if one, two := w.DiskSlots(101, "san:vm-9999-pvc-a"), w.DiskSlots(102, "san:vm-9999-pvc-a"); len(one) != 0 || len(two) != 1 {
			t.Errorf("the volume is on %v of VM 101 and %v of VM 102", one, two)
		}
	})
}

// A node without statistics is listed as "unknown". Its VMs run and can have the volume.
func TestPublishChecksNodesWithoutStats(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)

		w.NodeNoStats["pve-1"] = true

		if _, err = s.Publish(sanA, "worker-2", nil); status.Code(err) != codes.FailedPrecondition {
			t.Errorf("publish to a second VM: %v, want FailedPrecondition", err)
		}
	})
}

// Configs that have nothing to do with the volume must not stop its attach.
func TestPublishWithOddGuests(t *testing.T) {
	w := sanCluster()
	w.VMs[102].Current["net1"] = "virtio=BC:24:11:61:A1:2E,bridge=vmbr0,rate=12.5"

	Run(t, 1, w, func(s *Sim) {
		w.AddVM(200, "leftover", "pve-removed")

		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)
		must(t, s.Do("expand", s.expandFn(sanA, 2*gib)))
	})
}

// A replicated volume has a VM of its own that holds the replication jobs. It is never started,
// moves with the volume, and goes with it.
func TestReplicatedVolumeLife(t *testing.T) {
	for _, named := range []bool{true, false} {
		w := cluster()
		w.AddStorage("zfs", "zfspool", false)

		Run(t, 1, w, func(s *Sim) {
			req := createReq("pvc-rep", "zfs", "pve-1", gib)
			req.Parameters["replicate"] = "true"
			req.Parameters["replicateZones"] = "pve-1,pve-2"

			vol, err := s.Create(req)
			must(t, err)

			id := vol.GetVolumeId()
			disk := id[strings.LastIndex(id, "/")+1:]
			w.Storages["zfs"].AddVol("pve-2", disk, gib) // the first run of the job

			var shadow *VM

			for _, vm := range w.VMs {
				if vm.Name == "pvc-rep" {
					shadow = vm
				}
			}

			if shadow == nil || len(w.Jobs) == 0 {
				t.Fatalf("setup: VM %v, jobs %v", shadow, w.Jobs)
			}

			shadow.NoStats = !named // Proxmox lists a new VM without its name

			_, err = s.Publish(id, "worker-2", vol.GetVolumeContext())
			must(t, err)

			if shadow.Node != "pve-2" {
				t.Errorf("the volume is attached on pve-2, but its VM is on %s", shadow.Node)
			}

			must(t, s.Unpublish(id, "worker-2"))
			must(t, s.Do("delete", s.deleteFn(id)))

			if w.VMs[shadow.ID] != nil || len(w.Jobs) != 0 {
				t.Errorf("named %v: the delete left VM %v and jobs %v", named, w.VMs[shadow.ID], w.Jobs)
			}
		})
	}
}

func TestModifySetsLimits(t *testing.T) {
	w := sanCluster()

	Run(t, 1, w, func(s *Sim) {
		_, err := s.Publish(sanA, "worker-1", nil)
		must(t, err)
		must(t, s.Do("modify", s.modifyFn(sanA, map[string]string{"diskIOPS": "777"})))

		if drive := w.Drive(101, "scsi1"); !strings.Contains(drive, "iops_rd=777") || !strings.Contains(drive, "san:vm-9999-pvc-a") {
			t.Errorf("modify left the drive as %q", drive)
		}
	})
}

// A task that fails, or that does not end in time, is not a success.
func TestTaskFailureIsReported(t *testing.T) {
	calls := map[string]func(s *Sim) func() error{
		"qmconfig": func(s *Sim) func() error {
			return func() error { return s.Do("modify", s.modifyFn(sanA, map[string]string{"diskIOPS": "100"})) }
		},
		"resize": func(s *Sim) func() error {
			return func() error { return s.Do("expand", s.expandFn(sanA, 2*gib)) }
		},
		"imgdel": func(s *Sim) func() error {
			return func() error { return s.Do("delete", s.deleteFn(sanB)) }
		},
	}

	for kind, call := range calls {
		for name, breakIt := range map[string]func(w *World){
			"fails": func(w *World) { w.FailTask[kind] = 100 },
			// The reply is not held this long, so the plugin has to ask for the task.
			"fails late": func(w *World) {
				w.FailTask[kind] = 100
				w.ConfigTime, w.ResizeTime, w.DeleteTime = 20*time.Second, 20*time.Second, 20*time.Second
			},
			"times out": func(w *World) { w.ConfigTime, w.ResizeTime, w.DeleteTime = time.Hour, time.Hour, time.Hour },
		} {
			t.Run(kind+" "+name, func(t *testing.T) {
				w := sanCluster()

				Run(t, 1, w, func(s *Sim) {
					_, err := s.Publish(sanA, "worker-1", nil)
					must(t, err)
					breakIt(w)

					if err := call(s)(); err == nil {
						t.Error("the call succeeded")
					}
				})
			})
		}
	}
}
