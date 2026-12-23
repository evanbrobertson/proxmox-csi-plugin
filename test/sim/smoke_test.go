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
	"testing"
)

// cluster is three Proxmox hosts with one worker VM each, one shared LVM storage and one local one.
func cluster() *World {
	w := NewWorld("pve-1", "pve-2", "pve-3")
	w.AddVM(101, "worker-1", "pve-1")
	w.AddVM(102, "worker-2", "pve-2")
	w.AddVM(103, "worker-3", "pve-3")
	w.AddStorage("san", "lvm", true)
	w.AddStorage("local", "lvmthin", false)

	return w
}

func TestLifecycle(t *testing.T) {
	w := cluster()

	Run(t, 1, w, func(s *Sim) {
		vol, err := s.Create(createReq("pvc-a", "san", "", gib))
		if err != nil {
			t.Fatal(err)
		}

		pc, err := s.Publish(vol.GetVolumeId(), "worker-1", vol.GetVolumeContext())
		if err != nil {
			t.Fatal(err)
		}

		if got := w.Slot(101, "scsi"+pc["lun"]); got != "san:vm-9999-pvc-a" {
			t.Fatalf("slot %s holds %q", pc["lun"], got)
		}

		if err := s.Do("expand", s.expandFn(vol.GetVolumeId(), 2*gib)); err != nil {
			t.Fatal(err)
		}

		if err := s.Unpublish(vol.GetVolumeId(), "worker-1"); err != nil {
			t.Fatal(err)
		}

		if err := s.Do("delete", s.deleteFn(vol.GetVolumeId())); err != nil {
			t.Fatal(err)
		}

		if w.Vol("san", "", "vm-9999-pvc-a") != nil {
			t.Fatal("volume still exists")
		}

		t.Logf("\n%s", s.Trace())
	})
}
