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
	"testing"
	"time"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
)

// sized is a cluster with vms worker VMs on 5 hosts and vols volumes on shared storage.
// worker-1 has volume a attached.
func sized(vms, vols int) *World {
	w := NewWorld("pve-1", "pve-2", "pve-3", "pve-4", "pve-5")
	for i := range vms {
		w.AddVM(101+i, fmt.Sprintf("worker-%d", i+1), w.Nodes[i%5])
	}

	st := w.AddStorage("san", "lvm", true)
	for i := range vols {
		st.AddVol("", fmt.Sprintf("vm-9999-pvc-%08d-0000-0000-0000-000000000000", i), gib)
	}

	st.AddVol("", "vm-9999-pvc-a", gib)
	st.AddVol("", "vm-9999-pvc-b", gib)

	w.VMs[101].Current["scsi1"] = "san:vm-9999-pvc-a,wwn=0x5000000000000001"

	return w
}

type benchOp struct {
	name string
	run  func(s *Sim) func(context.Context) error
}

var benchOps = []benchOp{
	{"create", func(s *Sim) func(context.Context) error {
		var (
			id string
			vc map[string]string
		)

		return s.createFn(createReq("pvc-new", "san", "", gib), &id, &vc)
	}},
	{"publish", func(s *Sim) func(context.Context) error { return s.publishFn(sanB, "worker-1", nil, nil) }},
	{"expand", func(s *Sim) func(context.Context) error { return s.expandFn(sanA, 2*gib) }},
	{"modify", func(s *Sim) func(context.Context) error {
		return s.modifyFn(sanA, map[string]string{"diskIOPS": "100"})
	}},
	{"unpublish", func(s *Sim) func(context.Context) error { return s.unpublishFn(sanA, "worker-1") }},
	{"delete", func(s *Sim) func(context.Context) error { return s.deleteFn(sanB) }},
}

// TestCost reports what one CSI call costs in API requests, bytes and time, for a fixed
// 20ms per request, three at a time. A real Proxmox VE needs about 1.4ms to answer for a VM
// config on the same node. The numbers are exact and repeatable: they come from the fake clock.
// maxCalls is a budget at 100 VMs, so that a change for the worse fails.
func TestCost(t *testing.T) {
	maxTime := map[string]time.Duration{"create": 200 * time.Millisecond, "publish": 400 * time.Millisecond, "unpublish": 300 * time.Millisecond, "delete": 300 * time.Millisecond}
	maxCalls := map[string]int{"create": 7, "publish": 212, "expand": 110, "modify": 109, "unpublish": 10, "delete": 6}

	t.Logf("%-10s %5s %6s %6s %9s %8s", "call", "VMs", "vols", "reqs", "KiB read", "time")

	for _, size := range []struct{ vms, vols int }{{10, 100}, {100, 1000}, {300, 5000}} {
		for _, op := range benchOps {
			w := sized(size.vms, size.vols)
			w.ConfigTime, w.DeleteTime, w.ResizeTime = 100*time.Millisecond, 100*time.Millisecond, 100*time.Millisecond

			Run(t, 1, w, func(s *Sim) {
				o := s.Go(op.name, op.run(s))
				for !s.ended(o) {
					time.Sleep(20 * time.Millisecond)

					// pveproxy answers with three workers by default.
					for range min(3, max(1, len(s.pending()))) {
						s.Step()
					}
				}

				if o.Err != nil {
					t.Fatalf("%s: %v", op.name, o.Err)
				}

				t.Logf("%-10s %5d %6d %6d %9d %8s", op.name, size.vms, size.vols, o.Calls, o.Bytes>>10, o.End.Sub(o.Start).Round(10*time.Millisecond))

				limit := maxTime[op.name]

				if op.name == "publish" { // it reads current and pending config of every VM, three per 20ms
					limit += time.Duration(size.vms) * 14 * time.Millisecond
				}

				if limit > 0 && o.End.Sub(o.Start) > limit {
					t.Errorf("%s takes %s, the budget is %s", op.name, o.End.Sub(o.Start), limit)
				}

				if size.vms == 100 && o.Calls > maxCalls[op.name] {
					t.Errorf("%s needs %d requests, the budget is %d", op.name, o.Calls, maxCalls[op.name])
				}
			})
		}
	}
}

// BenchmarkController is the controller's own CPU and memory cost, with an API that answers at once.
func BenchmarkController(b *testing.B) {
	for _, vms := range []int{10, 100} {
		w := sized(vms, vms*10)
		d := &direct{w: w}
		svc := NewService(b, w, d)
		ctx := context.Background()

		b.Run(fmt.Sprintf("publish-unpublish/vms=%d", vms), func(b *testing.B) {
			b.ReportAllocs()
			d.bytes.Store(0)

			for b.Loop() {
				if err := publish(ctx, svc, sanB); err != nil {
					b.Fatal(err)
				}

				if _, err := svc.ControllerUnpublishVolume(ctx, &proto.ControllerUnpublishVolumeRequest{VolumeId: sanB, NodeId: "worker-1"}); err != nil {
					b.Fatal(err)
				}
			}

			b.ReportMetric(float64(d.bytes.Load())/float64(b.N)/1024, "KiB-read/op")
		})

		b.Run(fmt.Sprintf("expand/vms=%d", vms), func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				if _, err := svc.ControllerExpandVolume(ctx, &proto.ControllerExpandVolumeRequest{
					VolumeId: sanA, CapacityRange: &proto.CapacityRange{RequiredBytes: gib},
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
