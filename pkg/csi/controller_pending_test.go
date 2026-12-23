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

package csi_test

import (
	"slices"
	"strings"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sergelogvinov/go-proxmox-rest/nodes/qemu"
	"github.com/sergelogvinov/proxmox-csi-plugin/pkg/csi"
	testcluster "github.com/sergelogvinov/proxmox-csi-plugin/test/cluster"
)

// VM 100 (cluster-1-node-1 on pve-1) starts with scsi0 = its root disk and
// scsi1 = vm-9999-pvc-123, see testcluster.SetupFakeCluster.
const (
	pendingTestVMID   = 100
	pendingTestNodeID = "cluster-1-node-1"
	pendingTestVolume = "cluster-1/pve-1/local-lvm/vm-9999-pvc-unpublished"
)

func pendingTestPublishRequest() *proto.ControllerPublishVolumeRequest {
	return &proto.ControllerPublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: pendingTestVolume,
		VolumeCapability: &proto.VolumeCapability{
			AccessMode: &proto.VolumeCapability_AccessMode{
				Mode: proto.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			},
			AccessType: &proto.VolumeCapability_Mount{
				Mount: &proto.VolumeCapability_MountVolume{FsType: "ext4"},
			},
		},
		VolumeContext: map[string]string{csi.StorageIDKey: "local-lvm"},
	}
}

// currentConfig reads the test VM's current (applied) config straight from the fake cluster.
func (ts *configuredTestSuite) currentConfig() *qemu.Config {
	cfg, err := ts.fake.Client(ts.T()).Nodes("pve-1").Qemu().Config(ts.T().Context(), pendingTestVMID, &qemu.ConfigOptions{Current: true})
	ts.Require().NoError(err)

	return cfg
}

func (ts *configuredTestSuite) TestControllerPublishVolumePendingOnlyIsNotAttached() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")

	// A previous hotplug of the volume at scsi2 failed: Proxmox kept it as pending only.
	pending.SetPending(pendingTestVMID, "scsi2", "local-lvm:vm-9999-pvc-unpublished,wwn=0x5000000000000002")

	resp, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().NoError(err)

	// The failed hotplug is cleared first, which frees scsi2 for the attach.
	ts.Require().Equal("2", resp.GetPublishContext()["lun"])
	ts.Require().Contains(ts.currentConfig().SCSI[2].File, "vm-9999-pvc-unpublished")
	ts.Require().Equal([]int{2}, unpublishedLuns(ts.pendingConfig(pending)))
}

func (ts *configuredTestSuite) TestControllerPublishVolumeRetryAfterFailedHotplug() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
	pending.FailHotplug(pendingTestVMID)

	_, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().ErrorContains(err, "unable to attach disk")
	ts.Require().Equal(1, pending.Hotplugs(pendingTestVMID))

	// The retry sees the volume as pending only: it attaches again instead of reporting success.
	_, err = ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().ErrorContains(err, "unable to attach disk")
	ts.Require().Equal(2, pending.Hotplugs(pendingTestVMID))

	// Each retry reuses the slot of the failed hotplug, so the volume is never on two slots.
	ts.Require().Equal([]int{2}, unpublishedLuns(ts.pendingConfig(pending)))
	ts.Require().NotContains(ts.currentConfig().SCSI, 2)
}

func (ts *configuredTestSuite) TestControllerUnpublishVolumeCurrentAndPendingElsewhere() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")

	// The volume is current at scsi2, and a failed hotplug left it pending at scsi3 too.
	ts.attachCurrent("scsi2", "local-lvm:vm-9999-pvc-unpublished")
	pending.SetPending(pendingTestVMID, "scsi3", "local-lvm:vm-9999-pvc-unpublished")

	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: pendingTestVolume,
	})
	ts.Require().NoError(err)

	ts.Require().Empty(unpublishedLuns(ts.currentConfig()))
	ts.Require().Empty(unpublishedLuns(ts.pendingConfig(pending)))
	ts.Require().Contains(ts.currentConfig().SCSI[1].File, "vm-9999-pvc-123")
}

// unpublishedLuns returns the sorted SCSI luns of cfg that hold the test volume.
func unpublishedLuns(cfg *qemu.Config) []int {
	var luns []int

	for lun, drive := range cfg.SCSI {
		if strings.Contains(drive.File, "vm-9999-pvc-unpublished") {
			luns = append(luns, lun)
		}
	}

	slices.Sort(luns)

	return luns
}

// attachCurrent attaches file at drive of the test VM straight in the fake cluster, so it is in the current config.
func (ts *configuredTestSuite) attachCurrent(drive, file string) {
	cl := ts.fake.Client(ts.T())

	task, err := cl.Nodes("pve-1").Qemu().AttachDrive(ts.T().Context(), pendingTestVMID, &qemu.AttachDriveOptions{
		Drive:   drive,
		Options: qemu.Drive{File: file},
	})
	ts.Require().NoError(err)
	ts.Require().NoError(task.Wait(ts.T().Context(), nil))
}

func (ts *configuredTestSuite) TestControllerPublishVolumeSkipsLunPendingDeletion() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")

	// A hot-unplug of an old volume at scsi2 failed: it is still current, pending deletion.
	ts.attachCurrent("scsi2", "local-lvm:vm-9999-pvc-exist")
	pending.DeletePending(pendingTestVMID, "scsi2")

	resp, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().NoError(err)

	ts.Require().Equal("3", resp.GetPublishContext()["lun"])

	cfg := ts.currentConfig()
	ts.Require().Contains(cfg.SCSI[2].File, "vm-9999-pvc-exist")
	ts.Require().Contains(cfg.SCSI[3].File, "vm-9999-pvc-unpublished")
}

func (ts *configuredTestSuite) TestControllerUnpublishVolumePendingDeletionIsNotDetached() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")

	// A hot-unplug of vm-9999-pvc-123 at scsi1 failed, and keeps failing.
	pending.DeletePending(pendingTestVMID, "scsi1")
	pending.FailHotplug(pendingTestVMID)

	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: "cluster-1/pve-1/local-lvm/vm-9999-pvc-123",
	})
	ts.Require().Error(err)

	ts.Require().Contains(ts.currentConfig().SCSI[1].File, "vm-9999-pvc-123")
}

func (ts *configuredTestSuite) TestControllerExpandVolumePendingOnlyIsNotPublished() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
	pending.SetPending(pendingTestVMID, "scsi2", "local-lvm:vm-9999-pvc-unpublished")

	_, err := ts.s.ControllerExpandVolume(ts.T().Context(), &proto.ControllerExpandVolumeRequest{
		VolumeId:      pendingTestVolume,
		CapacityRange: &proto.CapacityRange{RequiredBytes: 2 * csi.GiB},
	})
	ts.Require().Equal(status.Error(codes.Internal, "cannot resize unpublished"), err)
}

func (ts *configuredTestSuite) TestControllerPublishUnpublishVolumeNoPendingChanges() {
	testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")

	resp, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().NoError(err)
	ts.Require().Equal("2", resp.GetPublishContext()["lun"])
	ts.Require().Contains(ts.currentConfig().SCSI[2].File, "vm-9999-pvc-unpublished")

	again, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().NoError(err)
	ts.Require().Equal(resp.GetPublishContext(), again.GetPublishContext())

	_, err = ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: pendingTestVolume,
	})
	ts.Require().NoError(err)

	ts.Require().NotContains(ts.currentConfig().SCSI, 2)
}

// pendingConfig reads the test VM's pending view (current with the pending changes applied) through the proxy.
func (ts *configuredTestSuite) pendingConfig(pending *testcluster.PendingConfig) *qemu.Config {
	cfg, err := pending.Client().Nodes("pve-1").Qemu().Config(ts.T().Context(), pendingTestVMID, nil)
	ts.Require().NoError(err)

	return cfg
}

func (ts *configuredTestSuite) TestControllerUnpublishVolumePendingOverOtherVolume() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")

	// A hotplug of the volume at scsi1 failed while scsi1 holds vm-9999-pvc-123 in the current config.
	pending.SetPending(pendingTestVMID, "scsi1", "local-lvm:vm-9999-pvc-unpublished,wwn=0x5000000000000001")

	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: pendingTestVolume,
	})
	ts.Require().NoError(err)

	// The other volume keeps its slot, and the failed hotplug is gone from the pending view.
	ts.Require().Contains(ts.currentConfig().SCSI[1].File, "vm-9999-pvc-123")
	ts.Require().Contains(ts.pendingConfig(pending).SCSI[1].File, "vm-9999-pvc-123")
}

// The configs of guests that have nothing to do with the volume must not stop its attach.
func (ts *configuredTestSuite) TestControllerPublishVolumeOtherGuestConfigs() {
	tests := []struct {
		msg   string
		setup func(pending *testcluster.PendingConfig)
	}{
		{"ValueRejectedByTheLibrary", func(pending *testcluster.PendingConfig) {
			pending.SetPending(101, "net1", "virtio=BC:24:11:61:A1:2E,bridge=vmbr0,rate=12.5")
		}},
		{"GuestOfRemovedNode", func(pending *testcluster.PendingConfig) {
			pending.AddLeftoverGuest("pve-old", 991)
		}},
	}

	for _, testCase := range tests {
		ts.Run(testCase.msg, func() {
			ts.SetupTest()
			testCase.setup(testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1"))

			// The volume is on shared storage, so the guests of every node are checked.
			request := pendingTestPublishRequest()
			request.VolumeId = "cluster-1//smb/9999/vm-9999-volume-smb.raw"

			_, err := ts.s.ControllerPublishVolume(ts.T().Context(), request)
			ts.Require().NoError(err)
		})
	}
}

// The replication VM of a volume has the volume on a disk and is not a reason to refuse the
// attach, also while Proxmox does not list its name yet.
func (ts *configuredTestSuite) TestControllerPublishVolumeReplicationVMWithoutName() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
	pending.HideName(9999)

	ts.fake.Node("pve-1").AddVM(9999, &qemu.Config{
		Name: "pvc-unpublished",
		SCSI: map[int]qemu.Drive{0: {File: "local-lvm:vm-9999-pvc-unpublished"}},
	})

	_, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().NoError(err)
}

func (ts *configuredTestSuite) TestControllerPublishVolumeAttachedToAnotherVM() {
	tests := []struct {
		msg    string
		attach func(pending *testcluster.PendingConfig)
	}{
		{"Current", func(*testcluster.PendingConfig) {
			ts.fake.Node("pve-1").AddVM(200, &qemu.Config{SATA: map[int]qemu.Drive{3: {File: "local-lvm:vm-9999-pvc-unpublished", Size: "1G"}}})
		}},
		{"PendingOnly", func(pending *testcluster.PendingConfig) {
			ts.fake.Node("pve-1").AddVM(200, &qemu.Config{Name: "other"})
			pending.SetPending(200, "scsi2", "file=local-lvm:vm-9999-pvc-unpublished,size=1G")
		}},
	}

	for _, testCase := range tests {
		ts.Run(testCase.msg, func() {
			ts.SetupTest()
			testCase.attach(testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1"))

			_, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
			ts.Require().Equal(status.Errorf(codes.FailedPrecondition, "volume %s is still attached to VM [200]", pendingTestVolume), err)
		})
	}
}

// setDisk replaces a disk of the test VM straight in the fake cluster, as another process does.
// An empty file removes the disk.
func (ts *configuredTestSuite) setDisk(drive, file string) {
	cl := ts.fake.Client(ts.T()).Nodes("pve-1").Qemu()

	ts.Require().NoError(cl.UpdateConfig(ts.T().Context(), pendingTestVMID, &qemu.Config{Delete: []string{drive}}))

	if file != "" {
		ts.attachCurrent(drive, file)
	}
}

// The sidecars that attach and that resize can run in different pods, where no lock of this
// process helps. Proxmox refuses the write when the config changed since it was read.
func (ts *configuredTestSuite) TestConfigChangedByAnotherProcess() {
	const (
		volumeID = "cluster-1/pve-1/local-lvm/vm-9999-pvc-123"
		other    = "local-lvm:vm-9999-pvc-exist"
	)

	ts.Run("ExpandVolume", func() {
		ts.SetupTest()
		pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
		pending.AfterConfigRead(pendingTestVMID, true, func() { ts.setDisk("scsi1", other+",size=1G") })

		_, err := ts.s.ControllerExpandVolume(ts.T().Context(), &proto.ControllerExpandVolumeRequest{
			VolumeId:      volumeID,
			CapacityRange: &proto.CapacityRange{RequiredBytes: 2 * csi.GiB},
		})
		ts.Require().Equal(codes.Aborted, status.Code(err), "%v", err)
		ts.Require().Equal("1G", ts.currentConfig().SCSI[1].Size)
	})

	ts.Run("ModifyVolume", func() {
		ts.SetupTest()
		pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
		pending.AfterConfigRead(pendingTestVMID, true, func() { ts.setDisk("scsi1", "") })

		_, err := ts.s.ControllerModifyVolume(ts.T().Context(), &proto.ControllerModifyVolumeRequest{
			VolumeId:          volumeID,
			MutableParameters: map[string]string{csi.StorageDiskIOPSKey: "100"},
		})
		ts.Require().Equal(codes.Aborted, status.Code(err), "%v", err)
		ts.Require().NotContains(ts.currentConfig().SCSI, 1)
	})

	ts.Run("PublishVolume", func() {
		ts.SetupTest()
		pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
		pending.AfterConfigRead(pendingTestVMID, false, func() { ts.attachCurrent("scsi2", other) })

		_, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
		ts.Require().Equal(codes.Aborted, status.Code(err), "%v", err)
		ts.Require().Equal(other, ts.currentConfig().SCSI[2].File)
	})
}

// The ID of a shared volume has no node, so the resize has to ask the node of the VM.
func (ts *configuredTestSuite) TestControllerPublishVolumeResizeSharedVolume() {
	request := pendingTestPublishRequest()
	request.VolumeId = "cluster-1//smb/9999/vm-9999-volume-smb.raw"
	request.VolumeContext = map[string]string{csi.StorageIDKey: "smb", "resizeSizeBytes": "2147483648"}

	_, err := ts.s.ControllerPublishVolume(ts.T().Context(), request)
	ts.Require().NoError(err)
	ts.Require().Equal("2048M", ts.currentConfig().SCSI[2].Size)
}

// The disk of a VM has to go also when Proxmox cannot say anything about its storage.
func (ts *configuredTestSuite) TestControllerUnpublishVolumeDoesNotNeedTheStorage() {
	ts.fake.FailRequests("GET /nodes/{node}/storage/{storage}/status")

	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: "cluster-1/pve-1/local-lvm/vm-9999-pvc-123",
	})
	ts.Require().NoError(err)
	ts.Require().NotContains(ts.currentConfig().SCSI, 1)
}

// diskFile returns the SCSI disk of any guest, or "" if the slot is empty.
func (ts *configuredTestSuite) diskFile(node string, vmid, lun int) string {
	cfg, err := ts.fake.Client(ts.T()).Nodes(node).Qemu().Config(ts.T().Context(), vmid, nil)
	ts.Require().NoError(err)

	return cfg.SCSI[lun].File
}

// An old ID of a shared volume names the node that created it, which can be gone.
func (ts *configuredTestSuite) TestControllerUnpublishVolumeZoneRemoved() {
	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   "cluster-1-node-2",
		VolumeId: "cluster-1/pve-removed/rbd/9999/vm-9999-volume-rbd.raw",
	})
	ts.Require().NoError(err)
	ts.Require().Empty(ts.diskFile("pve-2", 101, 2))
}

func (ts *configuredTestSuite) TestControllerUnpublishVolumeNodeRemoved() {
	const file = "ceph:vm-9999-pvc-ceph-source"

	tests := []struct {
		msg          string
		vmid         int
		vmName       string
		expectedCode codes.Code
		expectedFile string
	}{
		{"VMOfTheNode", 200, "cluster-1-node-9", codes.OK, ""},
		{"VMOfTheNodeWithDomain", 200, "cluster-1-node-9.example.com", codes.OK, ""},
		{"VMOfUnknownNode", 200, "cluster-1-node-90", codes.FailedPrecondition, file},
		// The volume is on its next node already.
		{"VMOfAnotherNode", 101, "cluster-1-node-2", codes.OK, file},
	}

	for _, testCase := range tests {
		ts.Run(testCase.msg, func() {
			ts.SetupTest()
			ts.fake.Node("pve-2").AddVM(testCase.vmid, &qemu.Config{Name: testCase.vmName, SCSI: map[int]qemu.Drive{1: {File: file}}})

			_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
				NodeId:   "cluster-1-node-9",
				VolumeId: "cluster-1//ceph/vm-9999-pvc-ceph-source",
			})
			ts.Require().Equal(testCase.expectedCode, status.Code(err), "%v", err)
			ts.Require().Equal(testCase.expectedFile, ts.diskFile("pve-2", testCase.vmid, 1))
		})
	}
}

// The name of one static disk can be the start of the name of another one.
func (ts *configuredTestSuite) TestControllerUnpublishVolumeKeepsDiskWithLongerName() {
	ts.attachCurrent("scsi2", "local-lvm:vm-100-disk-10")

	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), &proto.ControllerUnpublishVolumeRequest{
		NodeId:   pendingTestNodeID,
		VolumeId: "cluster-1/pve-1/local-lvm/vm-100-disk-1",
	})
	ts.Require().NoError(err)
	ts.Require().Contains(ts.currentConfig().SCSI, 2)
}

func (ts *configuredTestSuite) TestControllerPublishVolumeOnOtherBusOfTheVM() {
	ts.attachCurrent("sata3", "local-lvm:vm-9999-pvc-unpublished")

	_, err := ts.s.ControllerPublishVolume(ts.T().Context(), pendingTestPublishRequest())
	ts.Require().Equal(codes.FailedPrecondition, status.Code(err), "%v", err)
	ts.Require().Empty(unpublishedLuns(ts.currentConfig()))
}

// The controller died after it asked for an attach. Proxmox still does it, and shows the disk
// only after the change has the lock of the VM.
func (ts *configuredTestSuite) TestControllerUnpublishVolumeAttachStillQueued() {
	pending := testcluster.SetupPendingConfig(ts.T(), ts.fake, ts.s.ProxmoxPool(), "cluster-1")
	pending.SetConfigTask(pendingTestVMID, true)

	request := &proto.ControllerUnpublishVolumeRequest{NodeId: pendingTestNodeID, VolumeId: pendingTestVolume}

	_, err := ts.s.ControllerUnpublishVolume(ts.T().Context(), request)
	ts.Require().Equal(codes.Aborted, status.Code(err), "%v", err)

	ts.attachCurrent("scsi2", "local-lvm:vm-9999-pvc-unpublished")
	pending.SetConfigTask(pendingTestVMID, false)

	_, err = ts.s.ControllerUnpublishVolume(ts.T().Context(), request)
	ts.Require().NoError(err)
	ts.Require().Empty(unpublishedLuns(ts.currentConfig()))
}
