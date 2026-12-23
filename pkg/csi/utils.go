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

package csi

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/siderolabs/go-retry/retry"

	pxpool "github.com/sergelogvinov/go-proxmox-pool"
	proxmoxrest "github.com/sergelogvinov/go-proxmox-rest"
	pxcluster "github.com/sergelogvinov/go-proxmox-rest/cluster"
	"github.com/sergelogvinov/go-proxmox-rest/cluster/replication"
	"github.com/sergelogvinov/go-proxmox-rest/nodes/qemu"
	"github.com/sergelogvinov/go-proxmox-rest/nodes/storage"
	"github.com/sergelogvinov/go-proxmox-rest/nodes/tasks"
	"github.com/sergelogvinov/proxmox-csi-plugin/pkg/metrics"
	toolsproxmox "github.com/sergelogvinov/proxmox-csi-plugin/pkg/tools/proxmox"
	volume "github.com/sergelogvinov/proxmox-csi-plugin/pkg/utils/volume"

	v1 "k8s.io/api/core/v1"
)

const (
	// TaskStatusCheckInterval is the interval in seconds to check the status of a task
	TaskStatusCheckInterval = 5
	// TaskTimeout is the timeout in seconds for all task
	TaskTimeout = 30

	// ErrorNotFound not found error message
	ErrorNotFound string = "not found"

	// guestTypeQemu restricts a cluster.ListFilter to QEMU guests, excluding LXC containers.
	guestTypeQemu = "qemu"

	// configReaders is how many VM configs one call reads at the same time. pveproxy has
	// three workers by default, so more does not make it faster.
	configReaders = 4
)

// errVirtualMachineNotFound indicates that no matching VM was found in the Proxmox
// cluster. go-proxmox-rest has no sentinel of its own for this (see IsNotFound);
// this package keeps one so call sites can distinguish "not published"/"already
// gone" from a real API error, the same way they could against the legacy client.
var errVirtualMachineNotFound = errors.New("virtual machine not found")

// errVolumeMoved indicates that the VM no longer has the volume that it had when the call
// looked it up.
var errVolumeMoved = errors.New("volume is not attached to the virtual machine any more")

// errConfigTaskRunning indicates that Proxmox still works on an earlier change of the VM.
var errConfigTaskRunning = errors.New("a change of the virtual machine config is still running")

// errNotSCSI indicates that the VM has the volume on a disk that the plugin did not attach.
var errNotSCSI = errors.New("volume is already a disk of the virtual machine, but not a SCSI one")

// attachedDisk is the slot of a VM that holds a volume, as of the configuration with digest.
// Proxmox refuses a write that names another digest than the configuration has by then, so a
// slot that changed hands in between is left alone. The locks of this process do not cover
// that: the attacher and the resizer can run in different pods.
type attachedDisk struct {
	node   string
	lun    int
	drive  qemu.Drive
	digest string
}

// configChanged is the end of the error of a write that names an outdated digest.
const configChanged = "(file change by other user?)"

// errStorageInactive indicates that a node cannot reach a storage now. Proxmox answers a request
// for its volumes with an empty list then.
var errStorageInactive = errors.New("storage is not active")

// errStorageNotFound indicates that a storage is missing from the storage list,
// either absent or not visible to the credentials.
var errStorageNotFound = errors.New("not found or not visible")

// findVMNode resolves the Proxmox node a guest currently runs on from its VMID.
func findVMNode(ctx context.Context, cl *proxmoxrest.Client, vmid int) (string, error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{
		Type:      pxcluster.ResourceTypeVM,
		GuestType: guestTypeQemu,
		VMID:      vmid,
	})
	if err != nil {
		return "", err
	}

	if len(resources) == 0 {
		return "", errVirtualMachineNotFound
	}

	return resources[0].Node, nil
}

// findVMByNode searches every configured cluster for a VM whose name is
// prefixed by node.Name and whose SMBIOS UUID matches the node's reported
// SystemUUID. Narrowing by name first keeps UUID resolution cheap:
// pxpool.WithUUID only issues a Config call against candidates that already
// passed the name filter (or resolves instantly via the pool's UUID index).
func findVMByNode(ctx context.Context, pool *pxpool.ProxmoxPool, node *v1.Node) (vmID int, region string, err error) {
	for _, name := range pool.List() {
		vms, err := pool.Cluster(name).List(ctx, pxpool.ResourceKindVM,
			pxpool.WithMatch(func(rs *pxcluster.Resource) (bool, error) {
				return strings.HasPrefix(rs.Name, node.Name), nil
			}),
			pxpool.WithUUID(node.Status.NodeInfo.SystemUUID),
		)
		if err != nil {
			return 0, "", err
		}

		if len(vms) > 0 {
			return vms[0].VMID, name, nil
		}
	}

	return 0, "", pxpool.ErrInstanceNotFound
}

// findVMByUUID searches every configured cluster for a VM whose SMBIOS
// UUID matches uuid.
func findVMByUUID(ctx context.Context, pool *pxpool.ProxmoxPool, uuid string) (vmID int, region string, err error) {
	for _, name := range pool.List() {
		vms, err := pool.Cluster(name).List(ctx, pxpool.ResourceKindVM, pxpool.WithUUID(uuid))
		if err != nil {
			return 0, "", err
		}

		if len(vms) > 0 {
			return vms[0].VMID, name, nil
		}
	}

	return 0, "", pxpool.ErrInstanceNotFound
}

// storageResource returns the /cluster/resources entry for storageID.
func storageResource(ctx context.Context, cl *proxmoxrest.Client, storageID string) (*pxcluster.Resource, error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{
		Type:      pxcluster.ResourceTypeStorage,
		StorageID: storageID,
	})
	if err != nil {
		return nil, err
	}

	if len(resources) == 0 {
		return nil, errors.New(ErrorNotFound)
	}

	return &resources[0], nil
}

// storageNodes returns the nodes storageID is currently available on.
func storageNodes(ctx context.Context, cl *proxmoxrest.Client, storageID string) ([]string, error) {
	st, err := getStorageState(ctx, cl, storageID)

	return st.available, err
}

// storageState is where a storage can be looked at now.
type storageState struct {
	// listed is false when no node has the storage: it is removed or disabled, or the
	// credentials may not see it.
	listed bool
	shared bool
	// available holds the nodes the storage is available on.
	available []string
	// unseen holds the nodes whose own part of the storage cannot be looked at. A shared
	// storage has no such part: every node sees the same volumes.
	unseen []string
}

func getStorageState(ctx context.Context, cl *proxmoxrest.Client, storageID string) (storageState, error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{
		Type:      pxcluster.ResourceTypeStorage,
		StorageID: storageID,
	})
	if err != nil {
		return storageState{}, err
	}

	st := storageState{listed: len(resources) > 0}

	for _, rs := range resources {
		st.shared = st.shared || rs.Shared != 0

		switch {
		case rs.Status == "available":
			st.available = append(st.available, rs.Node)
		case rs.Shared == 0:
			st.unseen = append(st.unseen, rs.Node)
		}
	}

	return st, nil
}

// getVMByAttachedVolume returns the VM that has vol on a disk now.
func getVMByAttachedVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (int, error) {
	vms, err := vmsWithVolume(ctx, cl, vol, 0)
	if err != nil {
		return 0, err
	}

	for _, vm := range vms {
		if vm.current {
			return vm.id, nil
		}
	}

	return 0, errVirtualMachineNotFound
}

// attachedVM is a VM that has a volume on one of its disks.
type attachedVM struct {
	id   int
	name string
	// current is false when only a failed hotplug has the volume. It attaches on the VM's
	// next reboot.
	current bool
}

// vmsWithVolume returns the VMs besides exceptID that have vol on a disk, running or not.
// Configs are read in parallel and the scan stops early on error. An error means the answer
// is not known.
//
// A VM on an offline node cannot be asked and is skipped: Proxmox HA fences such a node, but
// without HA the VM may still run there. A VM on a node that Proxmox does not list is only a
// config file that was left behind when the node was removed from the cluster.
func vmsWithVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume, exceptID int) ([]attachedVM, error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{})
	if err != nil {
		return nil, err
	}

	var (
		online []string
		local  bool
	)

	for _, rs := range resources {
		switch rs.Type {
		case string(pxcluster.ResourceTypeNode):
			if rs.Status != "offline" {
				online = append(online, rs.Node)
			}
		case string(pxcluster.ResourceTypeStorage):
			if rs.Storage == vol.Storage() && rs.Shared == 0 {
				local = true
			}
		}
	}

	if len(online) == 0 {
		return nil, errors.New("no node of the cluster is online")
	}

	resources = slices.DeleteFunc(resources, func(rs pxcluster.Resource) bool {
		return rs.Type != guestTypeQemu || rs.VMID == exceptID || !slices.Contains(online, rs.Node) ||
			(local && vol.Node() != "" && vol.Node() != rs.Node)
	})

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)

	found := make([]attachedVM, len(resources))
	errs := make([]error, len(resources))

	for range min(configReaders, len(resources)) {
		wg.Go(func() {
			for i := int(next.Add(1) - 1); i < len(resources) && scanCtx.Err() == nil; i = int(next.Add(1) - 1) {
				rs := resources[i]

				use, err := toolsproxmox.GetVolumeUse(scanCtx, cl, rs.Node, rs.VMID, vol.VolID())
				if err != nil {
					if !errors.Is(err, context.Canceled) || ctx.Err() != nil {
						errs[i] = fmt.Errorf("failed to get config of vm %d: %w", rs.VMID, err)
					}

					cancel()

					return
				}

				if (use.Current || use.Pending) && !isReplicationVM(vol, rs.VMID, use.Name) {
					found[i] = attachedVM{id: rs.VMID, name: use.Name, current: use.Current}
				}
			}
		})
	}

	wg.Wait()

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return slices.DeleteFunc(found, func(vm attachedVM) bool { return vm.id == 0 }), nil
}

// isReplicationVM reports whether a VM is the one that holds the replication jobs of vol. It
// never runs. The VMID is not enough: the disk name of a static volume, such as
// vm-100-disk-1, has the VMID of a real guest.
func isReplicationVM(vol *volume.Volume, vmID int, name string) bool {
	return vol.VMID() == strconv.Itoa(vmID) && vol.PV() != "" && name == vol.PV()
}

func getStorageContent(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (*storage.Volume, error) {
	if vol.Node() == "" {
		return nil, errors.New("node is required")
	}

	if err := checkStorageActive(ctx, cl, vol); err != nil {
		return nil, err
	}

	contents, err := cl.Nodes(vol.Node()).Storage().Content(vol.Storage()).List(ctx, nil)
	if err != nil {
		return nil, err
	}

	for i := range contents {
		if contents[i].VolID == vol.VolID() {
			return &contents[i], nil
		}
	}

	return nil, nil
}

func checkStorageActive(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) error {
	st, err := cl.Nodes(vol.Node()).Storage().Status(ctx, vol.Storage())
	if err != nil {
		if proxmoxrest.IsNotFound(err) {
			return errors.New(ErrorNotFound)
		}

		return err
	}

	if !st.Active {
		return fmt.Errorf("%w: storage %s, node %s", errStorageInactive, vol.Storage(), vol.Node())
	}

	return nil
}

func getVolumeSize(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (int64, error) {
	st, err := getStorageContent(ctx, cl, vol)
	if err != nil {
		return 0, err
	}

	if st == nil {
		return 0, errors.New(ErrorNotFound)
	}

	return st.Size, nil
}

// lookupVolume is getVolumeSize for a caller that takes ErrorNotFound for "the volume is gone".
// The list is empty too when the node lost the storage after the first check, so it is checked
// again.
func lookupVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (int64, error) {
	size, err := getVolumeSize(ctx, cl, vol)
	if err != nil && err.Error() == ErrorNotFound {
		if err := checkStorageActive(ctx, cl, vol); err != nil {
			return 0, err
		}
	}

	return size, err
}

// revertPendingVolume discards the pending entries of the volume's failed hotplugs,
// so the pending view no longer holds the volume in a slot it isn't current in.
// Only its own pending entries are touched. It returns the configs as they are afterwards.
func revertPendingVolume(ctx context.Context, cl *proxmoxrest.Client, node string, id int, cfgs *toolsproxmox.VMConfigs, volID string) (*toolsproxmox.VMConfigs, error) {
	luns := cfgs.PendingOnly(volID)
	if len(luns) == 0 {
		return cfgs, nil
	}

	keys := make([]string, 0, len(luns))
	for _, lun := range luns {
		keys = append(keys, deviceNamePrefix+strconv.Itoa(lun))
	}

	if err := cl.Nodes(node).Qemu().UpdateConfig(ctx, id, &qemu.Config{Revert: keys, Digest: cfgs.Current.Digest}); err != nil {
		return nil, fmt.Errorf("failed to revert pending disk %s: %w", strings.Join(keys, ","), err)
	}

	cfgs, err := toolsproxmox.GetVMConfigs(ctx, cl, node, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get vm config: %w", err)
	}

	return cfgs, nil
}

// generateWWN derives a deterministic 64-bit NAA-5 (IEEE Registered) World Wide
// Name from the Kubernetes PV name (which embeds the PVC UID, e.g. "pvc-<uid>")
// and the SCSI lun the disk is attached at, so the same volume always gets the
// same WWN when reattached at the same lun, and different volumes/luns don't collide.
func generateWWN(pv string, lun int) string {
	h := fnv.New64a()
	fmt.Fprintf(h, "%s:%d", pv, lun)

	sum := h.Sum64()
	// Force the top nibble to 5 so Linux recognizes the value as a valid
	// NAA WWN when exposed as naa.<wwn> in /sys/bus/scsi/devices/*/wwid.
	sum = sum&0x0fffffffffffffff | 0x5000000000000000

	return fmt.Sprintf("%016x", sum)
}

// driveOptions applies the property overrides in options (as built by
// StorageParameters.ToCFG/ModifyVolumeParameters.ToCFG) onto drive, leaving every
// other field untouched.
func driveOptions(drive qemu.Drive, options map[string]string) qemu.Drive {
	if v, ok := options["aio"]; ok {
		drive.AIO = v
	}

	if v, ok := options["cache"]; ok {
		drive.Cache = v
	}

	if v, ok := options["discard"]; ok {
		drive.Discard = v
	}

	if v, ok := options["backup"]; ok {
		drive.Backup = new(v == "1")
	}

	if v, ok := options["iothread"]; ok {
		drive.IOThread = new(v == "1")
	}

	if v, ok := options["ssd"]; ok {
		drive.SSD = new(v == "1")
	}

	if v, ok := options["ro"]; ok {
		drive.RO = new(v == "1")
	}

	if v, ok := options["replicate"]; ok {
		drive.Replicate = new(v == "1")
	}

	if v, ok := options["iops_rd"]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			drive.IOPSRD = new(n)
		}
	}

	if v, ok := options["iops_wr"]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			drive.IOPSWR = new(n)
		}
	}

	if v, ok := options["mbps_rd"]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			drive.MBPSRD = new(n)
		}
	}

	if v, ok := options["mbps_wr"]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			drive.MBPSWR = new(n)
		}
	}

	return drive
}

func prepareReplication(ctx context.Context, cl *proxmoxrest.Client, node string, name string, vmID int) (int, error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{Type: pxcluster.ResourceTypeVM})
	if err != nil {
		return 0, err
	}

	used := make(map[int]struct{}, len(resources))

	for _, rs := range resources {
		if rs.Name == name {
			return rs.VMID, nil
		}

		used[rs.VMID] = struct{}{}
	}

	// Proxmox's nextid only checks that the given id is free, it does not search upwards.
	id := vmID + 1
	for {
		if _, ok := used[id]; !ok {
			break
		}

		id++
	}

	id, err = cl.Cluster().NextID(ctx, id)
	if err != nil {
		return 0, err
	}

	cfg := defaultVMConfig()
	cfg.Name = name

	mc := metrics.NewMetricContext("createVm")

	task, err := cl.Nodes(node).Qemu().Create(ctx, &qemu.CreateOptions{
		Config: *cfg,
		VMID:   id,
	})
	if mc.ObserveRequest(err) != nil {
		return 0, err
	}

	if err := toolsproxmox.WaitTask(ctx, task, 5*time.Minute); err != nil {
		return 0, err
	}

	return id, nil
}

func createReplication(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume, params StorageParameters) error {
	cfg := map[string]string{
		"replicate": "1",
		"backup":    "1",
	}
	if _, err := attachVolume(ctx, cl, id, vol, cfg); err != nil {
		return err
	}

	schedule := "*/15"
	if params.ReplicateSchedule != "" {
		schedule = params.ReplicateSchedule
	}

	for i, z := range strings.Split(params.ReplicateZones, ",") {
		z = strings.TrimSpace(z)

		if z == vol.Node() {
			continue
		}

		opts := &replication.JobOptions{
			ID:       fmt.Sprintf("%d-%d", id, i),
			Type:     replication.TypeLocal,
			Target:   z,
			Schedule: new(schedule),
			Disable:  new(false),
			Comment:  new("CSI Replication for Persistent Volume"),
		}

		if err := cl.Cluster().Replication().Create(ctx, opts); err != nil {
			return fmt.Errorf("failed to create replication: %v, opts=%+v", err, opts)
		}
	}

	return nil
}

func migrateReplication(ctx context.Context, cl *proxmoxrest.Client, target int, vol *volume.Volume, vmID int) error {
	volid, err := strconv.Atoi(vol.VMID())
	if err != nil {
		return fmt.Errorf("failed to parse volumeID %s: %v", vol.VolumeID(), err)
	}

	if volid == vmID {
		return nil
	}

	sourceNode, err := findVMNode(ctx, cl, volid)
	if err != nil {
		return fmt.Errorf("failed to find vm by id %d: %v", volid, err)
	}

	targetNode, err := findVMNode(ctx, cl, target)
	if err != nil {
		return fmt.Errorf("failed to find vm by id %d: %v", target, err)
	}

	if sourceNode == targetNode {
		return nil
	}

	task, err := cl.Nodes(sourceNode).Qemu().Migrate(ctx, volid, &qemu.MigrateOptions{
		Target: targetNode,
		Online: false,
	})
	if err != nil {
		return fmt.Errorf("failed to migrate vm config: %v", err)
	}

	if err := toolsproxmox.WaitTask(ctx, task, 5*time.Minute); err != nil {
		return fmt.Errorf("unable to migrate virtual machine: %w", err)
	}

	return nil
}

// deleteVM stops (if running) and destroys the guest, waiting for both tasks.
func deleteVM(ctx context.Context, cl *proxmoxrest.Client, node string, vmid int) error {
	status, err := cl.Nodes(node).Qemu().Status(ctx, vmid)
	if err != nil {
		return fmt.Errorf("unable to find vm with id %d: %w", vmid, err)
	}

	if status.Status == qemu.VMStatusRunning {
		task, err := cl.Nodes(node).Qemu().Stop(ctx, vmid, nil)
		if err != nil {
			return fmt.Errorf("failed to stop vm %d: %v", vmid, err)
		}

		if err := toolsproxmox.WaitTask(ctx, task, time.Minute); err != nil {
			return fmt.Errorf("unable to stop vm %d: %w", vmid, err)
		}
	}

	task, err := cl.Nodes(node).Qemu().Delete(ctx, vmid, nil)
	if err != nil {
		return fmt.Errorf("cannot delete vm with id %d: %w", vmid, err)
	}

	if err := toolsproxmox.WaitTask(ctx, task, time.Minute); err != nil {
		return fmt.Errorf("unable to delete vm %d: %w", vmid, err)
	}

	return nil
}

func deleteReplication(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume, vmID int) error {
	id, err := strconv.Atoi(vol.VMID())
	if err != nil {
		return fmt.Errorf("failed to parse volumeID %s: %v", vol.VolumeID(), err)
	}

	if id == vmID {
		return nil
	}

	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{
		Type:      pxcluster.ResourceTypeVM,
		GuestType: guestTypeQemu,
		VMID:      id,
		Match: func(rs *pxcluster.Resource) (bool, error) {
			name := rs.Name

			// Proxmox lists a VM without its name until the first statistics of it arrive.
			if name == "" {
				use, err := toolsproxmox.GetVolumeUse(ctx, cl, rs.Node, rs.VMID, vol.VolID())
				if err != nil {
					return false, fmt.Errorf("failed to get config of vm %d: %w", rs.VMID, err)
				}

				name = use.Name
			}

			return isReplicationVM(vol, rs.VMID, name), nil
		},
	})
	if err != nil {
		return err
	}

	if len(resources) == 0 {
		return nil
	}

	vmr := resources[0]

	jobs, err := cl.Nodes(vmr.Node).Replication().List(ctx, vmr.VMID)
	if err != nil {
		return fmt.Errorf("could not get replication list: %w", err)
	}

	for _, job := range jobs {
		if err := cl.Cluster().Replication().Delete(ctx, job.ID, false, false); err != nil {
			if !proxmoxrest.IsNotFound(err) {
				return fmt.Errorf("failed to delete replication schedule: %v", err)
			}
		}
	}

	if err := deleteVM(ctx, cl, vmr.Node, vmr.VMID); err != nil {
		return fmt.Errorf("failed to delete replication vm: %v", err)
	}

	return nil
}

func createVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume, sizeBytes int64) error {
	if vol.Node() == "" {
		return errors.New("node is required")
	}

	filename := strings.Split(vol.Disk(), "/")

	id, err := strconv.Atoi(vol.VMID())
	if err != nil {
		return fmt.Errorf("failed to parse volume vm id: %v", err)
	}

	disk, err := cl.Nodes(vol.Node()).Storage().Content(vol.Storage()).Create(ctx, &storage.CreateVolumeOptions{
		Filename: filename[len(filename)-1],
		VMID:     id,
		Size:     strconv.FormatInt(sizeBytes/1024, 10),
	})
	if err != nil {
		return fmt.Errorf("failed to create vm disk: %v", err)
	}

	diskName := strings.Split(disk, ":")
	if len(diskName) > 1 {
		vol.SetDisk(diskName[1])
	}

	return nil
}

func attachVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume, options map[string]string) (map[string]string, error) {
	node, err := findVMNode(ctx, cl, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get vm config: %v", err)
	}

	cfgs, err := toolsproxmox.GetVMConfigs(ctx, cl, node, id)
	if err != nil {
		return nil, fmt.Errorf("failed to get vm config: %v", err)
	}

	// Clear this volume's own failed hotplugs first, so it never ends up on two
	// slots. That also frees the slot of a failed hotplug for the retry below,
	// instead of each retry using up a new lun until none is free.
	cfgs, err = revertPendingVolume(ctx, cl, node, id, cfgs, vol.VolID())
	if err != nil {
		return nil, err
	}

	wwm := ""

	// Only the current config counts. A volume that is current but pending
	// deletion (a hot-unplug that failed) is still attached; the queued delete
	// may detach it later, e.g. on the guest's next reboot.
	lun, exist := toolsproxmox.VolumeLun(cfgs.Current, vol.VolID())
	if exist {
		wwm = strings.TrimPrefix(cfgs.Current.SCSI[lun].WWN, "0x")
		if wwm == "" {
			// This scenario occurs when the disk is attached but does not have a WWN set,
			// some one manually attached the disk without specifying a WWN.
			wwm = generateWWN(vol.PV(), lun)

			drive := cfgs.Current.SCSI[lun]
			drive.WWN = "0x" + wwm

			if err := setDrive(ctx, cl, id, attachedDisk{node, lun, drive, cfgs.Current.Digest}); err != nil {
				return nil, fmt.Errorf("unable to set disk wwn: %w, drive=%+v", err, drive)
			}
		}
	} else {
		if cfgs.OnOtherBus(vol.VolID()) {
			return nil, fmt.Errorf("%w: volume %s, vm %d", errNotSCSI, vol.VolumeID(), id)
		}

		for lun = 1; lun < 30; lun++ {
			if !cfgs.LunFree(lun) {
				continue
			}

			wwm = generateWWN(vol.PV(), lun)

			drive := driveOptions(qemu.Drive{}, options)
			drive.File = vol.VolID()
			drive.WWN = "0x" + wwm

			if err := setDrive(ctx, cl, id, attachedDisk{node, lun, drive, cfgs.Current.Digest}); err != nil {
				return nil, fmt.Errorf("unable to attach disk: %w, drive=%+v", err, drive)
			}

			if err := waitAttachVolume(ctx, cl, id, vol); err != nil {
				return nil, err
			}

			break
		}
	}

	if wwm != "" {
		return map[string]string{
			"DevicePath": "/dev/disk/by-id/wwn-0x" + wwm,
			"lun":        strconv.Itoa(lun),
		}, nil
	}

	// Slots are only used up by other disks: a failed hotplug of this volume
	// is reverted above, so retries reuse its slot instead of exhausting them.
	return nil, fmt.Errorf("no free lun found on vm %d", id)
}

func detachVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume) error {
	node, err := findVMNode(ctx, cl, id)
	if err != nil {
		if errors.Is(err, errVirtualMachineNotFound) {
			return nil
		}

		return fmt.Errorf("failed to get vm config: %v", err)
	}

	cfgs, err := toolsproxmox.GetVMConfigs(ctx, cl, node, id)
	if err != nil {
		return fmt.Errorf("failed to get vm config: %v", err)
	}

	// A hotplug of this volume that failed (pending only) is reverted, not
	// unlinked: the slot's current entry may be a different volume.
	cfgs, err = revertPendingVolume(ctx, cl, node, id, cfgs, vol.VolID())
	if err != nil {
		return err
	}

	// Unlinking the current disk also retries a hot-unplug that failed
	// (current, pending deletion).
	if lun, ok := toolsproxmox.VolumeLun(cfgs.Current, vol.VolID()); ok {
		device := deviceNamePrefix + strconv.Itoa(lun)

		if err := cl.Nodes(node).Qemu().Unlink(ctx, id, &qemu.UnlinkOptions{IDList: []string{device}}); err != nil {
			return fmt.Errorf("failed to unlink disk: %v", err)
		}

		return nil
	}

	return checkNoConfigTask(ctx, cl, node, id)
}

// checkNoConfigTask returns errConfigTaskRunning while a config change of the VM runs. When the
// caller of an attach is gone, Proxmox goes on with it, and the disk is in no view of the config
// until the task has the lock of the VM. A detach in that time must not say that the VM does not
// have the volume. Proxmox lists the tasks of its own credentials without another permission.
func checkNoConfigTask(ctx context.Context, cl *proxmoxrest.Client, node string, id int) error {
	list, err := cl.Nodes(node).Tasks().List(ctx, &tasks.ListOptions{
		Source:     tasks.SourceActive,
		TypeFilter: "qmconfig",
		VMID:       id,
	})
	if err != nil {
		return fmt.Errorf("failed to list the tasks of vm %d: %w", id, err)
	}

	for _, task := range list {
		if task.Status == "RUNNING" || task.Status == "" {
			return fmt.Errorf("%w: vm %d, task %s", errConfigTaskRunning, id, task.UPID)
		}
	}

	return nil
}

// findAttachedDisk returns the slot of the VM that holds vol now. The error wraps
// errVolumeMoved when the VM does not have vol.
func findAttachedDisk(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume) (attachedDisk, error) {
	node, err := findVMNode(ctx, cl, id)
	if err != nil {
		return attachedDisk{}, fmt.Errorf("failed to find vm %d: %w", id, err)
	}

	cfg, err := toolsproxmox.GetVMCurrentConfig(ctx, cl, node, id)
	if err != nil {
		return attachedDisk{}, fmt.Errorf("failed to get vm config: %w", err)
	}

	lun, ok := toolsproxmox.VolumeLun(cfg, vol.VolID())
	if !ok {
		return attachedDisk{}, fmt.Errorf("%w: volume %s, vm %d", errVolumeMoved, vol.VolumeID(), id)
	}

	return attachedDisk{node, lun, cfg.SCSI[lun], cfg.Digest}, nil
}

// setDrive writes one SCSI slot and waits until Proxmox has done it. It does not use the
// library's AttachDrive, which cannot ask Proxmox to hold the reply.
func setDrive(ctx context.Context, cl *proxmoxrest.Client, id int, disk attachedDisk) error {
	task, err := cl.Nodes(disk.node).Qemu().UpdateConfigAsync(ctx, id, &qemu.Config{
		SCSI:            map[int]qemu.Drive{disk.lun: disk.drive},
		Digest:          disk.digest,
		BackgroundDelay: toolsproxmox.ServerWait,
	})
	if err != nil {
		return err
	}

	return toolsproxmox.WaitTask(ctx, task, 5*time.Minute)
}

func updateVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume, options map[string]string) error {
	disk, err := findAttachedDisk(ctx, cl, id, vol)
	if err != nil {
		return err
	}

	disk.drive = driveOptions(disk.drive, options)

	if err := setDrive(ctx, cl, id, disk); err != nil {
		return fmt.Errorf("unable to update disk: %w, drive=%+v", err, disk.drive)
	}

	return nil
}

// expandVolume grows the disk of an attached volume and waits until Proxmox has done it.
func expandVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume, sizeBytes int64) error {
	disk, err := findAttachedDisk(ctx, cl, id, vol)
	if err != nil {
		return err
	}

	task, err := cl.Nodes(disk.node).Qemu().Resize(ctx, id, &qemu.ResizeOptions{
		Disk:   deviceNamePrefix + strconv.Itoa(disk.lun),
		Size:   fmt.Sprintf("%dM", sizeBytes/MiB),
		Digest: disk.digest,
	})
	if err != nil {
		return fmt.Errorf("unable to resize virtual machine disk: %w", err)
	}

	if err := toolsproxmox.WaitTask(ctx, task, 5*time.Minute); err != nil {
		return fmt.Errorf("unable to resize virtual machine disk: %w", err)
	}

	return nil
}

func waitAttachVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume) error {
	err := retry.Constant(TaskTimeout*time.Second, retry.WithUnits(TaskStatusCheckInterval*time.Second)).RetryWithContext(ctx, func(ctx context.Context) error {
		node, err := findVMNode(ctx, cl, id)
		if err != nil {
			return fmt.Errorf("failed to get vm config: %v", err)
		}

		cfg, err := toolsproxmox.GetVMCurrentConfig(ctx, cl, node, id)
		if err != nil {
			return fmt.Errorf("failed to get vm config: %v", err)
		}

		if _, ok := toolsproxmox.VolumeLun(cfg, vol.VolID()); ok {
			return nil
		}

		return retry.ExpectedError(fmt.Errorf("volume %s is not attached to VM %d", vol.VolumeID(), id))
	})
	if err != nil {
		if retry.IsTimeout(err) {
			return fmt.Errorf("volume %s is not attached to VM %d", vol.VolumeID(), id)
		}

		return err
	}

	return nil
}

func waitDetachVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume) error {
	err := retry.Constant(TaskTimeout*time.Second, retry.WithUnits(TaskStatusCheckInterval*time.Second)).RetryWithContext(ctx, func(ctx context.Context) error {
		node, err := findVMNode(ctx, cl, id)
		if err != nil {
			if errors.Is(err, errVirtualMachineNotFound) {
				return nil
			}

			return fmt.Errorf("failed to get vm config: %v", err)
		}

		cfgs, err := toolsproxmox.GetVMConfigs(ctx, cl, node, id)
		if err != nil {
			return fmt.Errorf("failed to get vm config: %v", err)
		}

		if !cfgs.Detached(vol.VolID()) {
			return retry.ExpectedError(fmt.Errorf("volume %s still attached to VM %d", vol.VolumeID(), id))
		}

		return nil
	})
	if err != nil {
		if retry.IsTimeout(err) {
			return fmt.Errorf("volume %s still attached to VM %d", vol.VolumeID(), id)
		}

		return err
	}

	return nil
}

func defaultVMConfig() *qemu.Config {
	return &qemu.Config{
		Boot:    new("order=scsi0"),
		Agent:   &qemu.Agent{Enabled: new(false)},
		Machine: &qemu.Machine{Type: "pc"},
		Cores:   new(1),
		Memory:  &qemu.Memory{Current: new(512)},
		SCSIHW:  "virtio-scsi-single",
	}
}
