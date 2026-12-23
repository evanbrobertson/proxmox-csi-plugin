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
	nodes, _, err := storageNodesByStatus(ctx, cl, storageID)

	return nodes, err
}

// storageNodesByStatus returns the nodes storageID is currently available on, and those whose
// own part of it cannot be looked at now. A shared storage has no such part: every node sees
// the same volumes.
func storageNodesByStatus(ctx context.Context, cl *proxmoxrest.Client, storageID string) (available, unseen []string, err error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{
		Type:      pxcluster.ResourceTypeStorage,
		StorageID: storageID,
	})
	if err != nil {
		return nil, nil, err
	}

	for _, rs := range resources {
		switch {
		case rs.Status == "available":
			available = append(available, rs.Node)
		case rs.Shared == 0:
			unseen = append(unseen, rs.Node)
		}
	}

	return available, unseen, nil
}

// volumeNodes returns the candidate nodes for vol: its own node if set, otherwise
// every node the volume's storage is currently available on.
func volumeNodes(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) ([]string, error) {
	if vol.Node() != "" {
		return []string{vol.Node()}, nil
	}

	nodes, err := storageNodes(ctx, cl, vol.Storage())
	if err != nil {
		return nil, fmt.Errorf("failed to find zones for storage %s: %v", vol.Storage(), err)
	}

	return nodes, nil
}

func getNodeForVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (string, error) {
	nodes, err := volumeNodes(ctx, cl, vol)
	if err != nil {
		return "", err
	}

	if len(nodes) == 0 {
		return "", fmt.Errorf("failed to find best zone for storage %s", vol.Storage())
	}

	return nodes[0], nil
}

func getVMByAttachedVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (int, error) {
	nodes, err := volumeNodes(ctx, cl, vol)
	if err != nil {
		return 0, err
	}

	if len(nodes) == 0 {
		return 0, fmt.Errorf("failed to find best zone: no nodes with the storage %s", vol.Storage())
	}

	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{
		Type:      pxcluster.ResourceTypeVM,
		GuestType: guestTypeQemu,
		Match: func(rs *pxcluster.Resource) (bool, error) {
			// Skip the storage owner VM (e.g., 9999), as the VM uses for the replications
			if vol.VMID() == strconv.Itoa(rs.VMID) {
				return false, nil
			}

			if !slices.Contains(nodes, rs.Node) {
				return false, nil
			}

			cfg, err := toolsproxmox.GetVMCurrentConfig(ctx, cl, rs.Node, rs.VMID)
			if err != nil {
				return false, err
			}

			_, exist := toolsproxmox.VolumeLun(cfg, vol.Disk())

			return exist, nil
		},
	})
	if err != nil {
		return 0, err
	}

	if len(resources) == 0 {
		return 0, errVirtualMachineNotFound
	}

	if vol.Node() == "" {
		vol.SetNode(resources[0].Node)
	}

	return resources[0].VMID, nil
}

// otherVMsWithVolume returns the VMs besides vmID that have vol on a current or pending
// disk slot, running or not. Both views are checked because a failed hotplug on another VM
// stays in its pending config and attaches on that VM's next reboot. Configs are read in
// parallel and the scan stops early on error. An error means the answer is not known. VMs
// on a node reported "offline" cannot be queried and are skipped (assuming Proxmox HA
// fencing prevents split-brain on shared storage); nodes with "unknown" status are still
// checked.
func otherVMsWithVolume(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume, vmID int) ([]int, error) {
	resources, err := cl.Cluster().Resources().List(ctx, pxcluster.ListFilter{})
	if err != nil {
		return nil, err
	}

	var (
		offline map[string]bool
		shared  bool
	)

	for _, rs := range resources {
		if rs.Type == string(pxcluster.ResourceTypeNode) && rs.Status == "offline" {
			if offline == nil {
				offline = make(map[string]bool)
			}

			offline[rs.Node] = true
		}

		if rs.Type == string(pxcluster.ResourceTypeStorage) && rs.Storage == vol.Storage() && rs.Shared != 0 {
			shared = true
		}
	}

	resources = slices.DeleteFunc(resources, func(rs pxcluster.Resource) bool {
		// Skip the replication shadow VM (created with Name == vol.PV() and VMID == vol.VMID()),
		// not real guests whose VMID happens to appear in a static PV name (e.g. vm-100-disk-1).
		isShadow := vol.VMID() == strconv.Itoa(rs.VMID) && vol.PV() != "" && rs.Name == vol.PV()

		return rs.Type != guestTypeQemu || rs.VMID == vmID || offline[rs.Node] ||
			isShadow || (!shared && vol.Node() != "" && vol.Node() != rs.Node)
	})

	if len(resources) == 0 {
		return nil, nil
	}

	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg   sync.WaitGroup
		next atomic.Int64
	)

	volID := vol.VolID()
	found := make([]bool, len(resources))
	errs := make([]error, len(resources))
	workers := min(configReaders, len(resources))

	for range workers {
		wg.Go(func() {
			for i := int(next.Add(1) - 1); i < len(resources) && scanCtx.Err() == nil; i = int(next.Add(1) - 1) {
				rs := resources[i]

				cfgs, err := toolsproxmox.GetVMConfigs(scanCtx, cl, rs.Node, rs.VMID)
				if err != nil {
					if !errors.Is(err, context.Canceled) || ctx.Err() != nil {
						errs[i] = fmt.Errorf("failed to get config of vm %d: %w", rs.VMID, err)
					}

					cancel()

					return
				}

				found[i] = hasDisk(cfgs.Current, volID) || hasDisk(cfgs.Pending, volID)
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

	var vms []int

	for i, rs := range resources {
		if found[i] {
			vms = append(vms, rs.VMID)
		}
	}

	return vms, nil
}

// hasDisk reports whether cfg has volID on any bus. The plugin itself only uses SCSI, but a
// static volume can be the disk of a VM that somebody else set up.
func hasDisk(cfg *qemu.Config, volID string) bool {
	if cfg == nil {
		return false
	}

	for _, drives := range []map[int]qemu.Drive{cfg.SCSI, cfg.VirtIO, cfg.SATA, cfg.IDE} {
		for _, drive := range drives {
			if drive.File == volID {
				return true
			}
		}
	}

	return false
}

func getStorageContent(ctx context.Context, cl *proxmoxrest.Client, vol *volume.Volume) (*storage.Volume, error) {
	if vol.Node() == "" {
		return nil, errors.New("node is required")
	}

	if _, err := cl.Nodes(vol.Node()).Storage().Status(ctx, vol.Storage()); err != nil {
		if proxmoxrest.IsNotFound(err) {
			return nil, errors.New(ErrorNotFound)
		}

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

// revertPendingVolume discards the pending entries of pvc's failed hotplugs,
// so the pending view no longer holds pvc in a slot it isn't current in.
// Only pvc's own pending entries are touched.
func revertPendingVolume(ctx context.Context, cl *proxmoxrest.Client, node string, id int, cfgs *toolsproxmox.VMConfigs, pvc string) error {
	luns := cfgs.PendingOnly(pvc)
	if len(luns) == 0 {
		return nil
	}

	keys := make([]string, 0, len(luns))
	for _, lun := range luns {
		keys = append(keys, deviceNamePrefix+strconv.Itoa(lun))
	}

	if err := cl.Nodes(node).Qemu().UpdateConfig(ctx, id, &qemu.Config{Revert: keys}); err != nil {
		return fmt.Errorf("failed to revert pending disk %s: %v", strings.Join(keys, ","), err)
	}

	for _, lun := range luns {
		if current, ok := cfgs.Current.SCSI[lun]; ok {
			cfgs.Pending.SCSI[lun] = current
		} else {
			delete(cfgs.Pending.SCSI, lun)
		}
	}

	return nil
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
			return rs.Name == vol.PV(), nil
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
	if err := revertPendingVolume(ctx, cl, node, id, cfgs, vol.Disk()); err != nil {
		return nil, err
	}

	wwm := ""

	// Only the current config counts. A volume that is current but pending
	// deletion (a hot-unplug that failed) is still attached; the queued delete
	// may detach it later, e.g. on the guest's next reboot.
	lun, exist := toolsproxmox.VolumeLun(cfgs.Current, vol.Disk())
	if exist {
		wwm = strings.TrimPrefix(cfgs.Current.SCSI[lun].WWN, "0x")
		if wwm == "" {
			// This scenario occurs when the disk is attached but does not have a WWN set,
			// some one manually attached the disk without specifying a WWN.
			wwm = generateWWN(vol.PV(), lun)

			drive := cfgs.Current.SCSI[lun]
			drive.WWN = "0x" + wwm

			if err := setDrive(ctx, cl, node, id, lun, drive); err != nil {
				return nil, fmt.Errorf("unable to set disk wwn: %w, drive=%+v", err, drive)
			}
		}
	} else {
		for lun = 1; lun < 30; lun++ {
			if !cfgs.LunFree(lun) {
				continue
			}

			wwm = generateWWN(vol.PV(), lun)

			drive := driveOptions(qemu.Drive{}, options)
			drive.File = vol.VolID()
			drive.WWN = "0x" + wwm

			if err := setDrive(ctx, cl, node, id, lun, drive); err != nil {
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
	if err := revertPendingVolume(ctx, cl, node, id, cfgs, vol.Disk()); err != nil {
		return err
	}

	// Unlinking the current disk also retries a hot-unplug that failed
	// (current, pending deletion).
	if lun, ok := toolsproxmox.VolumeLun(cfgs.Current, vol.Disk()); ok {
		device := deviceNamePrefix + strconv.Itoa(lun)

		if err := cl.Nodes(node).Qemu().Unlink(ctx, id, &qemu.UnlinkOptions{IDList: []string{device}}); err != nil {
			return fmt.Errorf("failed to unlink disk: %v", err)
		}
	}

	return nil
}

// findAttachedLun returns the node of the VM and the lun and drive that hold vol now. The
// error wraps errVolumeMoved when the VM does not have vol.
func findAttachedLun(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume) (node string, lun int, drive qemu.Drive, err error) {
	node, err = findVMNode(ctx, cl, id)
	if err != nil {
		return "", 0, qemu.Drive{}, fmt.Errorf("failed to find vm %d: %w", id, err)
	}

	cfg, err := toolsproxmox.GetVMCurrentConfig(ctx, cl, node, id)
	if err != nil {
		return "", 0, qemu.Drive{}, fmt.Errorf("failed to get vm config: %w", err)
	}

	lun, ok := toolsproxmox.VolumeLun(cfg, vol.Disk())
	if !ok {
		return "", 0, qemu.Drive{}, fmt.Errorf("%w: volume %s, vm %d", errVolumeMoved, vol.VolumeID(), id)
	}

	return node, lun, cfg.SCSI[lun], nil
}

// setDrive writes one SCSI slot and waits until Proxmox has done it. It does not use the
// library's AttachDrive, which cannot ask Proxmox to hold the reply.
func setDrive(ctx context.Context, cl *proxmoxrest.Client, node string, id, lun int, drive qemu.Drive) error {
	task, err := cl.Nodes(node).Qemu().UpdateConfigAsync(ctx, id, &qemu.Config{
		SCSI:            map[int]qemu.Drive{lun: drive},
		BackgroundDelay: toolsproxmox.ServerWait,
	})
	if err != nil {
		return err
	}

	return toolsproxmox.WaitTask(ctx, task, 5*time.Minute)
}

func updateVolume(ctx context.Context, cl *proxmoxrest.Client, id int, vol *volume.Volume, options map[string]string) error {
	node, lun, drive, err := findAttachedLun(ctx, cl, id, vol)
	if err != nil {
		return err
	}

	drive = driveOptions(drive, options)

	if err := setDrive(ctx, cl, node, id, lun, drive); err != nil {
		return fmt.Errorf("unable to update disk: %w, drive=%+v", err, drive)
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

		if _, ok := toolsproxmox.VolumeLun(cfg, vol.Disk()); ok {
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

		if !cfgs.Detached(vol.Disk()) {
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

// resizeVMDisk grows a guest's disk, waiting for the resize task to complete.
func resizeVMDisk(ctx context.Context, cl *proxmoxrest.Client, node string, vmid int, disk, size string) error {
	task, err := cl.Nodes(node).Qemu().Resize(ctx, vmid, &qemu.ResizeOptions{Disk: disk, Size: size})
	if err != nil {
		return fmt.Errorf("unable to resize virtual machine disk: %w", err)
	}

	if err := toolsproxmox.WaitTask(ctx, task, 5*time.Minute); err != nil {
		return fmt.Errorf("unable to resize virtual machine disk: %w", err)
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
