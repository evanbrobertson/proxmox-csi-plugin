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

package proxmox

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	proxmoxrest "github.com/sergelogvinov/go-proxmox-rest"
	"github.com/sergelogvinov/go-proxmox-rest/nodes/qemu"
)

// VMConfigs holds both views of a guest's configuration. Proxmox records a
// disk hotplug or hot-unplug that failed as a pending change, so the two views
// disagree exactly when an attach or detach did not complete.
type VMConfigs struct {
	// Current is the configuration actually applied to the guest.
	Current *qemu.Config
	// Pending is Proxmox's default view: Current with the pending changes
	// applied, so disks pending addition appear and disks pending deletion
	// disappear.
	Pending *qemu.Config
}

// GetVMCurrentConfig returns the guest's current (applied) configuration,
// ignoring pending changes.
func GetVMCurrentConfig(ctx context.Context, client *proxmoxrest.Client, node string, vmID int) (*qemu.Config, error) {
	return client.Nodes(node).Qemu().Config(ctx, vmID, &qemu.ConfigOptions{Current: true})
}

// GetVMConfigs returns both the current and the pending view of the guest's configuration.
func GetVMConfigs(ctx context.Context, client *proxmoxrest.Client, node string, vmID int) (*VMConfigs, error) {
	current, err := GetVMCurrentConfig(ctx, client, node, vmID)
	if err != nil {
		return nil, err
	}

	// nil options on purpose: Proxmox's default view is the pending one.
	pending, err := client.Nodes(node).Qemu().Config(ctx, vmID, nil)
	if err != nil {
		return nil, err
	}

	return &VMConfigs{Current: current, Pending: pending}, nil
}

// diskKey matches the config keys that hold a guest's disks. The plugin itself only uses SCSI,
// but a static volume can be the disk of a VM that somebody else set up.
var diskKey = regexp.MustCompile(`^(scsi|virtio|sata|ide)\d+$`)

// VolumeUse is what the configuration of a guest says about one volume.
type VolumeUse struct {
	// Name is the name of the guest.
	Name string
	// Current is set when a disk of the guest has the volume now.
	Current bool
	// Pending is set when a pending change adds the volume, as a hotplug that failed does.
	Pending bool
}

// GetVolumeUse looks for the volume volID on the disks of a guest. It compares the raw values
// and does not decode the rest of the configuration: qemu.Config rejects some valid ones, such
// as a network rate of 12.5, and this is asked of guests the plugin has nothing to do with.
func GetVolumeUse(ctx context.Context, client *proxmoxrest.Client, node string, vmID int, volID string) (VolumeUse, error) {
	var items []struct {
		Key     string `url:"key"`
		Value   any    `url:"value"`
		Pending any    `url:"pending"`
	}

	if err := client.Get(ctx, fmt.Sprintf("/nodes/%s/qemu/%d/pending", node, vmID), &items, nil); err != nil {
		return VolumeUse{}, err
	}

	// Proxmox always lists at least the digest. Without this check a reply that could not be
	// read would look like a guest without disks.
	if len(items) == 0 || items[0].Key == "" {
		return VolumeUse{}, fmt.Errorf("empty configuration of vm %d on node %s", vmID, node)
	}

	var use VolumeUse

	for _, item := range items {
		switch {
		case item.Key == "name" && item.Value != nil:
			use.Name = fmt.Sprint(item.Value)
		case diskKey.MatchString(item.Key):
			use.Current = use.Current || driveHasVolume(item.Value, volID)
			use.Pending = use.Pending || driveHasVolume(item.Pending, volID)
		}
	}

	return use, nil
}

// driveHasVolume reports whether a raw drive value, such as "san:vm-1-disk-0,size=1G", is volID.
func driveHasVolume(value any, volID string) bool {
	drive, ok := value.(string)
	if !ok {
		return false
	}

	for option := range strings.SplitSeq(drive, ",") {
		if strings.TrimPrefix(option, "file=") == volID {
			return true
		}
	}

	return false
}

// VolumeLun reports whether a SCSI disk of cfg is the volume pvc, returning
// its lun.
func VolumeLun(cfg *qemu.Config, pvc string) (int, bool) {
	if pvc == "" {
		return 0, false
	}

	for lun, disk := range cfg.SCSI {
		if strings.Contains(disk.File, pvc) {
			return lun, true
		}
	}

	return 0, false
}

// Detached reports whether pvc is gone from the guest, which it is only if
// neither view has it: a disk still current but pending deletion is a
// hot-unplug that failed, and a disk pending addition is a hotplug that failed.
func (c *VMConfigs) Detached(pvc string) bool {
	if _, ok := VolumeLun(c.Current, pvc); ok {
		return false
	}

	_, ok := VolumeLun(c.Pending, pvc)

	return !ok
}

// PendingOnly returns the SCSI luns where only the pending view has pvc:
// hotplugs of pvc that failed.
func (c *VMConfigs) PendingOnly(pvc string) []int {
	if pvc == "" {
		return nil
	}

	var luns []int

	for lun, disk := range c.Pending.SCSI {
		if !strings.Contains(disk.File, pvc) {
			continue
		}

		if current, ok := c.Current.SCSI[lun]; ok && strings.Contains(current.File, pvc) {
			continue
		}

		luns = append(luns, lun)
	}

	return luns
}

// LunFree reports whether the SCSI slot is empty in both views.
func (c *VMConfigs) LunFree(lun int) bool {
	_, inCurrent := c.Current.SCSI[lun]
	_, inPending := c.Pending.SCSI[lun]

	return !inCurrent && !inPending
}
