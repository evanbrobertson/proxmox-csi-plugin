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

// VolumeLun reports whether a SCSI disk of cfg is the volume volID, returning
// its lun. The whole ID has to match: vm-100-disk-1 is not vm-100-disk-10.
func VolumeLun(cfg *qemu.Config, volID string) (int, bool) {
	if volID == "" {
		return 0, false
	}

	for lun, disk := range cfg.SCSI {
		if disk.File == volID {
			return lun, true
		}
	}

	return 0, false
}

// Detached reports whether the volume is gone from the guest, which it is only if
// neither view has it: a disk still current but pending deletion is a
// hot-unplug that failed, and a disk pending addition is a hotplug that failed.
func (c *VMConfigs) Detached(volID string) bool {
	if _, ok := VolumeLun(c.Current, volID); ok {
		return false
	}

	_, ok := VolumeLun(c.Pending, volID)

	return !ok
}

// PendingOnly returns the SCSI luns where only the pending view has the volume:
// hotplugs of it that failed.
func (c *VMConfigs) PendingOnly(volID string) []int {
	if volID == "" {
		return nil
	}

	var luns []int

	for lun, disk := range c.Pending.SCSI {
		if disk.File == volID && c.Current.SCSI[lun].File != volID {
			luns = append(luns, lun)
		}
	}

	return luns
}

// OnOtherBus reports whether a disk that is not SCSI has the volume. The plugin only
// attaches SCSI disks, so somebody else set such a disk up.
func (c *VMConfigs) OnOtherBus(volID string) bool {
	for _, cfg := range []*qemu.Config{c.Current, c.Pending} {
		for _, drives := range []map[int]qemu.Drive{cfg.VirtIO, cfg.SATA, cfg.IDE} {
			for _, drive := range drives {
				if drive.File == volID {
					return true
				}
			}
		}
	}

	return false
}

// LunFree reports whether the SCSI slot is empty in both views.
func (c *VMConfigs) LunFree(lun int) bool {
	_, inCurrent := c.Current.SCSI[lun]
	_, inPending := c.Pending.SCSI[lun]

	return !inCurrent && !inPending
}
