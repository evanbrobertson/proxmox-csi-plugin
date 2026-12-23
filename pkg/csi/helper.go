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
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/siderolabs/go-retry/retry"
	"google.golang.org/grpc/status"

	"github.com/sergelogvinov/proxmox-csi-plugin/pkg/utils/provider"
	volume "github.com/sergelogvinov/proxmox-csi-plugin/pkg/utils/volume"

	corev1 "k8s.io/api/core/v1"
)

// Common allocation units
const (
	KiB int64 = 1024
	MiB int64 = 1024 * KiB
	GiB int64 = 1024 * MiB
	TiB int64 = 1024 * GiB
)

const (
	// Group name
	Group = "proxmox.sinextra.dev"

	// AnnotationProxmoxInstanceID is the annotation used to store the Proxmox node virtual machine ID.
	AnnotationProxmoxInstanceID = Group + "/instance-id"
)

type lockEntry struct {
	ch   chan struct{}
	refs int
}

// Locks serializes the changes to one VM and to one volume. Every call that reads a VM's
// disks and then writes to a slot has to hold the VM's lock across both, or the slot can
// change hands in between. Entries are deleted once no caller holds or waits on them, so
// memory stays bounded by the number of concurrent calls.
type Locks struct {
	mu      sync.Mutex
	entries map[string]*lockEntry
}

// NewLocks creates a new instance of Locks.
func NewLocks() *Locks {
	return &Locks{
		entries: make(map[string]*lockEntry),
	}
}

// LockVM locks a VM. It gives up when ctx ends.
func (l *Locks) LockVM(ctx context.Context, region string, vmID int) (unlock func(), err error) {
	return l.lock(ctx, region+"/"+strconv.Itoa(vmID))
}

// LockVolume keeps two calls from attaching one volume to two VMs, for which each would hold
// a different VM lock. A call that needs both takes this one first. The key has no zone,
// because the ID of a shared volume can have one or not.
func (l *Locks) LockVolume(ctx context.Context, vol *volume.Volume) (unlock func(), err error) {
	return l.lock(ctx, "volume/"+vol.Region()+"/"+vol.VolID())
}

func (l *Locks) lock(ctx context.Context, key string) (unlock func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[string]*lockEntry)
	}

	e := l.entries[key]
	if e == nil {
		e = &lockEntry{ch: make(chan struct{}, 1)}
		l.entries[key] = e
	}

	e.refs++
	l.mu.Unlock()

	select {
	case e.ch <- struct{}{}:
		var once sync.Once

		return func() {
			once.Do(func() {
				<-e.ch
				l.release(key, e)
			})
		}, nil
	case <-ctx.Done():
		l.release(key, e)

		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (l *Locks) release(key string, e *lockEntry) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e.refs--
	if e.refs == 0 {
		delete(l.entries, key)
	}
}

// ParseEndpoint parses the endpoint string and returns the scheme and address
func ParseEndpoint(endpoint string) (string, string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", "", fmt.Errorf("could not parse endpoint: %v", err)
	}

	addr := path.Join(u.Host, filepath.FromSlash(u.Path))

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "tcp":
	case "unix":
		addr = path.Join("/", addr)
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return "", "", fmt.Errorf("could not remove unix domain socket %q: %v", addr, err)
		}
	default:
		return "", "", fmt.Errorf("unsupported protocol: %s", scheme)
	}

	return scheme, addr, nil
}

// ProxmoxVMIDbyNode returns the Proxmox VM ID from the specified kubernetes node.
func ProxmoxVMIDbyNode(node *corev1.Node) (int, error) {
	vmID, err := provider.GetVMID(node.Spec.ProviderID)
	if err != nil {
		if vmID, err := strconv.Atoi(node.Annotations[AnnotationProxmoxInstanceID]); err == nil {
			return vmID, nil
		}
	}

	return vmID, err
}

// GetNodeTopology extracts region and zone from the provided labels map.
func GetNodeTopology(labels map[string]string) (region, zone string) {
	region = labels[ProxmoxRegion]
	if region == "" {
		region = labels[corev1.LabelTopologyRegion]
	}

	zone = labels[ProxmoxNode]
	if zone == "" {
		zone = labels[corev1.LabelTopologyZone]
	}

	return region, zone
}

func locationFromTopologyRequirement(tr *proto.TopologyRequirement) (region, zone string) {
	if tr == nil {
		return "", ""
	}

	for _, top := range tr.GetPreferred() {
		segment := top.GetSegments()

		tsr, tsz := GetNodeTopology(segment)
		if tsr != "" && tsz != "" {
			return tsr, tsz
		}

		if tsr != "" && region == "" {
			region = tsr
		}
	}

	for _, top := range tr.GetRequisite() {
		segment := top.GetSegments()

		tsr, tsz := GetNodeTopology(segment)
		if tsr != "" && tsz != "" {
			return tsr, tsz
		}

		if tsr != "" && region == "" {
			region = tsr
		}
	}

	return region, ""
}

func getDevicePath(deviceContext map[string]string) (string, error) {
	sysPath := "/sys/bus/scsi/devices"

	devicePath := deviceContext["DevicePath"]
	if len(devicePath) == 0 {
		return "", fmt.Errorf("DevicePath must be provided")
	}

	deviceWWN := ""
	if strings.HasPrefix(devicePath, "/dev/disk/by-id/wwn-0x") {
		deviceWWN = devicePath[len("/dev/disk/by-id/wwn-0x"):]
	}

	if deviceWWN != "" {
		if dirs, err := os.ReadDir(sysPath); err == nil {
			for _, f := range dirs {
				device := f.Name()

				// /sys/bus/scsi/devices/0:0:0:0
				arr := strings.Split(device, ":")
				if len(arr) < 4 {
					continue
				}

				_, err := strconv.Atoi(arr[3])
				if err != nil {
					continue
				}

				vendorBytes, err := os.ReadFile(filepath.Join(sysPath, device, "vendor"))
				if err != nil {
					continue
				}

				vendor := strings.TrimSpace(string(vendorBytes))
				if strings.ToUpper(vendor) != "QEMU" {
					continue
				}

				wwidBytes, err := os.ReadFile(filepath.Join(sysPath, device, "wwid"))
				if err != nil {
					continue
				}

				wwid := strings.TrimSpace(string(wwidBytes))
				if !strings.HasPrefix(wwid, "naa.") {
					continue
				}

				wwn := wwid[len("naa."):]
				if wwn == deviceWWN {
					if dev, err := os.ReadDir(filepath.Join(sysPath, device, "block")); err == nil {
						if len(dev) > 0 {
							devName := dev[0].Name()

							return fmt.Sprintf("/dev/%s", devName), nil
						}

						return "", fmt.Errorf("no block device found")
					}
				}
			}
		}
	}

	err := retry.Constant(10*time.Second, retry.WithUnits(50*time.Millisecond)).Retry(func() error {
		if _, err := os.Stat(devicePath); err != nil {
			if os.IsNotExist(err) {
				return retry.ExpectedError(err)
			}

			return err
		}

		return nil
	})
	if err != nil {
		if retry.IsTimeout(err) {
			return "", fmt.Errorf("device %s is not found", devicePath)
		}

		return "", err
	}

	return devicePath, nil
}

// waitForDeviceReady waits until the block device reports a non-zero size and its first sector is readable.
// A hot-plugged disk can be visible in sysfs before it accepts I/O, and blkid treats such a device as unformatted.
func waitForDeviceReady(devicePath string, timeout time.Duration) error {
	var lastErr error

	err := retry.Constant(timeout, retry.WithUnits(100*time.Millisecond)).Retry(func() error {
		if lastErr = checkDeviceReady(devicePath); lastErr != nil {
			return retry.ExpectedError(lastErr)
		}

		return nil
	})
	if err != nil {
		if retry.IsTimeout(err) && lastErr != nil {
			return fmt.Errorf("device %s is not ready: %w", devicePath, lastErr)
		}

		return fmt.Errorf("device %s is not ready: %w", devicePath, err)
	}

	return nil
}

func checkDeviceReady(devicePath string) error {
	f, err := os.OpenFile(devicePath, os.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("failed to open device: %w", err)
	}

	defer f.Close() //nolint:errcheck

	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("failed to get device size: %w", err)
	}

	if size == 0 {
		return fmt.Errorf("device size is zero")
	}

	sector := make([]byte, 512)
	if _, err := f.ReadAt(sector, 0); err != nil {
		return fmt.Errorf("failed to read first sector: %w", err)
	}

	return nil
}

// RoundUpSizeBytes calculates how many allocation units are needed to accommodate
// a volume of given size. E.g. when user wants 1500MiB volume, while AWS EBS
// allocates volumes in gibibyte-sized chunks,
// RoundUpSizeBytes(1500 * 1024*1024, 1024*1024*1024) returns '2*1024*1024*1024' (2GiB)
// (2 GiB is the smallest allocatable volume that can hold 1500MiB)
func RoundUpSizeBytes(volumeSizeBytes int64, allocationUnitBytes int64) int64 {
	if volumeSizeBytes == 0 {
		return allocationUnitBytes
	}

	return allocationUnitBytes * ((volumeSizeBytes + allocationUnitBytes - 1) / allocationUnitBytes)
}
