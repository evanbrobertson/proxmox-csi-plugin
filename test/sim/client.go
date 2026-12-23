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

	proto "github.com/container-storage-interface/spec/lib/go/csi"
)

const gib = int64(1) << 30

func capability() *proto.VolumeCapability {
	return &proto.VolumeCapability{
		AccessMode: &proto.VolumeCapability_AccessMode{Mode: proto.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		AccessType: &proto.VolumeCapability_Mount{Mount: &proto.VolumeCapability_MountVolume{FsType: "ext4"}},
	}
}

// createReq is what external-provisioner sends for a claim scheduled to zone.
func createReq(name, storage, zone string, size int64) *proto.CreateVolumeRequest {
	seg := map[string]string{"topology.kubernetes.io/region": region}
	if zone != "" {
		seg["topology.kubernetes.io/zone"] = zone
	}

	return &proto.CreateVolumeRequest{
		Name: name, Parameters: map[string]string{keyStorage: storage},
		CapacityRange:      &proto.CapacityRange{RequiredBytes: size},
		VolumeCapabilities: []*proto.VolumeCapability{capability()},
		AccessibilityRequirements: &proto.TopologyRequirement{
			Preferred: []*proto.Topology{{Segments: seg}},
		},
	}
}

func (s *Sim) createFn(req *proto.CreateVolumeRequest, id *string, vc *map[string]string) func(context.Context) error {
	return func(ctx context.Context) error {
		r, err := s.Svc.CreateVolume(ctx, req)
		*id, *vc = r.GetVolume().GetVolumeId(), r.GetVolume().GetVolumeContext()

		return err
	}
}

// Create runs CreateVolume and returns the volume.
func (s *Sim) Create(req *proto.CreateVolumeRequest) (*proto.Volume, error) {
	var vol *proto.Volume

	err := s.Do("CreateVolume "+req.GetName(), func(ctx context.Context) error {
		r, err := s.Svc.CreateVolume(ctx, req)
		vol = r.GetVolume()

		return err
	})

	return vol, err
}

func (s *Sim) deleteFn(id string) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := s.Svc.DeleteVolume(ctx, &proto.DeleteVolumeRequest{VolumeId: id})

		return err
	}
}

func (s *Sim) publishFn(id, node string, vc map[string]string, out *map[string]string) func(context.Context) error {
	return func(ctx context.Context) error {
		r, err := s.Svc.ControllerPublishVolume(ctx, &proto.ControllerPublishVolumeRequest{
			VolumeId: id, NodeId: node, VolumeCapability: capability(), VolumeContext: vc,
		})
		if out != nil {
			*out = r.GetPublishContext()
		}

		return err
	}
}

func (s *Sim) unpublishFn(id, node string) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := s.Svc.ControllerUnpublishVolume(ctx, &proto.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: node})

		return err
	}
}

func (s *Sim) expandFn(id string, size int64) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := s.Resizer.ControllerExpandVolume(ctx, &proto.ControllerExpandVolumeRequest{
			VolumeId: id, CapacityRange: &proto.CapacityRange{RequiredBytes: size},
		})

		return err
	}
}

func (s *Sim) modifyFn(id string, params map[string]string) func(context.Context) error {
	return func(ctx context.Context) error {
		_, err := s.Resizer.ControllerModifyVolume(ctx, &proto.ControllerModifyVolumeRequest{VolumeId: id, MutableParameters: params})

		return err
	}
}

// Publish attaches the volume and returns the publish context.
func (s *Sim) Publish(id, node string, vc map[string]string) (map[string]string, error) {
	var pc map[string]string

	err := s.Do(fmt.Sprintf("Publish %s on %s", id, node), s.publishFn(id, node, vc, &pc))

	return pc, err
}

// Unpublish detaches the volume.
func (s *Sim) Unpublish(id, node string) error {
	return s.Do(fmt.Sprintf("Unpublish %s from %s", id, node), s.unpublishFn(id, node))
}
