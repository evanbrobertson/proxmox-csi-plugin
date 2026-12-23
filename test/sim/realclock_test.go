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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sergelogvinov/proxmox-csi-plugin/pkg/csi"

	"k8s.io/cloud-provider-openstack/pkg/util/mount"
	mountutil "k8s.io/mount-utils"
	"k8s.io/utils/exec"
	testingexec "k8s.io/utils/exec/testing"
)

// direct serves requests at once, on the real clock.
type direct struct {
	w     *World
	hook  func(req *http.Request)
	calls atomic.Int64
	bytes atomic.Int64
}

func (d *direct) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}

	if d.hook != nil {
		d.hook(req)
	}

	code, body := d.w.Handle(req.Method, req.URL.Path, req.URL.Query())
	d.calls.Add(1)
	d.bytes.Add(int64(len(body)))

	return &http.Response{
		StatusCode: code, Status: fmt.Sprint(code), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{"Content-Type": {"application/json"}},
		Body:   io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: req,
	}, nil
}

func publish(ctx context.Context, svc *csi.ControllerService, id string) error {
	_, err := svc.ControllerPublishVolume(ctx, &proto.ControllerPublishVolumeRequest{VolumeId: id, NodeId: "worker-1", VolumeCapability: capability()})

	return err
}

// TestVMLock attaches many volumes to one VM at the same time: each needs its own slot.
func TestVMLock(t *testing.T) {
	const n = 24

	w := cluster()
	for i := range n {
		w.Storages["san"].AddVol("", fmt.Sprintf("vm-9999-pvc-%02d", i), gib)
	}

	svc := NewService(t, w, &direct{w: w})

	var wg sync.WaitGroup

	for i := range n {
		wg.Go(func() {
			if err := publish(t.Context(), svc, fmt.Sprintf("%s//san/vm-9999-pvc-%02d", region, i)); err != nil {
				t.Error(err)
			}
		})
	}

	wg.Wait()

	for i := range n {
		if slots := w.DiskSlots(101, fmt.Sprintf("san:vm-9999-pvc-%02d", i)); len(slots) != 1 {
			t.Errorf("volume %d is on slots %v", i, slots)
		}
	}
}

// A call that waits for the VM lock ends when its caller gives up.
func TestLockHonorsContext(t *testing.T) {
	w := sanCluster()
	entered, release := make(chan struct{}), make(chan struct{})

	var once sync.Once

	svc := NewService(t, w, &direct{w: w, hook: func(req *http.Request) {
		if req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/config") {
			once.Do(func() { close(entered); <-release })
		}
	}})

	first, second := make(chan error, 1), make(chan error, 1)

	go func() { err := publish(t.Context(), svc, sanA); first <- err }()

	<-entered

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	go func() { err := publish(ctx, svc, sanB); second <- err }()

	select {
	case err := <-second:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("waiting for the lock ended with %v, want DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("a call is still blocked long after its deadline")
	}

	close(release)

	if err := <-first; err != nil {
		t.Error(err)
	}
}

// nodeMount is a node with staged volumes: path -> device.
type nodeMount struct {
	mount.IMount

	mu     sync.Mutex
	mounts map[string]string
	fake   *mountutil.FakeMounter
}

func (m *nodeMount) MakeFile(string) error { return nil }

func newNodeMount() *nodeMount {
	return &nodeMount{mounts: map[string]string{}, fake: mountutil.NewFakeMounter(nil)}
}

func (m *nodeMount) GetMountFs(path string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if dev, ok := m.mounts[path]; ok {
		return []byte(dev), nil
	}

	return nil, errors.New("exit status 1")
}

func (m *nodeMount) UnmountPath(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.mounts, path)

	return nil
}

func (m *nodeMount) IsLikelyNotMountPointAttach(path string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, mounted := m.mounts[path]

	return !mounted, nil
}

func strictOrLog(t *testing.T, reproduced bool, what string) {
	t.Helper()

	switch {
	case !reproduced:
		t.Errorf("no longer reproduces, make this an ordinary test: %s", what)
	case os.Getenv("SIM_STRICT") == "1":
		t.Error(what)
	default:
		t.Logf("KNOWN BUG reproduced: %s", what)
	}
}

// One lock covers every volume of the node, and an unstage holds it for fstrim plus 3s.
func TestKnownUnstageIsSerial(t *testing.T) {
	t.Parallel()

	const n = 4

	m := newNodeMount()
	node := csi.NewNodeService("worker-1", nil)
	node.Mount = m

	for i := range n {
		m.mounts[fmt.Sprintf("/sim-does-not-exist/%d", i)] = fmt.Sprintf("/dev/sim-does-not-exist-%d", i)
	}

	start := time.Now()

	var wg sync.WaitGroup

	for i := range n {
		path := fmt.Sprintf("/sim-does-not-exist/%d", i)

		wg.Go(func() {
			if _, err := node.NodeUnstageVolume(t.Context(), &proto.NodeUnstageVolumeRequest{VolumeId: "v", StagingTargetPath: path}); err != nil {
				t.Error(err)
			}
		})
	}

	wg.Wait()

	took := time.Since(start)
	strictOrLog(t, took > (n*3-1)*time.Second, fmt.Sprintf("unstaging %d unrelated volumes at once took %s", n, took.Round(100*time.Millisecond)))
}

// fakeCryptsetup keeps mappings as files. It follows cryptsetup: opening an open device
// fails with exit code 5, and resize takes the name of an active mapping.
const fakeCryptsetup = `#!/bin/sh
cat >/dev/null
echo "$@" >>"$SIM_LUKS/log"
case "$1" in
luksFormat) for a; do case "$a" in /*) printf 'LUKS\272\276\000\002' | dd of="$a" conv=notrunc 2>/dev/null;; esac; done;;
luksOpen) [ -e "$SIM_LUKS/$3" ] && { echo "Device $3 already exists." >&2; exit 5; }; : >"$SIM_LUKS/$3";;
luksClose) [ -e "$SIM_LUKS/busy" ] && { echo "Device is still in use." >&2; exit 5; }; rm "$SIM_LUKS/${2##*/}";;
resize) [ -e "$SIM_LUKS/${2##*/}" ] || { echo "Device $2 not found" >&2; exit 4; };;
esac
`

func luksNode(t *testing.T) (dir string, node *csi.NodeService, m *nodeMount) {
	t.Helper()

	dir = t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cryptsetup"), []byte(fakeCryptsetup), 0o700); err != nil { //nolint:gosec
		t.Fatal(err)
	}

	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("SIM_LUKS", dir)

	m = newNodeMount()
	node = csi.NewNodeService("worker-1", nil)
	node.Mount = m

	return dir, node, m
}

// The unmount succeeds and luksClose fails. The retry no longer finds the mount, so it
// does not know the mapping either, and reports success.
func TestKnownUnstageLeaksMapping(t *testing.T) {
	dir, node, m := luksNode(t)

	mapping := filepath.Join(dir, "sdb-encrypted")
	for _, f := range []string{mapping, filepath.Join(dir, "busy")} {
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	m.mounts["/sim-does-not-exist"] = "/dev/mapper/sdb-encrypted"
	req := &proto.NodeUnstageVolumeRequest{VolumeId: "v", StagingTargetPath: "/sim-does-not-exist"}

	if _, err := node.NodeUnstageVolume(t.Context(), req); err == nil {
		t.Fatal("setup: the first unstage should fail in luksClose")
	}

	if err := os.Remove(filepath.Join(dir, "busy")); err != nil {
		t.Fatal(err)
	}

	_, err := node.NodeUnstageVolume(t.Context(), req)
	_, statErr := os.Stat(mapping)
	strictOrLog(t, err == nil && statErr == nil, "NodeUnstageVolume succeeded with the LUKS mapping still open")
}

func (m *nodeMount) Mounter() *mountutil.SafeFormatAndMount {
	return &mountutil.SafeFormatAndMount{Interface: m.fake, Exec: brokenExec{}}
}

// brokenExec fails every command (blkid, mkfs, fsck).
type brokenExec struct{ exec.Interface }

func (brokenExec) Command(string, ...string) exec.Cmd {
	fail := func() ([]byte, []byte, error) { return nil, nil, &testingexec.FakeExitError{Status: 4} }

	return &testingexec.FakeCmd{
		CombinedOutputScript: []testingexec.FakeAction{fail}, OutputScript: []testingexec.FakeAction{fail}, RunScript: []testingexec.FakeAction{fail},
	}
}

func stageEncrypted(t *testing.T, node *csi.NodeService, dev string, pc map[string]string) error {
	t.Helper()

	ctx := map[string]string{"DevicePath": dev}
	maps.Copy(ctx, pc)

	_, err := node.NodeStageVolume(t.Context(), &proto.NodeStageVolumeRequest{
		VolumeId: "v", StagingTargetPath: "/sim-does-not-exist", PublishContext: ctx, VolumeCapability: capability(),
		Secrets: map[string]string{csi.EncryptionPassphraseKey: "secret"},
	})

	return err
}

// The mapping is opened, the mount fails, and nothing closes the mapping: every retry then
// fails in luksOpen, for good.
func TestKnownStageRetryAfterMountFailure(t *testing.T) {
	dir, node, _ := luksNode(t)

	dev := filepath.Join(t.TempDir(), "sdb")
	if err := os.WriteFile(dev, make([]byte, 4<<20), 0o600); err != nil {
		t.Fatal(err)
	}

	first := stageEncrypted(t, node, dev, nil)
	if first == nil {
		t.Fatal("setup: the mount should fail")
	}

	second := stageEncrypted(t, node, dev, nil)
	log, _ := os.ReadFile(filepath.Join(dir, "log")) //nolint:errcheck
	strictOrLog(t, second != nil && strings.Contains(second.Error(), "still in use") && !strings.Contains(string(log), "luksClose"),
		fmt.Sprintf("the retry fails before it reaches the mount: first %v, then %v", first, second))
}

// A larger encrypted clone is resized before it is opened, but cryptsetup resizes open mappings only.
func TestKnownEncryptedCloneResize(t *testing.T) {
	_, node, _ := luksNode(t)

	dev := filepath.Join(t.TempDir(), "sdb")
	if err := os.WriteFile(dev, make([]byte, 4<<20), 0o600); err != nil {
		t.Fatal(err)
	}

	err := stageEncrypted(t, node, dev, map[string]string{"resizeRequired": "true"})
	strictOrLog(t, err != nil && strings.Contains(err.Error(), "Could not resize encrypted volume"), fmt.Sprintf("staging fails: %v", err))
}

// The kubelet repeats NodePublishVolume whenever it is unsure. For a block volume every
// call adds one more bind mount on the same path, and one unpublish removes only the last.
func TestKnownBlockPublishStacks(t *testing.T) {
	m := newNodeMount()
	node := csi.NewNodeService("worker-1", nil)
	node.Mount = m

	dir := t.TempDir()

	dev := filepath.Join(dir, "sdb")
	if err := os.WriteFile(dev, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if _, err := node.NodePublishVolume(t.Context(), &proto.NodePublishVolumeRequest{
			VolumeId: "v", StagingTargetPath: "/sim-does-not-exist", TargetPath: filepath.Join(dir, "target"),
			PublishContext: map[string]string{"DevicePath": dev},
			VolumeCapability: &proto.VolumeCapability{
				AccessMode: capability().GetAccessMode(),
				AccessType: &proto.VolumeCapability_Block{Block: &proto.VolumeCapability_BlockVolume{}},
			},
		}); err != nil {
			t.Fatal(err)
		}
	}

	strictOrLog(t, len(m.fake.MountPoints) == 2, "two publish calls left two mounts on one target path")
}
