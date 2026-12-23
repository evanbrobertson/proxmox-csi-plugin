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
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// lab is a disposable Proxmox VE with the VMs 101 (worker-1) and 102 (worker-2) running and
// the shared storage "san". See README.md. The controller reaches it through a proxy that
// can hold one request, which makes a race repeatable.
type lab struct {
	proto.ControllerClient

	t          *testing.T
	url, token string
	mu         sync.Mutex
	hold       func(r *http.Request) bool
	held       chan struct{}
	release    chan struct{}
}

const labToken = "kubernetes-csi@pve!csi"

func newLab(t *testing.T) *lab {
	t.Helper()

	l := &lab{t: t, url: os.Getenv("LAB_PVE_URL"), token: os.Getenv("LAB_PVE_TOKEN")}
	if l.url == "" || l.token == "" {
		t.Skip("LAB_PVE_URL and LAB_PVE_TOKEN name a disposable Proxmox VE")
	}

	target, err := url.Parse(l.url)
	if err != nil {
		t.Fatal(err)
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}} //nolint:gosec // the lab has a self-signed certificate

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		l.mu.Lock()
		held, release := l.held, l.release

		stop := l.hold != nil && l.hold(r)
		if stop {
			l.hold = nil
		}
		l.mu.Unlock()

		if stop {
			close(held)
			<-release
		}

		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	l.ControllerClient, _ = startControllerAt(t, srv.URL, labToken, l.token)

	return l
}

// holdNext holds the next request that matches.
func (l *lab) holdNext(method, suffix string) (held <-chan struct{}, release func()) {
	l.mu.Lock()
	defer l.mu.Unlock()

	h, r := make(chan struct{}), make(chan struct{})
	l.held, l.release = h, r
	l.hold = func(r *http.Request) bool { return r.Method == method && strings.HasSuffix(r.URL.Path, suffix) }

	return h, sync.OnceFunc(func() { close(r) })
}

func (l *lab) get(path string, out any) {
	l.t.Helper()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, l.url+"/api2/json"+path, nil)
	if err != nil {
		l.t.Fatal(err)
	}

	req.Header.Set("Authorization", "PVEAPIToken="+labToken+"="+l.token)

	cl := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} //nolint:gosec

	res, err := cl.Do(req)
	if err != nil {
		l.t.Fatal(err)
	}
	defer res.Body.Close() //nolint:errcheck

	body, _ := io.ReadAll(res.Body) //nolint:errcheck
	if err := json.Unmarshal(body, &struct{ Data any }{out}); err != nil || res.StatusCode != http.StatusOK {
		l.t.Fatalf("GET %s: %s: %v", path, res.Status, err)
	}
}

// slots returns where a VM holds a volume now.
func (l *lab) slots(vmid int, id string) []string {
	l.t.Helper()

	cfg := map[string]any{}
	l.get(fmt.Sprintf("/nodes/pve-lab/qemu/%d/config?current=1", vmid), &cfg)

	disk := id[strings.LastIndex(id, "/")+1:]

	var out []string

	for _, k := range sortedKeys(cfg) {
		if v, ok := cfg[k].(string); ok && isDisk(k) && strings.HasPrefix(v, "san:"+disk+",") {
			out = append(out, k)
		}
	}

	return out
}

func (l *lab) size(id string) int64 {
	l.t.Helper()

	var vols []struct {
		VolID string
		Size  int64
	}

	l.get("/nodes/pve-lab/storage/san/content", &vols)

	for _, v := range vols {
		if v.VolID == "san:"+id[strings.LastIndex(id, "/")+1:] {
			return v.Size
		}
	}

	return 0
}

// volume creates a volume of 1 GiB. The tests delete their volumes; a test that stops early
// leaves them, with LAB_PREFIX in the name.
func (l *lab) volume(name string) string {
	l.t.Helper()

	r, err := l.CreateVolume(l.t.Context(), createReq(name, "san", "", gib))
	if err != nil {
		l.t.Fatalf("create: %v", err)
	}

	return r.GetVolume().GetVolumeId()
}

func (l *lab) publish(id string, worker int) (*proto.ControllerPublishVolumeResponse, error) {
	return l.ControllerPublishVolume(l.t.Context(), &proto.ControllerPublishVolumeRequest{
		VolumeId: id, NodeId: labNode(worker), VolumeCapability: capability(),
	})
}

func (l *lab) attach(id string, worker int) error {
	_, err := l.publish(id, worker)

	return err
}

func (l *lab) unpublish(id string, worker int) error {
	_, err := l.ControllerUnpublishVolume(l.t.Context(), &proto.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: labNode(worker)})

	return err
}

func (l *lab) remove(id string) error {
	_, err := l.DeleteVolume(l.t.Context(), &proto.DeleteVolumeRequest{VolumeId: id})

	return err
}

func labNode(worker int) string { return fmt.Sprintf("worker-%d/%d", worker, 100+worker) }

func (l *lab) must(err error) {
	l.t.Helper()

	if err != nil {
		l.t.Fatal(err)
	}
}

// labName keeps the volumes of two binaries apart.
func labName(name string) string { return os.Getenv("LAB_PREFIX") + name }

// overtakeLab tries to detach and attach while call waits at its held request.
func (l *lab) overtakeLab(method, suffix string, call, detach, attach func() error) (callErr error) {
	l.t.Helper()

	held, release := l.holdNext(method, suffix)
	defer release()

	first := make(chan error, 1)
	go func() { first <- call() }()

	select {
	case <-held:
	case err := <-first:
		l.t.Fatalf("the call ended before %s %s: %v", method, suffix, err)
	}

	second := make(chan error, 1)

	go func() {
		if err := detach(); err != nil {
			second <- err

			return
		}

		second <- attach()
	}()

	select {
	case err := <-second:
		l.must(err)
		release()

		return <-first
	case <-time.After(20 * time.Second):
		l.t.Log("detach and attach wait for the call, as they should")
		release()

		err := <-first

		l.must(<-second)

		return err
	}
}

// cleanupVolume registers a best-effort detach and delete for id so an early test failure
// does not leave disks attached to the lab VMs.
func (l *lab) cleanupVolume(id string, workers ...int) {
	l.t.Helper()

	l.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		for _, w := range workers {
			_, _ = l.ControllerUnpublishVolume(ctx, &proto.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: labNode(w)}) //nolint:errcheck
		}

		_, _ = l.DeleteVolume(ctx, &proto.DeleteVolumeRequest{VolumeId: id}) //nolint:errcheck
	})
}

func TestLabPublishToSecondNode(t *testing.T) {
	l := newLab(t)
	a := l.volume(labName("pub-a"))
	l.cleanupVolume(a, 1, 2)

	l.must(l.attach(a, 1))
	err := l.attach(a, 2)

	if on1, on2 := l.slots(101, a), l.slots(102, a); status.Code(err) != codes.FailedPrecondition || len(on2) != 0 {
		t.Errorf("attach to a second VM: %v, want FailedPrecondition; the volume is on %v of VM 101 and %v of VM 102", err, on1, on2)
	}

	l.must(l.unpublish(a, 2))
	l.must(l.unpublish(a, 1))
	l.must(l.attach(a, 2))
	l.must(l.unpublish(a, 2))
	l.must(l.remove(a))
}

func TestLabExpandHoldsSlot(t *testing.T) {
	l := newLab(t)
	a, b := l.volume(labName("exp-a")), l.volume(labName("exp-b"))
	l.cleanupVolume(a, 1)
	l.cleanupVolume(b, 1)

	_, err := l.publish(a, 1)
	l.must(err)

	callErr := l.overtakeLab(http.MethodPut, "/resize", func() error {
		_, err := l.ControllerExpandVolume(t.Context(), &proto.ControllerExpandVolumeRequest{VolumeId: a, CapacityRange: &proto.CapacityRange{RequiredBytes: 3 * gib}})

		return err
	}, func() error { return l.unpublish(a, 1) }, func() error { return l.attach(b, 1) })

	if sa, sb := l.size(a), l.size(b); callErr != nil || sa < 3*gib || sb >= 2*gib {
		t.Errorf("expand a to 3 GiB: %v; a is %.1f GiB and b is %.1f GiB", callErr, float64(sa)/float64(gib), float64(sb)/float64(gib))
	}

	l.must(l.unpublish(b, 1))
	l.must(l.remove(a))
	l.must(l.remove(b))
}

func TestLabModifyHoldsSlot(t *testing.T) {
	for _, tc := range []struct {
		name   string
		worker int
	}{{"other volume in the slot", 1}, {"volume moved to another VM", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			l := newLab(t)
			a := l.volume(labName(fmt.Sprintf("mod-a%d", tc.worker)))
			l.cleanupVolume(a, 1, tc.worker)
			next := a

			if tc.worker == 1 {
				next = l.volume(labName("mod-b"))
				l.cleanupVolume(next, 1)
			}

			_, err := l.publish(a, 1)
			l.must(err)

			callErr := l.overtakeLab(http.MethodPost, "/config", func() error {
				_, err := l.ControllerModifyVolume(t.Context(), &proto.ControllerModifyVolumeRequest{VolumeId: a, MutableParameters: map[string]string{"diskIOPS": "100"}})

				return err
			}, func() error { return l.unpublish(a, 1) }, func() error { return l.attach(next, tc.worker) })

			if stale, live := l.slots(101, a), l.slots(100+tc.worker, next); callErr != nil || len(stale) != 0 || len(live) != 1 {
				t.Errorf("modify: %v; the detached volume is on %v of VM 101, the attached one on %v of VM %d", callErr, stale, live, 100+tc.worker)
			}

			l.must(l.unpublish(next, tc.worker))
			l.must(l.unpublish(a, 1))
			l.must(l.remove(a))

			if next != a {
				l.must(l.remove(next))
			}
		})
	}
}

// TestLabStorageUnknown needs LAB_STATS, a command that takes "stop" or "start" for pvestatd.
func TestLabStorageUnknown(t *testing.T) {
	l := newLab(t)

	stats := os.Getenv("LAB_STATS")
	if stats == "" {
		t.Skip("LAB_STATS stops and starts pvestatd")
	}

	run := func(verb string) { l.must(exec.CommandContext(context.Background(), stats, verb).Run()) }
	a := l.volume(labName("stat-a"))
	l.cleanupVolume(a, 1, 2)

	_, err := l.publish(a, 1)
	l.must(err)

	storage := func() string {
		var rs []struct{ Storage, Status string }

		l.get("/cluster/resources?type=storage", &rs)

		for _, r := range rs {
			if r.Storage == "san" {
				return r.Status
			}
		}

		return "missing"
	}

	run("stop")
	defer run("start")

	start := time.Now()
	for storage() == "available" && time.Since(start) < 7*time.Minute {
		time.Sleep(2 * time.Second)
	}

	st := storage()
	t.Logf("the storage is %q %s after pvestatd stopped", st, time.Since(start).Round(time.Second))

	if st == "available" {
		t.Fatal("storage never left available after stopping pvestatd")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	_, err = l.ControllerUnpublishVolume(ctx, &proto.ControllerUnpublishVolumeRequest{VolumeId: a, NodeId: labNode(1)})
	t.Logf("detach from VM 101: %v; it is still on %v", err, l.slots(101, a))

	if status.Code(err) != codes.Unavailable {
		t.Errorf("detach with storage unknown: %v, want Unavailable", err)
	}

	run("start")

	for end := time.Now().Add(2 * time.Minute); storage() != "available"; time.Sleep(time.Second) {
		if time.Now().After(end) {
			t.Fatalf("storage stayed %q after restarting pvestatd", storage())
		}
	}

	if err == nil {
		_, err := l.publish(a, 2)
		one, two := l.slots(101, a), l.slots(102, a)

		if len(one)+len(two) != 1 {
			t.Errorf("attach to VM 102: %v; the volume is on %v of VM 101 and %v of VM 102", err, one, two)
		}

		if d := os.Getenv("LAB_PAUSE"); d != "" {
			t.Log("paused for a look at the guests")

			pause, _ := time.ParseDuration(d) //nolint:errcheck
			time.Sleep(pause)
		}

		l.must(l.unpublish(a, 2))
	}

	// Each pveproxy worker caches the statistics for two seconds, so the next reply can still
	// say "unknown". The sidecar repeats the call then.
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		err := l.unpublish(a, 1)
		if status.Code(err) == codes.Unavailable && time.Now().Before(end) {
			t.Logf("repeat the detach: %v", err)

			continue
		}

		l.must(err)

		break
	}

	l.must(l.remove(a))
}

// TestLabCost measures the same calls as TestCost, on a real Proxmox VE.
func TestLabCost(t *testing.T) {
	l := newLab(t)
	took := map[string][]time.Duration{}
	timed := func(name string, fn func() error) {
		start := time.Now()

		l.must(fn())

		took[name] = append(took[name], time.Since(start))
	}

	for i := range envInt("LAB_ROUNDS", 5) {
		var a string

		timed("1 create", func() error {
			a = l.volume(labName(fmt.Sprintf("cost-%d", i)))

			return nil
		})
		timed("2 publish", func() error { return l.attach(a, 1) })
		timed("3 expand", func() error {
			_, err := l.ControllerExpandVolume(t.Context(), &proto.ControllerExpandVolumeRequest{VolumeId: a, CapacityRange: &proto.CapacityRange{RequiredBytes: 2 * gib}})

			return err
		})
		timed("4 unpublish", func() error { return l.unpublish(a, 1) })
		timed("5 delete", func() error { return l.remove(a) })
	}

	for _, name := range sortedKeys(took) {
		d := took[name]
		slices.Sort(d)
		t.Logf("%-12s median %8s  min %8s  max %8s", name, d[len(d)/2].Round(time.Millisecond), d[0].Round(time.Millisecond), d[len(d)-1].Round(time.Millisecond))
	}
}
