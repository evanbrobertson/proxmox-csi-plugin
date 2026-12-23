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
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	proto "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const kubeconfig = `apiVersion: v1
kind: Config
clusters: [{name: sim, cluster: {server: "%s"}}]
contexts: [{name: sim, context: {cluster: sim, user: sim}}]
users: [{name: sim, user: {}}]
current-context: sim
`

// startController builds and starts a controller binary against w over real sockets.
// SIM_CONTROLLER names another binary to test: any program with the same flags will do.
func startController(t *testing.T, w *World) (cl proto.ControllerClient, metrics func() map[string]float64) {
	t.Helper()

	pve := httptest.NewServer(w)
	t.Cleanup(pve.Close)

	return startControllerAt(t, pve.URL, "sim@pam!csi", "none")
}

// emptyKubernetes is an API server that has no objects.
func emptyKubernetes(t *testing.T) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`) //nolint:errcheck
	}))
	t.Cleanup(srv.Close)

	return srv.URL
}

func startControllerAt(t *testing.T, url, tokenID, secret string) (cl proto.ControllerClient, metrics func() map[string]float64) {
	t.Helper()

	dir := t.TempDir()

	bin := os.Getenv("SIM_CONTROLLER")
	if bin == "" {
		bin = filepath.Join(dir, "controller")
		if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "../../cmd/controller").CombinedOutput(); err != nil {
			t.Fatalf("build: %v\n%s", err, out)
		}
	}

	files := map[string]string{
		"kube.yaml":  fmt.Sprintf(kubeconfig, emptyKubernetes(t)),
		"cloud.yaml": fmt.Sprintf("clusters:\n  - url: %s/api2/json\n    region: %s\n    token_id: %s\n    token_secret: %s\n", url, region, tokenID, secret),
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx
	if err != nil {
		t.Fatal(err)
	}

	addr := l.Addr().String()
	_ = l.Close() //nolint:errcheck

	sock := filepath.Join(dir, "csi.sock")

	// Use a dedicated cancelable context rather than t.Context() so t.Cleanup handlers
	// registered later (such as lab volume cleanup) run while the controller is still alive.
	cmdCtx, stopCmd := context.WithCancel(context.Background())
	cmd := exec.CommandContext(cmdCtx, bin, "-csi-address=unix://"+sock, "-cloud-config="+filepath.Join(dir, "cloud.yaml"),
		"-kubeconfig="+filepath.Join(dir, "kube.yaml"), "-metrics-address="+addr)

	var output bytes.Buffer

	cmd.Stdout, cmd.Stderr = &output, &output

	if err := cmd.Start(); err != nil {
		stopCmd()
		t.Fatal(err)
	}

	ended := make(chan struct{})

	go func() {
		defer close(ended)

		_ = cmd.Wait() //nolint:errcheck
	}()

	t.Cleanup(func() {
		stopCmd()
		<-ended
	})

	// Calls wait for the socket, so a controller that cannot start would look like a slow one.
	for {
		if _, err := os.Stat(sock); err == nil {
			break
		}

		select {
		case <-ended:
			t.Fatalf("the controller ended at start:\n%s", output.String())
		case <-time.After(50 * time.Millisecond):
		}
	}

	conn, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = conn.Close() }) //nolint:errcheck

	return proto.NewControllerClient(conn), func() map[string]float64 { return scrape(t, "http://"+addr+"/metrics") }
}

func scrape(t *testing.T, url string) map[string]float64 {
	t.Helper()

	res, err := http.Get(url) //nolint:noctx
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close() //nolint:errcheck

	out := map[string]float64{}

	for sc := bufio.NewScanner(res.Body); sc.Scan(); {
		if name, value, ok := strings.Cut(sc.Text(), " "); ok {
			if f, err := strconv.ParseFloat(value, 64); err == nil {
				out[name] = f
			}
		}
	}

	return out
}

// TestBinary runs whole volume lives through the real binary, several at a time, and
// checks that memory and goroutines level off.
func TestBinary(t *testing.T) {
	if testing.Short() {
		t.Skip("builds and runs the controller")
	}

	w := cluster()
	cl, metrics := startController(t, w)

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	life := func(worker, i int) error {
		name := fmt.Sprintf("pvc-%d-%d", worker, i)
		node := fmt.Sprintf("worker-%d/%d", 1+worker%3, 101+worker%3)

		vol, err := cl.CreateVolume(ctx, createReq(name, "san", "", gib))
		if err != nil {
			return fmt.Errorf("create: %w", err)
		}

		id := vol.GetVolume().GetVolumeId()

		if _, err := cl.ControllerPublishVolume(ctx, &proto.ControllerPublishVolumeRequest{
			VolumeId: id, NodeId: node, VolumeCapability: capability(), VolumeContext: vol.GetVolume().GetVolumeContext(),
		}); err != nil {
			return fmt.Errorf("publish: %w", err)
		}

		if got := w.DiskSlots(101+worker%3, "san:vm-9999-"+name); len(got) != 1 {
			return fmt.Errorf("published, but on slots %v", got)
		}

		if _, err := cl.ControllerExpandVolume(ctx, &proto.ControllerExpandVolumeRequest{VolumeId: id, CapacityRange: &proto.CapacityRange{RequiredBytes: 2 * gib}}); err != nil {
			return fmt.Errorf("expand: %w", err)
		}

		if _, err := cl.ControllerUnpublishVolume(ctx, &proto.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: node}); err != nil {
			return fmt.Errorf("unpublish: %w", err)
		}

		if _, err := cl.DeleteVolume(ctx, &proto.DeleteVolumeRequest{VolumeId: id}); err != nil {
			return fmt.Errorf("delete: %w", err)
		}

		return nil
	}

	soak := func(round, lives int) map[string]float64 {
		var wg sync.WaitGroup

		for worker := range 12 {
			wg.Go(func() {
				for i := range lives {
					if err := life(worker, round*lives+i); err != nil {
						t.Error(err)

						return
					}
				}
			})
		}

		wg.Wait()

		w.mu.Lock()
		clear(w.Tasks) // the model keeps every task; keep its lookups cheap
		w.mu.Unlock()

		return metrics()
	}

	// The controller's Kubernetes client allows 5 requests per second by default and every
	// publish makes one, so this many lives take about 25 seconds.
	lives := envInt("SIM_LIVES", 3)
	start := time.Now()
	warm := soak(0, lives)

	var last map[string]float64
	for round := range 3 {
		last = soak(round+1, lives)
	}

	const mib = 1 << 20

	t.Logf("%d volume lives in %s", 12*lives*4, time.Since(start).Round(time.Millisecond))
	t.Logf("CPU %.2f ms and %.0f KiB allocated per volume life",
		1000*(last["process_cpu_seconds_total"]-warm["process_cpu_seconds_total"])/float64(12*lives*3),
		(last["go_memstats_alloc_bytes_total"]-warm["go_memstats_alloc_bytes_total"])/float64(12*lives*3)/1024)
	t.Logf("goroutines %v -> %v, resident %.1f -> %.1f MiB, heap %.1f -> %.1f MiB, open files %v -> %v",
		warm["go_goroutines"], last["go_goroutines"],
		warm["process_resident_memory_bytes"]/mib, last["process_resident_memory_bytes"]/mib,
		warm["go_memstats_heap_inuse_bytes"]/mib, last["go_memstats_heap_inuse_bytes"]/mib,
		warm["process_open_fds"], last["process_open_fds"])

	if last["go_goroutines"] > warm["go_goroutines"]+20 {
		t.Error("goroutines keep growing")
	}

	if last["process_resident_memory_bytes"] > 1.5*warm["process_resident_memory_bytes"] {
		t.Error("memory keeps growing")
	}

	for name, st := range w.Storages {
		if n := len(st.vols(sharedNode)); n > 0 {
			t.Errorf("%d volumes left on %s", n, name)
		}
	}
}
