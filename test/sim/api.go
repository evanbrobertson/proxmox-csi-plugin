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
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// contentImages is the content type of VM disks.
const contentImages = "images"

// Names of fields, kinds and path segments in the Proxmox API.
const (
	keyContent = "content"
	keyKey     = "key"
	keyName    = "name"
	keyNode    = "node"
	keyStatus  = "status"
	keyStorage = "storage"
	keyType    = "type"
)

// statusUnknown is the status of anything that Proxmox has no statistics of.
const statusUnknown = "unknown"

type apiError struct {
	code int
	msg  string
}

func (e *apiError) Error() string { return e.msg }

func fail(code int, format string, a ...any) *apiError {
	return &apiError{code: code, msg: fmt.Sprintf(format, a...)}
}

// Handle serves one API request and returns its status code and body.
func (w *World) Handle(method, path string, q url.Values) (int, []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.settle()

	data, err := w.route(method, strings.Split(strings.Trim(strings.TrimPrefix(path, "/api2/json"), "/"), "/"), q)
	if err != nil {
		body, _ := json.Marshal(map[string]any{"data": nil, "message": err.msg}) //nolint:errcheck,errchkjson

		return err.code, body
	}

	body, _ := json.Marshal(map[string]any{"data": data}) //nolint:errcheck,errchkjson

	return http.StatusOK, body
}

// ServeHTTP serves the same model over a real socket, for black-box tests of a built binary.
func (w *World) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)

		return
	}

	code, body := w.Handle(r.Method, r.URL.Path, r.Form)

	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(code)
	_, _ = rw.Write(body) //nolint:errcheck
}

func (w *World) route(method string, p []string, q url.Values) (any, *apiError) {
	switch {
	case p[0] == keyStorage && method == http.MethodGet:
		return w.listStorages(), nil
	case p[0] == "cluster" && len(p) >= 2:
		return w.routeCluster(method, p[1:], q)
	case p[0] == "nodes" && len(p) >= 3:
		if !slices.Contains(w.Nodes, p[1]) {
			return nil, fail(http.StatusInternalServerError, "hostname lookup '%s' failed", p[1])
		}

		if w.Offline[p[1]] {
			return nil, fail(595, "No route to host")
		}

		switch p[2] {
		case keyStorage:
			return w.routeStorage(method, p[1], p[3:], q)
		case "qemu":
			return w.routeQemu(method, p[1], p[3:], q)
		case "tasks":
			return w.routeTasks(p[1], p[3:], q)
		case "replication":
			return w.listJobs(q.Get("guest")), nil
		}
	}

	return nil, fail(http.StatusNotImplemented, "Method '%s /%s' not implemented", method, strings.Join(p, "/"))
}

func (w *World) routeCluster(method string, p []string, q url.Values) (any, *apiError) {
	switch p[0] {
	case "resources":
		return w.resources(q.Get(keyType)), nil
	case "nextid":
		id, _ := strconv.Atoi(q.Get("vmid")) //nolint:errcheck
		if _, used := w.VMs[id]; used {
			return nil, fail(http.StatusBadRequest, "VM %d already exists", id)
		}

		return id, nil
	case "replication":
		if method == http.MethodPost {
			id := q.Get("id")
			if w.Jobs[id] != nil {
				return nil, fail(http.StatusInternalServerError, "replication job '%s' already exists", id)
			}

			guest, _ := strconv.Atoi(strings.Split(id, "-")[0]) //nolint:errcheck
			w.Jobs[id] = &Job{ID: id, Target: q.Get("target"), Guest: guest}

			return nil, nil
		}

		if method == http.MethodDelete && len(p) == 2 {
			delete(w.Jobs, p[1])

			return nil, nil
		}
	}

	return nil, fail(http.StatusNotImplemented, "not implemented")
}

func (w *World) listStorages() []map[string]any {
	out := make([]map[string]any, 0, len(w.Storages))

	for _, id := range sortedKeys(w.Storages) {
		st := w.Storages[id]
		e := map[string]any{keyStorage: id, keyType: st.Type, keyContent: contentImages}

		if st.Shared {
			e["shared"] = 1
		}

		if len(st.Nodes) > 0 {
			e["nodes"] = strings.Join(st.Nodes, ",")
		}

		out = append(out, e)
	}

	return out
}

func (w *World) resources(kind string) []map[string]any {
	out := []map[string]any{}

	if kind == "" || kind == keyNode {
		for _, n := range w.Nodes {
			state := "online"
			if w.Offline[n] {
				state = "offline"
			} else if w.NodeNoStats[n] {
				state = statusUnknown
			}

			out = append(out, map[string]any{"id": "node/" + n, keyType: keyNode, keyNode: n, keyStatus: state})
		}
	}

	if kind == "" || kind == "vm" {
		for _, id := range sortedKeys(w.VMs) {
			vm := w.VMs[id]

			// PVE::API2Tools::extract_vm_stats takes the name and the status from the
			// statistics of pvestatd, not from the config.
			e := map[string]any{"id": fmt.Sprintf("qemu/%d", id), keyType: "qemu", "vmid": id, keyNode: vm.Node, keyStatus: statusUnknown}
			if !vm.NoStats {
				e[keyName], e[keyStatus] = vm.Name, vm.Status
			}

			out = append(out, e)
		}
	}

	if kind == "" || kind == keyStorage {
		for _, n := range w.Nodes {
			for _, id := range sortedKeys(w.Storages) {
				st := w.Storages[id]
				if !st.onNode(n) {
					continue
				}

				status := "available"
				if st.NoStats[n] {
					status = statusUnknown
				}

				shared := 0
				if st.Shared {
					shared = 1
				}

				out = append(out, map[string]any{
					"id": "storage/" + n + "/" + id, keyType: keyStorage, keyStorage: id, keyNode: n,
					"plugintype": st.Type, "shared": shared, keyStatus: status, keyContent: contentImages,
				})
			}
		}
	}

	return out
}

func (w *World) routeStorage(method, node string, p []string, q url.Values) (any, *apiError) {
	if len(p) < 2 {
		return nil, fail(http.StatusNotImplemented, "not implemented")
	}

	st := w.Storages[p[0]]
	if st == nil {
		return nil, fail(http.StatusInternalServerError, "storage '%s' does not exist", p[0])
	}

	if !st.onNode(node) {
		return nil, fail(http.StatusInternalServerError, "storage '%s' is not available on node '%s'", p[0], node)
	}

	if p[1] == keyStatus && st.Inactive[node] {
		return map[string]any{keyType: st.Type, "active": 0, "enabled": 1, "avail": 0, "total": 0, "used": 0}, nil
	}

	if p[1] == keyStatus {
		return map[string]any{keyType: st.Type, "active": 1, "enabled": 1, "avail": st.Avail, "total": st.Avail, "used": 0}, nil
	}

	vols := st.vols(node)

	if len(p) == 2 && method == http.MethodGet && st.Broken[node] {
		return nil, fail(http.StatusInternalServerError, "command '/sbin/lvs' failed: got timeout")
	}

	if len(p) == 2 && method == http.MethodGet && st.Inactive[node] {
		return []any{}, nil
	}

	if len(p) == 2 && method == http.MethodGet {
		out := make([]map[string]any, 0, len(vols))
		for _, name := range sortedKeys(vols) {
			out = append(out, map[string]any{"volid": st.ID + ":" + name, "format": "raw", "size": vols[name].Size, keyContent: contentImages})
		}

		return out, nil
	}

	if len(p) == 2 && method == http.MethodPost {
		name := q.Get("filename")
		if strings.Contains(name, ".") {
			name = q.Get("vmid") + "/" + name
		}

		if vols[name] != nil {
			return nil, fail(http.StatusInternalServerError, "disk image '%s' already exists", name)
		}

		kib, err := strconv.ParseInt(q.Get("size"), 10, 64)
		if err != nil {
			return nil, fail(http.StatusBadRequest, "size: invalid format")
		}

		vols[name] = &Vol{Name: name, Size: kib * 1024}

		return st.ID + ":" + name, nil
	}

	return w.routeVolume(method, node, st, strings.Join(p[2:], "/"), q)
}

func (w *World) routeVolume(method, node string, st *Storage, name string, q url.Values) (any, *apiError) {
	vols := st.vols(node)

	switch method {
	case http.MethodDelete:
		return w.fork(node, "imgdel", w.DeleteTime, func() error {
			if vols[name] == nil {
				return fmt.Errorf("can't remove '%s': no such volume", name)
			}

			delete(vols, name)

			return nil
		}), nil

	case http.MethodPost:
		target, targetNode := q.Get("target"), q.Get("target_node")
		if targetNode == "" {
			targetNode = node
		}

		// The import side allocates the target at full size before any data is copied.
		src, dst := vols[name], st.vols(targetNode)

		switch {
		case src == nil:
			return w.fork(node, "imgcopy", 0, func() error { return fmt.Errorf("volume '%s' does not exist", name) }), nil
		case st.Shared:
			return w.fork(node, "imgcopy", 0, func() error { return nil }), nil
		case dst[target] != nil:
			return w.fork(node, "imgcopy", 0, func() error { return fmt.Errorf("volume '%s' already exists", target) }), nil
		}

		v := &Vol{Name: target, Size: src.Size, Partial: true}
		dst[target] = v

		return w.fork(node, "imgcopy", w.CopyTime, func() error {
			v.Partial = false

			return nil
		}), nil
	}

	return nil, fail(http.StatusNotImplemented, "not implemented")
}

func (w *World) routeTasks(node string, p []string, q url.Values) (any, *apiError) {
	if len(p) == 0 {
		return w.runningTasks(node, q), nil
	}

	t := w.Tasks[p[0]]
	if t == nil || t.Node != node {
		return nil, fail(http.StatusInternalServerError, "no such task")
	}

	out := map[string]any{"upid": t.UPID, keyNode: t.Node, keyStatus: statusRunning}
	if t.done {
		out[keyStatus], out["exitstatus"] = "stopped", t.Exit
	}

	return out, nil
}

// runningTasks lists the active tasks of a node. Ended tasks are left out, whatever is asked for.
func (w *World) runningTasks(node string, q url.Values) []map[string]any {
	out := []map[string]any{}

	for _, upid := range sortedKeys(w.Tasks) {
		t := w.Tasks[upid]
		kind, id := q.Get("typefilter"), q.Get("vmid")

		if !t.done && t.Node == node && (kind == "" || kind == t.Kind) && (id == "" || id == t.ID) {
			out = append(out, map[string]any{"upid": upid, keyNode: node, keyType: t.Kind, "id": t.ID, keyStatus: "RUNNING"})
		}
	}

	return out
}

func (w *World) listJobs(guest string) []map[string]any {
	out := []map[string]any{}

	for _, id := range sortedKeys(w.Jobs) {
		if j := w.Jobs[id]; guest == "" || strconv.Itoa(j.Guest) == guest {
			out = append(out, map[string]any{"id": j.ID, "guest": j.Guest, "target": j.Target, keyType: "local"})
		}
	}

	return out
}

func (w *World) routeQemu(method, node string, p []string, q url.Values) (any, *apiError) {
	if len(p) == 0 && method == http.MethodPost {
		id, _ := strconv.Atoi(q.Get("vmid")) //nolint:errcheck

		return w.fork(node, "qmcreate", w.ConfigTime, func() error {
			vm := w.AddVM(id, q.Get(keyName), node)
			vm.Status = "stopped"
			delete(vm.Current, "scsi0")

			return nil
		}), nil
	}

	if len(p) == 0 {
		return nil, fail(http.StatusNotImplemented, "not implemented")
	}

	id, _ := strconv.Atoi(p[0]) //nolint:errcheck

	vm := w.VMs[id]
	if vm == nil || vm.Node != node {
		return nil, fail(http.StatusInternalServerError, "Configuration file 'nodes/%s/qemu-server/%s.conf' does not exist", node, p[0])
	}

	if len(p) == 1 && method == http.MethodDelete {
		return w.fork(node, "qmdestroy", w.DeleteTime, func() error {
			delete(w.VMs, id)

			return nil
		}), nil
	}

	switch strings.Join(p[1:], "/") {
	case "status/current":
		return map[string]any{"vmid": id, keyName: vm.Name, keyStatus: vm.Status}, nil
	case "config":
		return w.config(method, vm, q)
	case "migrate":
		target := q.Get("target")
		if !slices.Contains(w.Nodes, target) {
			return nil, fail(http.StatusBadRequest, "target: no such cluster node '%s'", target)
		}

		return w.forkVM(vm, "qmigrate", w.ConfigTime, func() error {
			vm.Node = target

			return nil
		}), nil
	case "pending":
		return vm.pendingItems(), nil
	case "unlink":
		for slot := range strings.SplitSeq(q.Get("idlist"), ",") {
			if err := w.unlink(vm, slot); err != nil {
				return nil, httpError(err)
			}
		}

		return nil, nil
	case "resize":
		size, err := parseSize(q.Get("size"))
		if err != nil {
			return nil, fail(http.StatusBadRequest, "size: %v", err)
		}

		slot := q.Get("disk")

		return w.forkVM(vm, "resize", w.ResizeTime, func() error {
			if err := vm.checkDigest(q); err != nil {
				return err
			}

			return w.resize(vm, slot, size)
		}), nil
	}

	return nil, fail(http.StatusNotImplemented, "not implemented")
}

func (w *World) config(method string, vm *VM, q url.Values) (any, *apiError) {
	if method == http.MethodGet {
		view := vm.pendingView()
		if q.Get("current") == "1" {
			view = vm.Current
		}

		out := make(map[string]any, len(view))
		for k, v := range view {
			out[k] = v
		}

		out["digest"] = vm.digest()

		return out, nil
	}

	// The worker reads the config again under the config lock and checks the digest there
	// (PVE::API2::Qemu update_vm_api).
	apply := func() error {
		if err := vm.checkDigest(q); err != nil {
			return err
		}

		for slot := range strings.SplitSeq(q.Get("revert"), ",") {
			delete(vm.PendingSet, slot)
			delete(vm.PendingDel, slot)
		}

		for _, k := range sortedKeys(q) {
			if isDisk(k) {
				if err := w.setDisk(vm, k, q.Get(k)); err != nil {
					return err
				}
			}
		}

		return nil
	}

	if method == http.MethodPut {
		if err := apply(); err != nil {
			return nil, httpError(err)
		}

		return nil, nil
	}

	return w.forkVM(vm, "qmconfig", w.ConfigTime, apply), nil
}

func httpError(err error) *apiError {
	return fail(http.StatusBadRequest, "%s", strings.TrimPrefix(err.Error(), "400 "))
}

func parseSize(s string) (int64, error) {
	mib, ok := strings.CutSuffix(s, "M")
	if !ok {
		return 0, fmt.Errorf("unsupported size %q", s)
	}

	n, err := strconv.ParseInt(mib, 10, 64)

	return n << 20, err
}

func sortedKeys[K int | string, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	return keys
}

// heldTask returns the task that a request with background_delay or delay waits for.
// Proxmox polls the worker process with sleep(1), and the worker's exit interrupts the sleep.
func heldTask(q url.Values, body []byte) (upid string, delay time.Duration) {
	n, _ := strconv.Atoi(q.Get("background_delay") + q.Get("delay")) //nolint:errcheck // absent is 0

	var out struct {
		Data string `json:"data"`
	}

	if n == 0 || json.Unmarshal(body, &out) != nil || !strings.HasPrefix(out.Data, "UPID:") {
		return "", 0
	}

	return out.Data, time.Duration(n) * time.Second
}

func (w *World) untilEnd(upid string) time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.Tasks[upid].End.Sub(w.Now())
}

// waited is the reply after the wait: null, the task's error, or the task if it still runs.
func (w *World) waited(upid string) (int, []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.settle()

	t := w.Tasks[upid]

	switch {
	case !t.done:
		return http.StatusOK, fmt.Appendf(nil, `{"data":%q}`, upid)
	case t.Exit != "OK" && !strings.HasPrefix(t.Exit, "WARNINGS"):
		return http.StatusInternalServerError, fmt.Appendf(nil, `{"data":null,"message":%q}`, t.Exit)
	default:
		return http.StatusOK, []byte(`{"data":null}`)
	}
}
