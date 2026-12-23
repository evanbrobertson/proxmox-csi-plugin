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

package cluster

import (
	"crypto/sha1" //nolint:gosec // Proxmox uses SHA1
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	pxpool "github.com/sergelogvinov/go-proxmox-pool"
	proxmoxrest "github.com/sergelogvinov/go-proxmox-rest"
	"github.com/sergelogvinov/go-proxmox-rest/fakeapi"
)

var storagePath = regexp.MustCompile(`^/nodes/[^/]+/storage/[^/]+/(status|content)$`)

var guestPath = regexp.MustCompile(`^/nodes/[^/]+/qemu/(\d+)/(config|unlink|pending|resize)$`)

// PendingConfig fronts a fake Proxmox cluster with the pending-config
// semantics fakeapi does not model. The fake's own guest config is the
// current config (GET .../config?current=1). The default view
// (GET .../config) applies the pending changes recorded here on top of it,
// the way Proxmox does: pending values replace or add keys, pending
// deletions hide them.
//
// It also serves what fakeapi lacks: PUT .../unlink, as a config deletion, and
// GET .../pending. Config replies carry a digest, and a write that names an outdated one is
// refused.
type PendingConfig struct {
	mu  sync.Mutex
	vms map[int]*pendingVM
	// nameless holds the guests that /cluster/resources lists without a name.
	nameless map[int]bool
	// leftovers holds the node of guests whose node is not in the cluster any more.
	leftovers map[int]string
	// configTasks holds the guests with a config change that waits for the lock of the guest.
	configTasks map[int]bool
	// inactive makes every node lose its storages.
	inactive bool

	proxy  *httputil.ReverseProxy
	client *proxmoxrest.Client
}

type pendingVM struct {
	// values holds pending values by config key, e.g. a disk pending addition.
	values map[string]string
	// deletions holds the config keys pending deletion.
	deletions  map[string]bool
	hotplugErr bool
	hotplugs   int
	// afterRead runs once, after the next read of the default config view.
	afterRead func()
	// afterCurrentRead does the same for the current view.
	afterCurrentRead func()
}

// setPending records a pending value for key, replacing a pending deletion.
func (vm *pendingVM) setPending(key, value string) {
	vm.values[key] = value
	delete(vm.deletions, key)
}

// deletePending marks key as pending deletion, replacing a pending value.
func (vm *pendingVM) deletePending(key string) {
	vm.deletions[key] = true
	delete(vm.values, key)
}

// revert discards any pending change of key.
func (vm *pendingVM) revert(key string) {
	delete(vm.values, key)
	delete(vm.deletions, key)
}

// SetupPendingConfig starts a proxy in front of cl and points region's REST
// client in pool at it.
func SetupPendingConfig(t *testing.T, cl *fakeapi.Cluster, pool *pxpool.ProxmoxPool, region string) *PendingConfig {
	t.Helper()

	p := NewPendingConfig(t, cl)
	pool.Set(region, p.Client())

	return p
}

// NewPendingConfig starts a proxy in front of cl.
func NewPendingConfig(t *testing.T, cl *fakeapi.Cluster) *PendingConfig {
	t.Helper()

	cfg := cl.Client(t).ToRESTConfig()

	upstream, err := url.Parse(cfg.BaseURL)
	if err != nil {
		t.Fatalf("pending: parsing fake cluster url: %v", err)
	}

	p := &PendingConfig{
		vms:         map[int]*pendingVM{},
		nameless:    map[int]bool{},
		leftovers:   map[int]string{},
		configTasks: map[int]bool{},
		proxy:       httputil.NewSingleHostReverseProxy(upstream),
	}

	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)

	cfg.BaseURL = srv.URL

	p.client, err = proxmoxrest.New(cfg)
	if err != nil {
		t.Fatalf("pending: building client: %v", err)
	}

	return p
}

// Client returns a REST client talking to the proxy.
func (p *PendingConfig) Client() *proxmoxrest.Client {
	return p.client
}

// SetPending records a pending value for key (e.g. "scsi2") of guest vmid,
// as left behind by a hotplug that failed.
func (p *PendingConfig) SetPending(vmid int, key, value string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.vm(vmid).setPending(key, value)
}

// DeletePending marks key of guest vmid as pending deletion, as left behind
// by a hot-unplug that failed.
func (p *PendingConfig) DeletePending(vmid int, key string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.vm(vmid).deletePending(key)
}

// FailHotplug makes every disk hotplug (POST .../config) and hot-unplug
// (PUT .../unlink) on guest vmid fail the way Proxmox does: the change is
// recorded as pending and the request is rejected with "hotplug problem".
func (p *PendingConfig) FailHotplug(vmid int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.vm(vmid).hotplugErr = true
}

// AfterConfigRead calls change once, after the next read of the config of guest vmid has been
// answered: the current view if current is set, else the default one. It stands for a change by
// another process between the read and the write of a call.
func (p *PendingConfig) AfterConfigRead(vmid int, current bool, change func()) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if current {
		p.vm(vmid).afterCurrentRead = change
	} else {
		p.vm(vmid).afterRead = change
	}
}

// HideName lists guest vmid in /cluster/resources without its name, as Proxmox does until the
// first statistics of the guest arrive.
func (p *PendingConfig) HideName(vmid int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.nameless[vmid] = true
}

// AddLeftoverGuest lists guest vmid in /cluster/resources on a node that is not a member of
// the cluster, as Proxmox does when a node is removed and its guest configs stay behind.
func (p *PendingConfig) AddLeftoverGuest(node string, vmid int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.leftovers[vmid] = node
}

// SetConfigTask starts or ends a config change of guest vmid that shows only as a running task,
// as it does until it has the lock of the guest.
func (p *PendingConfig) SetConfigTask(vmid int, running bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.configTasks[vmid] = running
}

// DeactivateStorages makes every node lose its storages: Proxmox still answers, says that the
// storage is not active and lists no volumes.
func (p *PendingConfig) DeactivateStorages() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.inactive = true
}

// Hotplugs returns how many disk hotplugs (POST .../config with a disk key)
// guest vmid has received, failed or not.
func (p *PendingConfig) Hotplugs(vmid int) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.vm(vmid).hotplugs
}

// ServeHTTP implements http.Handler.
func (p *PendingConfig) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/cluster/resources" {
		p.resources(w, r)

		return
	}

	if taskListPath.MatchString(r.URL.Path) {
		p.tasks(w, r)

		return
	}

	if match := storagePath.FindStringSubmatch(r.URL.Path); match != nil && r.Method == http.MethodGet && p.isInactive() {
		var data any = []any{}
		if match[1] == "status" {
			data = map[string]any{"active": 0, "enabled": 1, "total": 0, "avail": 0, "used": 0}
		}

		writeJSON(w, http.StatusOK, map[string]any{"data": data})

		return
	}

	match := guestPath.FindStringSubmatch(r.URL.Path)
	if match == nil {
		p.proxy.ServeHTTP(w, r)

		return
	}

	vmid, _ := strconv.Atoi(match[1]) //nolint:errcheck // the pattern only matches digits
	endpoint := match[2]

	if digest := r.URL.Query().Get("digest"); digest != "" && digest != p.digest(r, vmid) {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"data": nil, "message": "checksum mismatch (file change by other user?)\n"})

		return
	}

	switch {
	case endpoint == "pending":
		p.pendingItems(w, r, vmid)
	case endpoint == "unlink" && r.Method == http.MethodPut:
		p.unlink(w, r, vmid)
	case endpoint == "config" && r.Method == http.MethodPut:
		p.revert(r, vmid)
		p.proxy.ServeHTTP(w, r)
	case endpoint == "config" && r.Method == http.MethodPost:
		p.revert(r, vmid)
		p.hotplug(w, r, vmid)
	case endpoint == "config" && r.Method == http.MethodGet:
		p.configView(w, r, vmid, r.URL.Query().Get("current") == "1")
	default:
		p.proxy.ServeHTTP(w, r)
	}
}

// tasks lists the config changes of SetConfigTask.
func (p *PendingConfig) tasks(w http.ResponseWriter, r *http.Request) {
	vmid, _ := strconv.Atoi(r.URL.Query().Get("vmid")) //nolint:errcheck // absent means 0

	p.mu.Lock()
	defer p.mu.Unlock()

	list := []map[string]any{}
	if p.configTasks[vmid] {
		list = append(list, map[string]any{"upid": "UPID:pve:1:1:1:qmconfig:", "type": "qmconfig", "id": strconv.Itoa(vmid), "status": "RUNNING"})
	}

	writeJSON(w, http.StatusOK, map[string]any{"data": list})
}

func (p *PendingConfig) isInactive() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.inactive
}

func (p *PendingConfig) vm(vmid int) *pendingVM {
	vm, ok := p.vms[vmid]
	if !ok {
		vm = &pendingVM{values: map[string]string{}, deletions: map[string]bool{}}
		p.vms[vmid] = vm
	}

	return vm
}

// revert discards the pending changes of the keys listed in the request's
// revert parameter, as Proxmox does.
func (p *PendingConfig) revert(r *http.Request, vmid int) {
	keys := r.URL.Query().Get("revert")
	if keys == "" {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if vm, ok := p.vms[vmid]; ok {
		for key := range strings.SplitSeq(keys, ",") {
			vm.revert(strings.TrimSpace(key))
		}
	}
}

// rejectFailingHotplug rejects a disk hotplug or hot-unplug on guest vmid
// with "hotplug problem" if FailHotplug was called for it, after letting
// recordPending record the change as pending. It reports whether it rejected
// the request.
func (p *PendingConfig) rejectFailingHotplug(w http.ResponseWriter, vmid int, recordPending func(vm *pendingVM)) bool {
	p.mu.Lock()
	vm := p.vm(vmid)
	failing := vm.hotplugErr

	if failing {
		recordPending(vm)
	}
	p.mu.Unlock()

	if failing {
		writeError(w, "hotplug problem")
	}

	return failing
}

func (p *PendingConfig) hotplug(w http.ResponseWriter, r *http.Request, vmid int) {
	query := r.URL.Query()

	p.mu.Lock()
	for key := range query {
		if isDiskKey(key) {
			p.vm(vmid).hotplugs++
		}
	}
	p.mu.Unlock()

	rejected := p.rejectFailingHotplug(w, vmid, func(vm *pendingVM) {
		for key, values := range query {
			if isDiskKey(key) && len(values) > 0 {
				vm.setPending(key, values[0])
			}
		}
	})
	if rejected {
		return
	}

	p.proxy.ServeHTTP(w, r)
}

func (p *PendingConfig) unlink(w http.ResponseWriter, r *http.Request, vmid int) {
	ids := strings.Split(r.URL.Query().Get("idlist"), ",")

	rejected := p.rejectFailingHotplug(w, vmid, func(vm *pendingVM) {
		for _, id := range ids {
			vm.deletePending(strings.TrimSpace(id))
		}
	})
	if rejected {
		return
	}

	query := url.Values{}
	query.Set("delete", strings.Join(ids, ","))

	configReq := r.Clone(r.Context())
	configReq.URL.Path = strings.TrimSuffix(r.URL.Path, "/unlink") + "/config"
	configReq.URL.RawQuery = query.Encode()

	p.proxy.ServeHTTP(w, configReq)
}

func (p *PendingConfig) resources(w http.ResponseWriter, r *http.Request) {
	forward(p, w, r, func(entries []map[string]any) any {
		p.mu.Lock()
		defer p.mu.Unlock()

		for _, entry := range entries {
			if vmid, ok := entry["vmid"].(float64); ok && p.nameless[int(vmid)] {
				delete(entry, "name")
			}
		}

		if kind := r.URL.Query().Get("type"); kind == "" || kind == "vm" {
			for vmid, node := range p.leftovers {
				entries = append(entries, map[string]any{
					"id": "qemu/" + strconv.Itoa(vmid), "type": "qemu", "vmid": vmid, "node": node, "status": "unknown",
				})
			}
		}

		return entries
	})
}

func (p *PendingConfig) configView(w http.ResponseWriter, r *http.Request, vmid int, current bool) {
	digest := p.digest(r, vmid)

	var after func()

	forward(p, w, r, func(cfg map[string]any) any {
		p.mu.Lock()
		defer p.mu.Unlock()

		vm := p.vm(vmid)
		cfg["digest"] = digest

		if current {
			after, vm.afterCurrentRead = vm.afterCurrentRead, nil

			return cfg
		}

		after, vm.afterRead = vm.afterRead, nil

		for key, value := range vm.values {
			cfg[key] = value
		}

		for key := range vm.deletions {
			delete(cfg, key)
		}

		return cfg
	})

	if after != nil {
		after()
	}
}

// digest returns the checksum of the current config of a guest and its pending changes.
func (p *PendingConfig) digest(r *http.Request, vmid int) string {
	configReq := r.Clone(r.Context())
	configReq.Method = http.MethodGet
	configReq.URL.Path = r.URL.Path[:strings.LastIndex(r.URL.Path, "/")] + "/config"
	configReq.URL.RawQuery = ""

	rec := httptest.NewRecorder()
	p.proxy.ServeHTTP(rec, configReq)

	p.mu.Lock()
	defer p.mu.Unlock()

	vm := p.vm(vmid)
	sum := sha1.New()                                                  //nolint:gosec // Proxmox uses SHA1
	_, _ = fmt.Fprint(sum, rec.Body.String(), vm.values, vm.deletions) //nolint:errcheck // a hash does not fail

	return hex.EncodeToString(sum.Sum(nil))
}

// pendingItems serves GET .../pending: one item for each key, with its current value, its
// pending value and whether it is pending deletion.
func (p *PendingConfig) pendingItems(w http.ResponseWriter, r *http.Request, vmid int) {
	configReq := r.Clone(r.Context())
	configReq.URL.Path = strings.TrimSuffix(r.URL.Path, "/pending") + "/config"

	forward(p, w, configReq, func(cfg map[string]any) any {
		p.mu.Lock()
		defer p.mu.Unlock()

		items := make([]map[string]any, 0, len(cfg))
		vm := p.vm(vmid)

		for key, value := range cfg {
			item := map[string]any{"key": key, "value": value}
			if vm.deletions[key] {
				item["delete"] = 1
			}

			if pending, ok := vm.values[key]; ok {
				item["pending"] = pending
			}

			items = append(items, item)
		}

		for key, value := range vm.values {
			if _, ok := cfg[key]; !ok {
				items = append(items, map[string]any{"key": key, "pending": value})
			}
		}

		return items
	})
}

// forward passes a request on to the fake cluster and lets change edit the data of the reply.
// An error of the fake cluster is passed back unchanged.
func forward[T any](p *PendingConfig, w http.ResponseWriter, r *http.Request, change func(data T) any) {
	rec := httptest.NewRecorder()
	p.proxy.ServeHTTP(rec, r)

	if rec.Code != http.StatusOK {
		copyResponse(w, rec)

		return
	}

	var response struct {
		Data T `json:"data"`
	}

	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"data": change(response.Data)})
}

func isDiskKey(key string) bool {
	for _, prefix := range []string{"scsi", "virtio", "sata", "ide"} {
		if index, ok := strings.CutPrefix(key, prefix); ok {
			if _, err := strconv.Atoi(index); err == nil {
				return true
			}
		}
	}

	return false
}

func copyResponse(w http.ResponseWriter, rec *httptest.ResponseRecorder) {
	maps.Copy(w.Header(), rec.Header())

	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes()) //nolint:errcheck // test proxy
}

func writeError(w http.ResponseWriter, message string) {
	writeJSON(w, http.StatusBadRequest, map[string]any{"data": nil, "message": message})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body) //nolint:errcheck // test proxy
}
