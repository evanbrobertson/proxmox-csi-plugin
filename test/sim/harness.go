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
	"cmp"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"resty.dev/v3"

	proxmoxrest "github.com/sergelogvinov/go-proxmox-rest"
	"github.com/sergelogvinov/proxmox-csi-plugin/pkg/csi"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
)

const (
	region = "region-1"
	// SidecarTimeout is the chart's default --timeout of every CSI sidecar.
	SidecarTimeout = 3 * time.Minute
	// stallTimeout is how long an operation may make no progress before the run fails.
	stallTimeout = time.Hour
)

// errLost is a connection that dropped after the request was sent.
var errLost = errors.New("sim: connection reset by peer")

type opKey struct{}

// Op is one CSI call in flight.
type Op struct {
	ID     int
	Name   string
	Done   bool
	Err    error
	Calls  int
	Bytes  int
	Start  time.Time
	End    time.Time
	cancel context.CancelFunc
}

// call is one Proxmox API request, parked until the scheduler releases it.
type call struct {
	op           *Op
	seq          int
	method, path string
	req          *http.Request
	reply        chan reply
	gone         bool
}

type reply struct {
	res *http.Response
	err error
	// wait is the task that the request itself waits for, for at most delay.
	wait  string
	delay time.Duration
}

func (c *call) String() string {
	return fmt.Sprintf("op%d %s %s", c.op.ID, c.method, strings.TrimPrefix(c.path, "/api2/json"))
}

// Faults are per-request probabilities, applied by the scheduler.
type Faults struct {
	Error      float64 // answered 500, not executed
	Lost       float64 // executed, but the reply never arrives
	MaxLatency time.Duration
}

// Sim runs the controller in a synctest bubble. All concurrency goes through
// Step, so a run is a function of the seed alone.
type Sim struct {
	T   testing.TB
	W   *World
	Svc *csi.ControllerService
	// Resizer serves expand and modify. It is Svc, unless SplitPods is called.
	Resizer *csi.ControllerService
	Rand    *rand.Rand
	Faults  Faults
	// Check runs after every request that was served.
	Check func()

	mu    sync.Mutex
	queue []*call
	wake  chan struct{}
	ops   []*Op
	trace []string

	otherPod *csi.ControllerService
}

// SplitPods moves expand and modify to a second controller process, which shares no locks with
// the first one. That is what happens with two replicas: each sidecar elects its own leader.
func (s *Sim) SplitPods() {
	s.Resizer = s.otherPod
}

// NewService builds a controller whose Proxmox client calls rt. It must be called
// outside the bubble: the controller's capacity cache starts a goroutine that never ends.
func NewService(tb testing.TB, w *World, rt http.RoundTripper) *csi.ControllerService {
	tb.Helper()

	cfg := filepath.Join(tb.TempDir(), "config.yaml")
	body := fmt.Sprintf("clusters:\n  - url: https://pve.invalid/api2/json\n    region: %s\n    token_id: sim@pam!csi\n    token_secret: none\n", region)

	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		tb.Fatal(err)
	}

	kube := fake.NewClientset()

	for _, id := range sortedKeys(w.VMs) {
		vm := w.VMs[id]
		node := &corev1.Node{Name: vm.Name}
		node.Spec.ProviderID = fmt.Sprintf("proxmox://%s/%d", region, id)

		if err := kube.Tracker().Add(node); err != nil {
			tb.Fatal(err)
		}
	}

	for _, obj := range w.Kube {
		if err := kube.Tracker().Add(obj); err != nil {
			tb.Fatal(err)
		}
	}

	svc, err := csi.NewControllerService(kube, cfg)
	if err != nil {
		tb.Fatal(err)
	}

	// Equal bounds remove the retry jitter, which is seeded outside our control.
	cl, err := proxmoxrest.New(proxmoxrest.ClientConfig{},
		proxmoxrest.WithURL("https://pve.invalid/api2/json"),
		proxmoxrest.WithTokenAuth("sim@pam!csi", "none"),
		proxmoxrest.WithRetryWaitTime(time.Second),
		proxmoxrest.WithRetryMaxWaitTime(time.Second),
	)
	if err != nil {
		tb.Fatal(err)
	}

	// go-proxmox-rest has no option for a custom transport.
	field := reflect.ValueOf(cl).Elem().FieldByName("rc")
	if !field.IsValid() {
		tb.Fatal("sim: go-proxmox-rest Client no longer has unexported field rc")
	}

	(*(**resty.Client)(unsafe.Pointer(field.UnsafeAddr()))).SetTransport(rt)

	svc.ProxmoxPool().Set(region, cl)

	return svc
}

// Run executes body in a bubble against world w.
func Run(t *testing.T, seed uint64, w *World, body func(s *Sim)) *Sim {
	t.Helper()

	s := &Sim{T: t, W: w, Rand: rand.New(rand.NewPCG(seed, 0))}
	s.Svc, s.otherPod = NewService(t, w, s), NewService(t, w, s)
	s.Resizer = s.Svc

	synctest.Test(t, func(t *testing.T) {
		s.T = t
		s.wake = make(chan struct{}, 1)

		defer func() {
			// Let every call still in flight end, so the bubble can close.
			for _, op := range s.ops {
				op.cancel()
			}

			for _, op := range s.ops {
				for !s.ended(op) {
					time.Sleep(time.Second)
					synctest.Wait()
				}
			}
		}()

		body(s)
	})

	return s
}

// RoundTrip implements http.RoundTripper: it parks the request.
func (s *Sim) RoundTrip(req *http.Request) (*http.Response, error) {
	op, _ := req.Context().Value(opKey{}).(*Op)
	if op == nil {
		return nil, fmt.Errorf("sim: request outside an operation: %s", req.URL)
	}

	r := s.park(op, req, req.Method, req.URL.Path)
	if r.wait == "" {
		return r.res, r.err
	}

	// Proxmox holds the reply until the task ends. The end is served like a request,
	// so that its order stays a function of the seed.
	select {
	case <-time.After(min(r.delay, s.W.untilEnd(r.wait))):
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}

	r = s.park(op, req, methodWait, r.wait)

	return r.res, r.err
}

// methodWait marks the end of a held reply; its path is the task.
const methodWait = "WAIT"

// Go starts a CSI call with the sidecar's timeout.
func (s *Sim) Go(name string, fn func(ctx context.Context) error) *Op {
	op := &Op{ID: len(s.ops) + 1, Name: name, Start: time.Now()}
	ctx, cancel := context.WithTimeout(context.WithValue(context.Background(), opKey{}, op), SidecarTimeout)
	op.cancel = cancel
	s.ops = append(s.ops, op)
	s.logf("op%d start %s", op.ID, name)

	go func() {
		defer cancel()

		err := fn(ctx)

		s.mu.Lock()
		op.Err, op.End, op.Done = err, time.Now(), true
		s.mu.Unlock()
		s.signal()
	}()

	synctest.Wait()

	return op
}

// Do runs one CSI call to its end, with every other call left parked.
func (s *Sim) Do(name string, fn func(ctx context.Context) error) error {
	op := s.Go(name, fn)
	s.Finish(op)

	return op.Err
}

// Finish serves only op's requests until op ends.
func (s *Sim) Finish(op *Op) {
	for !s.ended(op) {
		s.step(func(c *call) bool { return c.op == op })
	}

	s.logf("op%d end err=%v", op.ID, op.Err)
}

// StopBefore serves op's requests until its next one matches, and leaves that one parked.
func (s *Sim) StopBefore(op *Op, method, suffix string) {
	for !s.ended(op) {
		synctest.Wait()

		for _, c := range s.pending() {
			if c.op == op && c.method == method && strings.HasSuffix(c.path, suffix) {
				return
			}
		}

		s.step(func(c *call) bool { return c.op == op })
	}

	s.T.Fatalf("sim: op%d %s ended (err=%v) before %s ...%s", op.ID, op.Name, op.Err, method, suffix)
}

// ServeOthers serves op's requests until only those with the suffix are left.
func (s *Sim) ServeOthers(op *Op, suffix string) {
	other := func(c *call) bool { return c.op == op && !strings.HasSuffix(c.path, suffix) }

	for synctest.Wait(); slices.ContainsFunc(s.pending(), other); synctest.Wait() {
		s.step(other)
	}
}

// Step serves one parked request, chosen by the seed, or lets time pass.
func (s *Sim) Step() {
	s.step(func(*call) bool { return true })
}

// epoch is the start of every bubble's clock.
var epoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// Trace returns the last events of the run.
func (s *Sim) Trace() string {
	return strings.Join(s.trace[max(0, len(s.trace)-60):], "\n")
}

// Hash identifies a run by its trace: the order, time, path and status of every request and
// every fault. It does not cover parameters and bodies.
func (s *Sim) Hash() uint64 {
	h := fnv.New64a()
	_, _ = io.WriteString(h, strings.Join(s.trace, "\n")) //nolint:errcheck

	return h.Sum64()
}

func (s *Sim) park(op *Op, req *http.Request, method, path string) reply {
	s.mu.Lock()
	op.Calls++
	c := &call{op: op, seq: op.Calls, method: method, path: path, req: req, reply: make(chan reply, 1)}
	s.queue = append(s.queue, c)
	s.mu.Unlock()
	s.signal()

	select {
	case r := <-c.reply:
		return r
	case <-req.Context().Done():
		s.mu.Lock()
		c.gone = true
		s.mu.Unlock()

		return reply{err: req.Context().Err()}
	}
}

func (s *Sim) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// ended takes the lock because an op can end on a timer, with no request to order it.
func (s *Sim) ended(op *Op) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return op.Done
}

func (s *Sim) pending() []*call {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Arrival order depends on the Go scheduler; this order does not.
	slices.SortFunc(s.queue, func(a, b *call) int {
		return cmp.Or(cmp.Compare(a.op.ID, b.op.ID), cmp.Compare(a.path, b.path), cmp.Compare(a.seq, b.seq))
	})

	// A caller that gave up: its request reached Proxmox or it did not.
	s.queue = slices.DeleteFunc(s.queue, func(c *call) bool {
		if c.gone && c.method != methodWait && s.Rand.IntN(2) == 0 {
			s.logf("late %s", c)
			s.W.Handle(c.method, c.path, c.req.URL.Query())
		}

		return c.gone
	})

	return slices.Clone(s.queue)
}

func (s *Sim) step(eligible func(*call) bool) {
	synctest.Wait()

	if s.Faults.MaxLatency > 0 {
		time.Sleep(time.Duration(s.Rand.Int64N(int64(s.Faults.MaxLatency))))
		synctest.Wait()
	}

	calls := slices.DeleteFunc(s.pending(), func(c *call) bool { return !eligible(c) })
	if len(calls) == 0 {
		s.idle()

		return
	}

	c := calls[s.Rand.IntN(len(calls))]

	s.mu.Lock()
	s.queue = slices.DeleteFunc(s.queue, func(o *call) bool { return o == c })
	s.mu.Unlock()

	c.reply <- s.serve(c)

	synctest.Wait()

	if s.Check != nil {
		s.Check()
	}
}

// idle lets the fake clock run until something happens.
func (s *Sim) idle() {
	// Drop wake-ups that were already handled.
	select {
	case <-s.wake:
		return
	default:
	}

	select {
	case <-s.wake:
	case <-time.After(stallTimeout):
		s.T.Fatalf("sim: no progress for %s\n%s", stallTimeout, s.Trace())
	}
}

func (s *Sim) serve(c *call) reply {
	if c.method == methodWait {
		code, body := s.W.waited(c.path)
		s.logf("%s -> %d", c, code)

		return s.respond(c, code, body)
	}

	p := s.Rand.Float64()

	if p < s.Faults.Error {
		s.logf("%s -> injected 500", c)

		return s.respond(c, http.StatusInternalServerError, []byte(`{"data":null,"message":"got timeout"}`))
	}

	code, body := s.W.Handle(c.method, c.path, c.req.URL.Query())

	if p < s.Faults.Error+s.Faults.Lost {
		s.logf("%s -> %d, reply lost", c, code)

		return reply{err: errLost}
	}

	s.logf("%s -> %d", c, code)

	r := s.respond(c, code, body)
	r.wait, r.delay = heldTask(c.req.URL.Query(), body)

	return r
}

func (s *Sim) respond(c *call, code int, body []byte) reply {
	c.op.Bytes += len(body)

	return reply{res: &http.Response{
		StatusCode: code, Status: fmt.Sprintf("%d", code), Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: http.Header{"Content-Type": {"application/json"}},
		Body:   io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: c.req,
	}}
}

func (s *Sim) logf(format string, a ...any) {
	s.trace = append(s.trace, fmt.Sprintf("%10s ", time.Since(epoch).Round(time.Millisecond))+fmt.Sprintf(format, a...))
}

func (s *Sim) lastServed() string {
	return s.trace[len(s.trace)-1]
}
