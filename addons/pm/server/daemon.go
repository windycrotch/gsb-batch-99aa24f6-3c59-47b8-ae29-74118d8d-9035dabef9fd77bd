package server

import (
	"context"
	"fmt"
	"log"
	"maps"
	"net/http"
	"runtime/pprof"
	"slices"
	"sync"
	"time"

	"fastcat.org/go/gdev/addons/pm/api"
	"fastcat.org/go/gdev/addons/pm/internal"
	"fastcat.org/go/gdev/lib/sys"
)

// shutdownBudget bounds the whole daemon shutdown: every child is stopped in
// parallel and each stop is additionally bounded by the child kill delay.
// The acceptance contract requires shutdown to complete within 10s.
const shutdownBudget = 9 * time.Second

type daemon struct {
	mu          sync.Mutex
	children    map[string]*child
	onTerminate context.CancelFunc
	tasks       []Task
	isolator    sys.Isolator

	// closing is set atomically (under mu) as soon as Terminate starts. New
	// start/add requests are rejected while it is true so no new child can be
	// created during shutdown.
	closing bool

	// termOnce/termDone make Terminate idempotent and let concurrent callers
	// (the /terminate handler and HTTP.Run's own shutdown path) wait for the
	// same drain. termDone is closed only after the drain has completed.
	termOnce sync.Once
	termDone chan struct{}
}

func NewDaemon(tasks ...Task) (*daemon, error) {
	isolator, err := sys.GetIsolator()
	if err != nil {
		return nil, err
	}
	return &daemon{
		children: make(map[string]*child),
		tasks:    slices.Clone(tasks),
		isolator: isolator,
		termDone: make(chan struct{}),
	}, nil
}

var _ api.API = (*daemon)(nil)

// child safely fetches a child from the map under the mutex
func (d *daemon) child(name string) *child {
	d.mu.Lock()
	c := d.children[name]
	d.mu.Unlock()
	return c
}

// isClosing reports whether daemon shutdown has begun.
func (d *daemon) isClosing() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closing
}

// Ping implements api.API.
func (d *daemon) Ping(ctx context.Context) error {
	// TODO: check things here?
	return nil
}

// Child implements api.API.
func (d *daemon) Child(ctx context.Context, name string) (*api.ChildWithStatus, error) {
	c := d.child(name)
	if c == nil {
		return nil, internal.WithStatus(http.StatusNotFound, fmt.Errorf("child %s not found", name))
	}
	return &api.ChildWithStatus{
		Child:  c.def,
		Status: c.Status(),
	}, nil
}

// DeleteChild implements api.API.
//
// Deletion is idempotent and safe to race with StopChild: it ensures the
// child is stopped, asks its manager to exit, and removes the map entry. A
// second delete for an already-removed name succeeds with a synthetic stopped
// status instead of returning 404, so concurrent stop/delete batches never
// surface an error.
func (d *daemon) DeleteChild(ctx context.Context, name string) (*api.ChildWithStatus, error) {
	d.mu.Lock()
	c := d.children[name]
	d.mu.Unlock()
	if c == nil {
		return &api.ChildWithStatus{
			Child:  api.Child{Name: name},
			Status: api.ChildStatus{State: api.ChildStopped},
		}, nil
	}

	// Make sure the process (and any pending restart) is settled before the
	// manager exits. Concurrent Stop calls converge on the same state.
	if _, err := c.stopAndWait(ctx); err != nil && ctx.Err() == nil {
		// If the caller gave up, still attempt the delete with a bounded
		// background context so the manager can be reaped.
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = c.stopAndWait(stopCtx)
	}

	delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.deleteAndWait(delCtx); err != nil {
		return nil, internal.WithStatus(
			http.StatusInternalServerError,
			fmt.Errorf("failed to delete child %s: %w", name, err),
		)
	}

	d.mu.Lock()
	if d.children[name] == c {
		delete(d.children, name)
	}
	d.mu.Unlock()

	return &api.ChildWithStatus{Child: c.def, Status: c.Status()}, nil
}

// PutChild implements api.API.
func (d *daemon) PutChild(ctx context.Context, child api.Child) (*api.ChildWithStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closing {
		return nil, internal.WithStatus(
			http.StatusServiceUnavailable,
			fmt.Errorf("pm daemon is shutting down; cannot add child %s", child.Name),
		)
	}
	if _, ok := d.children[child.Name]; ok {
		return nil, internal.WithStatus(http.StatusConflict, fmt.Errorf("child %s already exists", child.Name))
	}
	c := newChild(child, d.isolator)
	d.children[child.Name] = c
	pprof.Do(ctx, pprof.Labels("child", child.Name), func(context.Context) {
		go func() {
			c.run()
			d.mu.Lock()
			if d.children[child.Name] == c {
				delete(d.children, child.Name)
			}
			d.mu.Unlock()
		}()
	})
	return &api.ChildWithStatus{
		Child:  child,
		Status: c.Status(),
	}, nil
}

// StartChild implements api.API.
func (d *daemon) StartChild(ctx context.Context, name string) (*api.ChildWithStatus, error) {
	d.mu.Lock()
	if d.closing {
		d.mu.Unlock()
		return nil, internal.WithStatus(
			http.StatusServiceUnavailable,
			fmt.Errorf("pm daemon is shutting down; cannot start child %s", name),
		)
	}
	c := d.children[name]
	d.mu.Unlock()
	if c == nil {
		return nil, internal.WithStatus(http.StatusNotFound, fmt.Errorf("child %s not found", name))
	}
	s := c.Status()
	switch s.State {
	case api.ChildError, api.ChildInitError, api.ChildStopped, api.ChildDone:
		// ok; these are the states from which an explicit start resets the
		// restart budget
	case api.ChildInitRunning, api.ChildRunning:
		return nil, internal.WithStatus(
			http.StatusPreconditionFailed,
			fmt.Errorf("child %s already running (%s)", name, s.State),
		)
	default:
		return nil, internal.WithStatus(
			http.StatusPreconditionFailed,
			fmt.Errorf("cannot start child %s from state %s", name, s.State),
		)
	}
	if !c.sendCmd(ctx, childStart) {
		return nil, internal.WithStatus(
			http.StatusServiceUnavailable,
			fmt.Errorf("child %s manager is not available", name),
		)
	}
	// sync so we get the started status: a ping is only processed after the
	// start command's iteration (including the status publish) completes.
	if !c.sendCmd(ctx, childPing) {
		// best effort; the status is still readable below
	}
	return &api.ChildWithStatus{Child: c.def, Status: c.Status()}, nil
}

// StopChild implements api.API.
//
// Stop is idempotent: repeated stops and stops racing with delete all return
// the settled stopped status. A stop issued while a restart is waiting
// cancels the pending restart inside the child manager, so the child can
// never be resurrected after this call observes "stopped".
func (d *daemon) StopChild(ctx context.Context, name string) (*api.ChildWithStatus, error) {
	d.mu.Lock()
	c := d.children[name]
	d.mu.Unlock()
	if c == nil {
		// Idempotent stop for a name that was already removed (e.g. a concurrent
		// delete won the race).
		return &api.ChildWithStatus{
			Child:  api.Child{Name: name},
			Status: api.ChildStatus{State: api.ChildStopped},
		}, nil
	}

	s, err := c.stopAndWait(ctx)
	if err != nil {
		return nil, err
	}
	return &api.ChildWithStatus{Child: c.def, Status: s}, nil
}

// Summary implements api.API.
func (d *daemon) Summary(ctx context.Context) ([]api.ChildSummary, error) {
	d.mu.Lock()
	children := make([]*child, 0, len(d.children))
	for _, c := range d.children {
		children = append(children, c)
	}
	d.mu.Unlock()

	ret := make([]api.ChildSummary, 0, len(children))
	for _, child := range children {
		status := child.Status()
		pid := status.Main.Pid
		if status.State == api.ChildInitRunning || status.State == api.ChildInitError {
			for i := range status.Init {
				if status.Init[i].State == api.ExecRunning {
					pid = status.Init[i].Pid
					break
				}
			}
		}
		cs := api.ChildSummary{
			Name:        child.def.Name,
			Annotations: maps.Clone(child.def.Annotations),
			State:       status.State,
			Pid:         pid,
		}
		if status.Health.LastHealthy != nil || status.Health.LastUnhealthy != nil {
			cs.Healthy = new(status.Health.Healthy)
		}

		ret = append(ret, cs)
	}
	return ret, nil
}

// Terminate drains the daemon: it marks the daemon closing (rejecting new
// starts), stops every child in parallel with a bounded budget, and removes
// them. It is safe to call concurrently and repeatedly; sync.Once makes every
// caller wait for the same drain.
func (d *daemon) Terminate(ctx context.Context) error {
	d.termOnce.Do(func() {
		if d.onTerminate != nil {
			// cancel the HTTP server's run context so it begins graceful
			// shutdown and stops accepting new connections
			d.onTerminate()
		}

		d.mu.Lock()
		d.closing = true
		children := make([]*child, 0, len(d.children))
		for _, v := range d.children {
			children = append(children, v)
		}
		clear(d.children)
		d.mu.Unlock()

		if len(children) == 0 {
			log.Print("terminating pm children: none")
			close(d.termDone)
			return
		}
		log.Printf("terminating pm children (%d)", len(children))

		// The drain must be bounded independently of the caller's context
		// (the /terminate request context may be canceled by an impatient
		// client, and HTTP.Run passes its own context which may be canceled).
		drainCtx, cancel := context.WithTimeout(context.Background(), shutdownBudget)
		defer cancel()

		var wg sync.WaitGroup
		for _, c := range children {
			pprof.Do(ctx, pprof.Labels("child", c.def.Name), func(context.Context) {
				wg.Add(1)
				go func(c *child) {
					defer wg.Done()
					// stop cancels any pending restart and signals running trees
					if _, err := c.stopAndWait(drainCtx); err != nil {
						log.Printf("WARN: stop of child %s did not settle within budget: %v",
							c.def.Name, err)
					}
					// ensure the manager goroutine exits and reaps everything
					delCtx, delCancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer delCancel()
					if err := c.deleteAndWait(delCtx); err != nil {
						log.Printf("WARN: delete of child %s did not complete: %v", c.def.Name, err)
					}
				}(c)
			})
		}
		wg.Wait()
		log.Print("daemon done")
		close(d.termDone)
	})
	return nil
}

// Terminated returns a channel closed once the Terminate drain has fully
// completed.
func (d *daemon) Terminated() <-chan struct{} {
	return d.termDone
}
