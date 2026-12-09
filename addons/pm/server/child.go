package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"runtime/pprof"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"fastcat.org/go/gdev/addons/pm/api"
	"fastcat.org/go/gdev/instance"
	"fastcat.org/go/gdev/lib/sys"
)

// defaultRestartDelay is the gap between a failed exit and the next automatic
// restart when a Child does not configure one.
const defaultRestartDelay = time.Second

// defaultKillDelay is how long a stopping process is given to exit after
// SIGTERM before it is force-killed.
const defaultKillDelay = 5 * time.Second

// defaultStableRunDelay is how long a restarted process must stay running
// before the consecutive-failure streak is considered broken.
const defaultStableRunDelay = 10 * time.Second

type child struct {
	def    api.Child
	status atomic.Pointer[api.ChildStatus]
	cmds   chan childCmd
	// done is closed once run() has returned. Command sends can select on it to
	// avoid blocking forever if the manager has exited.
	done     chan struct{}
	wg       sync.WaitGroup
	isolator sys.Isolator

	restartDelay   time.Duration
	killDelay      time.Duration
	stableRunDelay time.Duration
	// maxRestarts is the consecutive-failure cap; -1 means unlimited, 0 is
	// normalized to api.DefaultRestartLimit in newChild.
	maxRestarts int

	healthCheckInitialInterval time.Duration
	healthCheckInterval        time.Duration

	// restartFailures is the current consecutive-failure streak. It is only
	// touched by the run() goroutine.
	restartFailures int
}

func newChild(def api.Child, isolator sys.Isolator) *child {
	maxRestarts := def.RestartLimit
	switch {
	case maxRestarts == 0:
		maxRestarts = api.DefaultRestartLimit
	case maxRestarts < 0:
		maxRestarts = -1
	}
	restartDelay := defaultRestartDelay
	if def.RestartDelayMs > 0 {
		restartDelay = time.Duration(def.RestartDelayMs) * time.Millisecond
	}
	c := &child{
		def:      def,
		cmds:     make(chan childCmd), // important that this be un-buffered
		done:     make(chan struct{}),
		isolator: isolator,

		// tests may override these
		restartDelay:   restartDelay,
		killDelay:      defaultKillDelay,
		stableRunDelay: defaultStableRunDelay,
		maxRestarts:    maxRestarts,
		// long initial delay, will be reset to a proper interval when active
		healthCheckInitialInterval: time.Second,
		healthCheckInterval:        10 * time.Second,
	}
	s := initialStatus(c)
	c.status.Store(&s)
	return c
}

func (c *child) effectiveRestartLimit() int {
	if c.maxRestarts == 0 {
		return api.DefaultRestartLimit
	}
	return c.maxRestarts
}

type childCmd string

const (
	childPing   childCmd = "ping"
	childStart  childCmd = "start"
	childStop   childCmd = "stop"
	childDelete childCmd = "delete"
)

// timer helpers. Every timer is created lazily and its channel is exposed as
// a <-chan time.Time that is nil while the timer is disarmed, so a nil case in
// the main select simply never fires.

func armTimer(t **time.Timer, ch *<-chan time.Time, d time.Duration) {
	if *t == nil {
		*t = time.NewTimer(d)
	} else {
		if !(*t).Stop() {
			select {
			case <-(*t).C:
			default:
			}
		}
		(*t).Reset(d)
	}
	*ch = (*t).C
}

func stopTimer(t **time.Timer, ch *<-chan time.Time) {
	if *t != nil {
		if !(*t).Stop() {
			select {
			case <-(*t).C:
			default:
			}
		}
	}
	*ch = nil
}

func (c *child) run() {
	// TODO: this is non-standard use of the waitgroup
	c.wg.Add(1)
	defer c.wg.Done()

	ctx, cancel := context.WithCancel(context.TODO())
	defer cancel()

	status := initialStatus(c)
	c.status.Store(cloneStatus(status))
	defer func() {
		// always publish the final state and signal exit so waiters never block
		c.status.Store(cloneStatus(status))
		close(c.done)
	}()

	c.restartFailures = 0

	curExec := 0 // initially nothing is running
	curStatus := func() *api.ExecStatus {
		if curExec < 0 {
			return nil
		} else if curExec < len(status.Init) {
			return &status.Init[curExec]
		} else {
			return &status.Main
		}
	}
	var curProc *os.Process
	var curPG *procGroup
	procExited := make(chan error, 1)

	var killTimer *time.Timer
	var restartTimer *time.Timer
	var stableTimer *time.Timer
	var killC <-chan time.Time
	var restartC <-chan time.Time
	var stableC <-chan time.Time

	armKill := func() { armTimer(&killTimer, &killC, c.killDelay) }
	cancelKill := func() { stopTimer(&killTimer, &killC) }
	armRestart := func() { armTimer(&restartTimer, &restartC, c.restartDelay) }
	cancelRestart := func() { stopTimer(&restartTimer, &restartC) }
	armStable := func() { armTimer(&stableTimer, &stableC, c.stableRunDelay) }
	cancelStable := func() { stopTimer(&stableTimer, &stableC) }

	healthCheck := time.NewTicker(time.Hour)
	healthCheck.Stop()
	defer healthCheck.Stop()
	healthChecks := -1
	healthResults := make(chan bool, 1)

	// usageTimer collects updated CPU usage for running processes
	usageTimer := time.NewTicker(time.Second)
	defer usageTimer.Stop()
	const usageLogInterval = 30 * time.Second
	usageLogTimer := time.NewTicker(usageLogInterval)
	defer usageLogTimer.Stop()
	lastUsageLogged := time.Now()
	lastTotalCPU := time.Duration(0)
	lastMem, lastMemPeak := uint64(0), uint64(0)
	usageLogDue := false

	// deleting is set when a childDelete command arrives while a process is
	// still running; the exit handler then breaks the manager after the stop
	// completes.
	deleting := false

	reset := func() {
		curExec = 0
		for i := range status.Init {
			status.Init[i].Usage = nil
		}
		status.Main.Usage = nil
		lastUsageLogged = time.Now()
		lastTotalCPU = 0
		usageLogTimer.Reset(usageLogInterval)
	}

	// resetRestartStreak clears the consecutive-failure accounting and the
	// published cap state. It is called on an explicit start and after a
	// successful stable run.
	resetRestartStreak := func() {
		c.restartFailures = 0
		status.RestartCount = 0
		status.RestartLimit = c.effectiveRestartLimit()
		status.Restarting = false
		status.RestartExhausted = false
		status.Reason = ""
	}
	resetRestartStreak()

	// noteFailure records one failed attempt that is eligible for automatic
	// restart and reports whether the cap has been reached.
	noteFailure := func() bool {
		c.restartFailures++
		limit := c.effectiveRestartLimit()
		status.RestartCount = c.restartFailures
		status.RestartLimit = limit
		status.RestartExhausted = false
		status.Reason = ""
		if limit >= 0 && c.restartFailures >= limit {
			status.RestartExhausted = true
			status.Restarting = false
			status.Reason = fmt.Sprintf(
				"restart limit reached after %d consecutive failures; "+
					"not restarting until an explicit start",
				c.restartFailures)
			return true
		}
		status.Restarting = true
		return false
	}

	// startExec launches the exec at curExec and wires up its process group.
	startExec := func() {
		s := curStatus()
		var pg *procGroup
		curProc, pg, *s, status.State = c.start(ctx, curExec, procExited)
		curPG = pg
		if status.State == api.ChildRunning {
			// a main process is up; the streak clears if it stays up long enough
			armStable()
		}
	}

MANAGER:
	for {
		select {
		case cmd := <-c.cmds:
			switch cmd {
			case childPing:
				// synchronization barrier only; status is published at the end
				// of every iteration
			case childStart:
				switch status.State {
				case api.ChildStopped, api.ChildError, api.ChildInitError, api.ChildDone:
					// start over from scratch: cancel any pending timers and
					// reset the restart budget so this explicit start gets a
					// fresh count
					cancelRestart()
					cancelKill()
					cancelStable()
					deleting = false
					reset()
					resetRestartStreak()
					startExec()
				default:
					log.Printf("cannot start child %s from state %s", c.def.Name, status.State)
				}
			case childStop:
				// Cancellation of a pending restart is the critical guarantee:
				// stop/drain the restart timer and clear its channel before the
				// loop can select a stale restart firing.
				cancelRestart()
				cancelStable()
				status.Restarting = false
				if curProc == nil {
					switch status.State {
					case api.ChildError, api.ChildInitError:
						// We are in the restart-wait window (or already at the
						// cap terminal). Settle into stopped. Because the
						// restart timer is disarmed and drained, no restart can
						// be triggered after this response is observed.
						reset()
						resetRestartStreak()
						status.State = api.ChildStopped
					case api.ChildStopped, api.ChildDone:
						// already stopped / finished; idempotent
					default:
						// this is weird
						log.Printf("nothing to stop for child %s in state %s?", c.def.Name, status.State)
					}
					break
				}
				c.terminate(ctx, curPG, curProc, curStatus())
				armKill()
				status.State = api.ChildStopping
			case childDelete:
				deleting = true
				cancelRestart()
				cancelStable()
				status.Restarting = false
				if curProc != nil {
					// A delete raced ahead of the stop handshake: signal the
					// running tree and let the exit handler break the loop once
					// the stop completes.
					if curStatus().State != api.ExecStopping {
						c.terminate(ctx, curPG, curProc, curStatus())
					}
					armKill()
					status.State = api.ChildStopping
					break
				}
				// No live process. Preserve the settled terminal state: a child
				// that was stopped is "stopped", while a completed one-shot is
				// "done". Only a failure/wait state that was never explicitly
				// stopped is settled here.
				if status.State == api.ChildError || status.State == api.ChildInitError {
					reset()
					resetRestartStreak()
					status.State = api.ChildStopped
				}
				c.status.Store(cloneStatus(status))
				break MANAGER
			}
		case <-killC:
			if curProc == nil {
				continue
			}
			c.kill(ctx, curPG, curProc, curStatus())
			// should already be in this state
			status.State = api.ChildStopping
		case err := <-procExited:
			if curProc == nil {
				panic("unimplemented: wtf")
			}
			curProc = nil
			if curPG != nil {
				curPG.close()
				curPG = nil
			}
			s := curStatus()
			// make sure any children that tried to fork off get caught and killed via
			// the cgroup, unless they managed to escape into a new cgroup
			c.cleanup(ctx, s)
			s.State = api.ExecEnded
			if ee, ok := errors.AsType[*exec.ExitError](err); ok {
				s.ExitCode = ee.ExitCode()
				if sys, ok := ee.Sys().(syscall.WaitStatus); ok && sys.Signaled() {
					s.ExitSignal = int(sys.Signal())
				}
			} else {
				s.ExitCode, s.ExitSignal = 0, 0
			}
			log.Printf("child %s pid %d exited with %s", c.def.Name, s.Pid, s.DescribeExit())
			s.Pid = 0
			cancelKill()
			cancelStable()
			switch status.State {
			case api.ChildStopping:
				// re-check all the isolation groups to make sure all processes are
				// killed and cgroups removed
				c.cleanupAll(ctx, &status)
				// stop completed
				status.State = api.ChildStopped
				// reset the starting process to the beginning, but not the usage
				curExec = 0
				status.Restarting = false
				if deleting {
					c.status.Store(cloneStatus(status))
					break MANAGER
				}
			case api.ChildInitRunning:
				if s.ExitCode == 0 {
					log.Printf("child %s init %d complete, moving on", c.def.Name, curExec)
					// a stage completed successfully: the failure streak resets
					resetRestartStreak()
					// start next container
					curExec++
					startExec()
				} else {
					status.State = api.ChildInitError
					switch {
					case c.def.NoRestart:
						// NoRestart applies to the whole child, including its
						// init sequence: do not schedule another attempt.
						resetRestartStreak()
						log.Printf(
							"child %s init %d failed with %s, will not automatically restart",
							c.def.Name, curExec, s.DescribeExit(),
						)
					case c.maxRestarts < 0:
						log.Printf(
							"child %s init %d failed with %s, restarting (limit disabled)",
							c.def.Name, curExec, s.DescribeExit(),
						)
						status.RestartLimit = -1
						status.Restarting = true
						armRestart()
					case noteFailure():
						log.Printf(
							"child %s init %d failed with %s: %s",
							c.def.Name, curExec, s.DescribeExit(), status.Reason)
					default:
						log.Printf(
							"child %s init %d failed with %s, restarting (%d/%d)",
							c.def.Name, curExec, s.DescribeExit(),
							status.RestartCount, status.RestartLimit,
						)
						armRestart()
					}
				}
			case api.ChildRunning:
				if c.def.OneShot {
					log.Printf("child %s one-shot completed with %s", c.def.Name, s.DescribeExit())
					if s.ExitCode == 0 {
						status.State = api.ChildDone
					} else {
						status.State = api.ChildError
					}
				} else {
					// treat this as an error except if no-restart exits successfully
					if s.ExitCode == 0 && c.def.NoRestart {
						status.State = api.ChildStopped
						resetRestartStreak()
					} else if c.def.NoRestart {
						status.State = api.ChildError
						resetRestartStreak()
						log.Printf(
							"child %s exited with %s, will not automatically restart",
							c.def.Name, s.DescribeExit(),
						)
					} else if c.maxRestarts >= 0 && noteFailure() {
						status.State = api.ChildError
						log.Printf("child %s exited with %s: %s",
							c.def.Name, s.DescribeExit(), status.Reason)
					} else {
						status.State = api.ChildError
						if c.maxRestarts < 0 {
							status.RestartLimit = -1
							status.Restarting = true
							log.Printf("child %s service exited with %s, restarting (limit disabled)",
								c.def.Name, s.DescribeExit())
						} else {
							log.Printf(
								"child %s service exited with %s, restarting (%d/%d)",
								c.def.Name, s.DescribeExit(),
								status.RestartCount, status.RestartLimit,
							)
						}
						armRestart()
					}
				}
			default:
				log.Printf("wtf? child %s got exit notification in state %s", c.def.Name, status.State)
			}
		case <-restartC:
			// Defense in depth: a stale/restart event must never resurrect a
			// child that has been stopped or is at the cap terminal. The stop
			// path drains the timer, so this normally cannot fire after stop.
			if status.State != api.ChildError && status.State != api.ChildInitError {
				log.Printf("ignoring stale restart for child %s in state %s", c.def.Name, status.State)
				restartC = nil
				continue
			}
			restartC = nil
			status.Restarting = false
			log.Printf("child %s exec %d: restarting", c.def.Name, curExec)
			startExec()
		case <-stableC:
			stableC = nil
			if status.State == api.ChildRunning && c.restartFailures > 0 {
				log.Printf("child %s stayed running for %v; resetting restart failure count",
					c.def.Name, c.stableRunDelay)
				resetRestartStreak()
			}
		case <-healthCheck.C:
			// TODO: do a health check
			switch {
			case c.def.HealthCheck.Http != nil:
				timeout := time.Second
				if c.def.HealthCheck.TimeoutSeconds > 0 {
					timeout = time.Duration(c.def.HealthCheck.TimeoutSeconds) * time.Second
				}
				go func() { healthResults <- c.httpCheck(ctx, c.def.HealthCheck.Http, timeout) }()
			default:
				log.Printf("child %s: no recognized health check", c.def.Name)
			}

			healthChecks++
			// switch to the slower interval after N attempts
			if healthChecks == 5 {
				healthCheck.Reset(c.healthCheckInterval)
			}
		case healthy := <-healthResults:
			if status.Health.Healthy != healthy {
				desc := "healthy"
				if !healthy {
					desc = "unhealthy"
				}
				log.Printf("child %s is now %s", c.def.Name, desc)
			}
			status.Health.Healthy = healthy
			now := time.Now()
			if healthy {
				status.Health.LastHealthy = &now
			} else {
				status.Health.LastUnhealthy = &now
			}
		case <-usageTimer.C:
			// fall through to the bottom where we update the usage from all the
			// running processes
		case <-usageLogTimer.C:
			usageLogDue = true
		}

		// if the child main just started, activate the health-check timer
		if status.State == api.ChildRunning && c.def.HealthCheck != nil {
			if healthChecks < 0 {
				healthCheck.Reset(c.healthCheckInitialInterval)
				healthChecks = 0
			}
		} else {
			healthCheck.Stop()
			healthChecks = -1
		}

		for i := range status.Init {
			c.fillUsage(ctx, &status.Init[i])
		}
		c.fillUsage(ctx, &status.Main)

		if usageLogDue {
			now := time.Now()
			dur := now.Sub(lastUsageLogged)

			var totalCPU time.Duration
			memNow, memPeakNow := uint64(0), uint64(0)
			accumulate := func(s api.ExecStatus) {
				if u := s.Usage; u != nil {
					totalCPU += time.Duration(float64(time.Second) * (u.SystemSecs + u.UserSecs))
					if s.State == api.ExecRunning || s.State == api.ExecStopping {
						memNow += u.MemoryBytes
						memPeakNow += u.MemoryPeakBytes
					}
				}
			}
			for _, s := range status.Init {
				accumulate(s)
			}
			accumulate(status.Main)

			deltaCPU := totalCPU - lastTotalCPU
			// only log if it is using a "measurable" amount of CPU time
			if pct := 100.0 * deltaCPU.Seconds() / dur.Seconds(); pct >= 1 {
				log.Printf(
					"child %s total CPU usage over last %v: %v (%.2f%%)",
					c.def.Name, dur.Round(time.Millisecond), deltaCPU.Round(time.Millisecond),
					pct,
				)
			}
			lastTotalCPU = totalCPU

			// log memory usage if we got a new peak, or if we have deviated by >= 10%
			// since the last memory log. Inside containers we often can't get memory,
			// so this has to deal with zeros safely.
			if memNow > 0 || memPeakNow > 0 {
				memDiffRat := math.Abs(float64(memNow-lastMem) / float64(max(lastMem, 1)))
				if memPeakNow != lastMemPeak || memDiffRat >= 0.1 {
					log.Printf(
						"child %s memory now=%d peak=%d",
						c.def.Name, memNow, memPeakNow,
					)
					// NOTE: unlike CPU we only update these if we logged so that slow
					// accumulations of memory eventually trigger a log message. mental
					// model: CPU is a renewing resource, so we only care what it used out
					// of the recent budget, while memory is non-renewable, so we care
					// about everything it has ever used.
					lastMem, lastMemPeak = memNow, memPeakNow
				}
			}

			lastUsageLogged = now
			usageLogDue = false
		}

		c.status.Store(cloneStatus(status))
	}
}

func (c *child) fillUsage(ctx context.Context, s *api.ExecStatus) {
	if s.State != api.ExecRunning || s.Group == "" {
		return
	}
	if u, err := c.isolator.Usage(ctx, s.Group); err != nil {
		log.Printf("WARN: unable to get child usage for group %q: %v", s.Group, err)
	} else {
		s.Usage = &api.ExecUsage{
			UserSecs:        u.User.Seconds(),
			SystemSecs:      u.System.Seconds(),
			MemoryBytes:     u.Memory,
			MemoryPeakBytes: u.MemoryPeak,
		}
	}
}

func (c *child) httpCheck(ctx context.Context, check *api.HttpHealthCheck, timeout time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	u := &url.URL{
		// TODO: ipv6 hackery?
		Host: net.JoinHostPort("localhost", strconv.Itoa(check.Port)),
		Path: check.Path,
	}
	if check.Scheme != "" {
		u.Scheme = check.Scheme
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		log.Printf("failed to construct http req for %s: %v", c.def.Name, err)
		return false
	}
	client := http.DefaultClient
	if check.Insecure && check.Scheme == "https" {
		// TODO: make our own baseline transport if we can't clone the default one,
		// instead of panicing
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
		client = &http.Client{Transport: t}
	}
	resp, err := client.Do(req)
	if err != nil {
		log.Printf("failed to send http req for %s: %v", c.def.Name, err)
		return false
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("http req for %s returned bad status %d", c.def.Name, resp.StatusCode)
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return true
}

func initialStatus(c *child) api.ChildStatus {
	s := api.ChildStatus{
		State:        api.ChildStopped,
		Health:       api.HealthStatus{},
		Init:         make([]api.ExecStatus, len(c.def.Init)),
		RestartLimit: c.effectiveRestartLimit(),
		Main: api.ExecStatus{
			State: api.ExecNotStarted,
		},
	}
	for i := range s.Init {
		s.Init[i].State = api.ExecNotStarted
	}
	return s
}

var printCGroupsROWarning = sync.OnceFunc(func() {
	log.Print("process isolation failing due to read-only mount, suppressing errors")
})

func (c *child) start(
	ctx context.Context,
	idx int,
	exited chan<- error,
) (*os.Process, *procGroup, api.ExecStatus, api.ChildState) {
	runningState, errorState := api.ChildRunning, api.ChildError
	e := c.def.Main
	name := c.def.Name
	if idx < len(c.def.Init) {
		runningState, errorState = api.ChildInitRunning, api.ChildInitError
		e = c.def.Init[idx]
		name = c.def.Name + "-init-" + strconv.Itoa(idx)
	}
	cmd := exec.Command(e.Cmd, e.Args...)
	if e.Cwd != "" {
		cmd.Dir = e.Cwd
	}
	cmd.Env = os.Environ()
	for k, v := range e.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	pg := newProcGroup()
	if err := pg.configure(cmd); err != nil {
		log.Printf("failed to configure process group for %s: %v", name, err)
		pg.close()
		return nil, nil, api.ExecStatus{State: api.ExecNotStarted, StartErr: err.Error()}, errorState
	}
	// if logfile is not set, pass output to stdout/stderr and let journalctl
	// capture it. note that this only works if we're using systemd for isolation.
	if e.Logfile == "" {
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	} else {
		lf, err := os.OpenFile(e.Logfile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			log.Printf("failed to start %s, unable to open logfile %q: %v", c.def.Name, e.Logfile, err)
			pg.close()
			return nil, nil, api.ExecStatus{State: api.ExecNotStarted, StartErr: err.Error()}, errorState
		}
		cmd.Stdout, cmd.Stderr = lf, lf
		// the fd will be passed directly to the child, so we can close it when we return
		defer lf.Close() //nolint:errcheck
	}

	if err := cmd.Start(); err != nil {
		log.Printf("failed to start %s: %v", c.def.Name, err)
		pg.close()
		return nil, nil, api.ExecStatus{State: api.ExecNotStarted, StartErr: err.Error()}, errorState
	}
	pg.assign(cmd.Process)
	log.Printf("started %s as pid %d", name, cmd.Process.Pid)
	pprof.Do(ctx, pprof.Labels("child", name), func(context.Context) {
		c.wg.Go(func() {
			err := cmd.Wait()
			exited <- err
		})
	})
	eStat := api.ExecStatus{
		State: api.ExecRunning,
		Pid:   cmd.Process.Pid,
	}
	if isolationGroup, err := c.isolator.Isolate(
		ctx,
		instance.AppName()+"-pm-"+name+".scope",
		cmd.Process.Pid,
	); err != nil {
		if errors.Is(err, syscall.EROFS) {
			printCGroupsROWarning()
		} else {
			log.Printf("ERROR: failed to isolate process %d as %q: %v", cmd.Process.Pid, name, err)
		}
	} else {
		eStat.Group = isolationGroup
		c.fillUsage(ctx, &eStat)
	}
	return cmd.Process, pg, eStat, runningState
}

func (c *child) terminate(ctx context.Context, pg *procGroup, p *os.Process, s *api.ExecStatus) {
	c.fillUsage(ctx, s)
	if pg == nil {
		pg = newProcGroup()
		pg.assign(p)
	}
	// signal the whole process group / tree
	if err := pg.terminate(p); err != nil {
		log.Printf("failed to terminate %d: %v", p.Pid, err)
	} else {
		log.Printf("sent termination signal to child %s pid %d", c.def.Name, p.Pid)
	}

	s.State = api.ExecStopping
}

func (c *child) kill(ctx context.Context, pg *procGroup, p *os.Process, s *api.ExecStatus) {
	c.fillUsage(ctx, s)
	log.Printf("resorting to force-kill for child %s pid %d", c.def.Name, p.Pid)
	if pg == nil {
		pg = newProcGroup()
		pg.assign(p)
	}
	// signal the whole process group / tree
	if err := pg.kill(p); err != nil {
		log.Printf("failed to kill %d: %v", p.Pid, err)
	}
	if s.Group != "" {
		if err := c.isolator.Cleanup(ctx, s.Group); err != nil {
			log.Printf("failed to cleanup isolation group %q: %v", s.Group, err)
		}
	}
	s.State = api.ExecStopping
}

func (c *child) cleanup(ctx context.Context, s *api.ExecStatus) {
	if s.Group == "" {
		return
	}
	if err := c.isolator.Cleanup(ctx, s.Group); err != nil {
		log.Printf("failed to cleanup isolation group %q: %v", s.Group, err)
	} else {
		s.Group = ""
	}
}

func (c *child) cleanupAll(ctx context.Context, s *api.ChildStatus) {
	for i := range s.Init {
		c.cleanup(ctx, &s.Init[i])
	}
	c.cleanup(ctx, &s.Main)
}

func cloneStatus(s api.ChildStatus) *api.ChildStatus {
	r := s
	r.Init = slices.Clone(s.Init)
	return &r
}

func (c *child) Status() api.ChildStatus {
	return *cloneStatus(*c.status.Load())
}

// Done returns a channel that is closed when the manager goroutine exits.
func (c *child) Done() <-chan struct{} {
	return c.done
}

// sendCmd delivers a command to the manager, giving up if the manager has
// exited or ctx is canceled.
func (c *child) sendCmd(ctx context.Context, cmd childCmd) bool {
	select {
	case c.cmds <- cmd:
		return true
	case <-c.done:
		return false
	case <-ctx.Done():
		return false
	}
}

// waitState polls the published status until one of want is reached, the
// manager exits, or ctx is canceled. It returns the latest status and true if
// a wanted state was observed.
func (c *child) waitState(ctx context.Context, want ...api.ChildState) (api.ChildStatus, bool) {
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		s := c.Status()
		for _, w := range want {
			if s.State == w {
				return s, true
			}
		}
		select {
		case <-ctx.Done():
			return c.Status(), false
		case <-c.done:
			s = c.Status()
			for _, w := range want {
				if s.State == w {
					return s, true
				}
			}
			return s, false
		case <-ticker.C:
		}
	}
}

// stopAndWait requests a stop (if the child is not already settled) and waits
// until the published state is ChildStopped. It is safe for concurrent use by
// multiple callers; duplicate stop commands are handled idempotently by the
// manager.
func (c *child) stopAndWait(ctx context.Context) (api.ChildStatus, error) {
	s := c.Status()
	switch s.State {
	case api.ChildStopped, api.ChildDone:
		// already settled
	default:
		// Running / InitRunning / Stopping / Error / InitError (including the
		// restart-wait and cap-terminal cases) all accept a stop.
		if !c.sendCmd(ctx, childStop) {
			// manager already gone; treat as stopped if its final status says so
			s = c.Status()
			if s.State == api.ChildStopped || s.State == api.ChildDone {
				return s, nil
			}
			return s, fmt.Errorf("child %s manager exited before stop was processed", c.def.Name)
		}
	}
	s, ok := c.waitState(ctx, api.ChildStopped)
	if !ok {
		if ctx.Err() != nil {
			return s, ctx.Err()
		}
		return s, fmt.Errorf("timed out waiting for child %s to stop (state %s)", c.def.Name, s.State)
	}
	return s, nil
}

// deleteAndWait asks the manager to exit and waits for it. The caller is
// expected to have stopped the child first (stopAndWait), though the manager
// also handles a delete arriving while running.
func (c *child) deleteAndWait(ctx context.Context) error {
	if !c.sendCmd(ctx, childDelete) {
		select {
		case <-c.done:
			return nil
		default:
			return nil
		}
	}
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *child) Wait() {
	c.wg.Wait()
}
