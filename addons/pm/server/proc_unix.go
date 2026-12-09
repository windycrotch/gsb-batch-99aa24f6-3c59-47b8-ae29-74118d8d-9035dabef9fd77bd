//go:build !windows

package server

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// procGroup abstracts the OS process group / tree that a child is started in.
//
// On Unix each child is placed in its own process group (Setpgid) whose id is
// the child pid, so signals can be delivered to the whole group, including
// shells and the processes they spawn.
type procGroup struct {
	// id is the process group id; it equals the root child pid.
	id int
}

func newProcGroup() *procGroup {
	return &procGroup{}
}

// configure applies the process-group creation attributes to the command
// before it is started.
func (g *procGroup) configure(cmd *exec.Cmd) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return nil
}

// assign records the started root process.
func (g *procGroup) assign(p *os.Process) {
	if p != nil {
		g.id = p.Pid
	}
}

// signalGroup sends sig to the whole process group, falling back to the root
// process if the group no longer exists.
func (g *procGroup) signalGroup(p *os.Process, sig syscall.Signal) error {
	pgid := g.id
	if pgid == 0 && p != nil {
		pgid = p.Pid
	}
	if pgid != 0 {
		if err := syscall.Kill(-pgid, sig); err == nil {
			return nil
		} else if !errors.Is(err, syscall.ESRCH) {
			return err
		}
	}
	if p != nil {
		return p.Signal(sig)
	}
	return nil
}

func (g *procGroup) terminate(p *os.Process) error {
	return g.signalGroup(p, syscall.SIGTERM)
}

func (g *procGroup) kill(p *os.Process) error {
	return g.signalGroup(p, syscall.SIGKILL)
}

// close releases any platform resources held for the group. On Unix there is
// nothing to release; group membership disappears with the processes.
func (g *procGroup) close() {}

// processAlive reports whether a process with the given pid appears to still
// exist. Signal 0 performs no delivery but checks existence/permissions.
func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}
