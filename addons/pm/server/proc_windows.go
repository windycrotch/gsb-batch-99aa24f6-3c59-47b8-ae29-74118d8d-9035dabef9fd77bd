//go:build windows

package server

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// procGroup abstracts the OS process tree that a child is started in.
//
// On Windows each child is put in a new process group and assigned to a job
// object configured with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE. Terminating the
// job kills the root child and every descendant it spawned, and closing the
// job handle when the exec attempt ends (or the daemon dies) reaps the tree.
type procGroup struct {
	job windows.Handle
	pid int
}

func newProcGroup() *procGroup {
	return &procGroup{}
}

// configure creates the job object and sets the creation flags so the child
// starts in a fresh process group.
func (g *procGroup) configure(cmd *exec.Cmd) error {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return fmt.Errorf("create process job: %w", err)
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return fmt.Errorf("configure process job: %w", err)
	}
	g.job = job
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP,
	}
	return nil
}

// assign puts the started root process into the job.
func (g *procGroup) assign(p *os.Process) {
	if p == nil {
		return
	}
	g.pid = p.Pid
	h, err := windows.OpenProcess(
		windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE,
		false,
		uint32(p.Pid),
	)
	if err != nil {
		// The process may already have exited (fast-failing children); the job
		// is closed on cleanup regardless.
		return
	}
	defer windows.CloseHandle(h) //nolint:errcheck
	if err := windows.AssignProcessToJobObject(g.job, h); err != nil {
		// Common when the child exited before assignment; nothing more to do.
	}
}

// terminate asks the process tree to stop. Windows has no SIGTERM-equivalent
// for arbitrary console processes, so the job (and thus the whole tree) is
// terminated immediately. The supervisor still tracks the stopping state and
// its kill timer as a backstop.
func (g *procGroup) terminate(_ *os.Process) error {
	return g.kill(nil)
}

// kill force-terminates every process in the job.
func (g *procGroup) kill(_ *os.Process) error {
	if g.job != 0 {
		if err := windows.TerminateJobObject(g.job, 1); err != nil {
			// ERROR_INVALID_PARAMETER can occur once the job is empty; treat
			// that as success.
			if err == windows.ERROR_INVALID_PARAMETER {
				return nil
			}
			return err
		}
		return nil
	}
	if g.pid == 0 {
		return nil
	}
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE, false, uint32(g.pid))
	if err != nil {
		return err
	}
	defer windows.CloseHandle(h) //nolint:errcheck
	return windows.TerminateProcess(h, 1)
}

// close releases the job handle. With KILL_ON_JOB_CLOSE this also ensures any
// surviving descendants are terminated.
func (g *procGroup) close() {
	if g.job != 0 {
		_ = windows.CloseHandle(g.job)
		g.job = 0
	}
}

// processAlive reports whether a process with the given pid is still active.
func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h) //nolint:errcheck
	// stillActive is the Win32 STILL_ACTIVE exit code (259).
	const stillActive = 259
	var exitCode uint32
	if err := windows.GetExitCodeProcess(h, &exitCode); err != nil {
		return false
	}
	return exitCode == stillActive
}
