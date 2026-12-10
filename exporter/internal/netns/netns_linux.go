//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

//go:build linux

package netns

import (
	"fmt"
	"path/filepath"
	"sync"
	"syscall"
)

// runtimeDir is where iproute2 bind-mounts named network namespaces.
const runtimeDir = "/run/netns"

// CLONE_NEWNET is the setns(2) flag that selects the network namespace.
const cloneNewNet = syscall.CLONE_NEWNET

// switchMu serializes all setns(2) thread switches.  setns(2) changes the
// namespace of the calling OS thread only, but every goroutine that runs while
// an OS thread is locked inherits the thread's namespace.  Serializing
// enter/restore sequences guarantees that a child process spawned for netns "a"
// can never observe the namespace of a concurrent scrape for netns "b", no
// matter how many scrapes run concurrently.
var switchMu sync.Mutex

// Lock exclusively serializes the calling goroutine's namespace switch against
// other goroutines' switches.  It must be held for the whole enter -> work ->
// restore sequence, together with runtime.LockOSThread.
func Lock() { switchMu.Lock() }

// Unlock releases the namespace switch lock.
func Unlock() { switchMu.Unlock() }

// GetFromName opens the named network namespace under /run/netns.  The caller
// must Close the returned handle.
func GetFromName(name string) (NsHandle, error) {
	fd, err := syscall.Open(filepath.Join(runtimeDir, name), syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("open netns %q: %w", name, err)
	}

	return NsHandle(fd), nil
}

// Get opens a handle to the network namespace of the calling thread.
func Get() (NsHandle, error) {
	fd, err := syscall.Open("/proc/self/ns/net", syscall.O_RDONLY|syscall.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("open current netns: %w", err)
	}

	return NsHandle(fd), nil
}

// Set moves the calling OS thread into the network namespace referenced by the
// handle.  The caller must hold both the package switch lock and an OS thread
// lock (runtime.LockOSThread).
func Set(handle NsHandle) error {
	if _, _, errno := syscall.RawSyscall(
		setnsSyscall(),
		uintptr(int(handle)),
		uintptr(cloneNewNet),
		0,
	); errno != 0 {
		return fmt.Errorf("setns: %w", errno)
	}

	return nil
}

// Close releases the namespace file descriptor.
func (h NsHandle) Close() error {
	if !h.IsOpen() {
		return nil
	}

	if err := syscall.Close(int(h)); err != nil {
		return fmt.Errorf("close netns handle: %w", err)
	}

	return nil
}
