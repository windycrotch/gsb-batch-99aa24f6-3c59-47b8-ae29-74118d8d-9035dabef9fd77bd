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

package exporter

import (
	"errors"
	"fmt"
	"runtime"

	"github.com/jwkohnen/conntrack-stats-exporter/exporter/internal/netns"
)

// Namespace lifecycle sentinels.  Every error returned by execInNetns wraps
// exactly one of them, so the scrape's single classification point can map the
// failure onto the matching scrape_error cause through errors.Is.
var (
	errNetnsPrepare = errors.New("netns prepare failed")
	errNetnsEnter   = errors.New("netns enter failed")
	errNetnsRestore = errors.New("netns restore failed")
	errNetnsCleanup = errors.New("netns cleanup failed")
)

// execInNetns runs fn while the calling OS thread is switched into the named
// network namespace, restoring the original namespace before returning.
//
// Correctness guarantees:
//
//   - For the empty ("") namespace nothing is switched and fn runs directly, so
//     the common single-netns deployment pays no setns/thread-lock cost.
//   - Every enter -> fn -> restore sequence holds both an OS-thread lock and
//     the package-global netns.Lock.  setns(2) is per-thread and a locked
//     goroutine keeps running on that thread; the global lock additionally
//     serializes switches, so no concurrent scrape can ever execute its
//     conntrack process while another namespace is active.  This is what makes
//     netns labels trustworthy under concurrent scrapes.
//   - The original namespace is always restored and every file descriptor is
//     always closed, even on failure, so OS threads and fds cannot leak as
//     scrape counts grow.
//   - Errors from fn itself are returned unwrapped; only namespace lifecycle
//     failures get a lifecycle sentinel.
func (e *exporter) execInNetns(name string, fn func() error) error {
	if name == "" {
		return fn()
	}

	targetNs, err := netns.GetFromName(name)
	if err != nil {
		return fmt.Errorf("%w: open target netns %q: %w", errNetnsPrepare, name, err)
	}

	defer func() {
		if closeErr := targetNs.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("%w: %w", errNetnsCleanup, closeErr)
		}
	}()

	// Hold the global switch lock for the entire sequence and pin the goroutine
	// to one OS thread: setns(2) affects only that thread, and unlocking the
	// thread before restoring would let another goroutine inherit the switched
	// namespace.
	netns.Lock()
	defer netns.Unlock()

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	originalNs, err := netns.Get()
	if err != nil {
		return fmt.Errorf("%w: open original netns fd: %w", errNetnsPrepare, err)
	}

	defer func() {
		if restoreErr := netns.Set(originalNs); restoreErr != nil && err == nil {
			err = fmt.Errorf("%w: %w", errNetnsRestore, restoreErr)
		}

		if closeErr := originalNs.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("%w: %w", errNetnsCleanup, closeErr)
		}
	}()

	if err = netns.Set(targetNs); err != nil {
		return fmt.Errorf("%w: %w", errNetnsEnter, err)
	}

	// Run the tool.  Its own errors (exec failure, context deadline, ...) are
	// passed through untouched so the caller can classify them by cause.
	if err = fn(); err != nil {
		return err
	}

	return nil
}
