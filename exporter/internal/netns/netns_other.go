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

//go:build !linux

package netns

import (
	"errors"
	"runtime"
)

// errUnsupported is returned by every namespace operation on platforms that
// have no Linux network namespace support.  The exporter only targets Linux in
// production; these stubs exist so the package and its tests still compile on
// developer workstations and CI runners running another OS.
var errUnsupported = errors.New("network namespaces are only supported on linux; running on " + runtime.GOOS)

// Lock is a no-op on non-Linux platforms.
func Lock() {}

// Unlock is a no-op on non-Linux platforms.
func Unlock() {}

// GetFromName fails on non-Linux platforms.
func GetFromName(string) (NsHandle, error) { return -1, errUnsupported }

// Get fails on non-Linux platforms.
func Get() (NsHandle, error) { return -1, errUnsupported }

// Set fails on non-Linux platforms.
func Set(NsHandle) error { return errUnsupported }

// Close is a no-op on non-Linux platforms.
func (NsHandle) Close() error { return nil }
