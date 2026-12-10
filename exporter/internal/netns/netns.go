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

// Package netns is a minimal, stdlib-only replacement for the subset of
// github.com/vishvananda/netns that this exporter uses.  It wraps the
// setns(2), openat2/open(2) and close(2) system calls against network
// namespace handles in /run/netns (or any other bind-mounted nsfs file).
package netns

// NsHandle is a handle to a network namespace. It is implemented as the file
// descriptor returned by opening the namespace file, mirroring the semantics
// of the upstream library's type of the same name.
type NsHandle int

// IsOpen reports whether the handle refers to an open file descriptor.
func (h NsHandle) IsOpen() bool { return int(h) >= 0 }
