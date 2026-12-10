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

import "runtime"

// setnsSyscall is the per-architecture number of setns(2).  The kernel's
// asm-generic/unistd.h table is shared by all 64-bit and modern 32-bit
// architectures (308); the legacy 32-bit architectures keep their historic
// numbers.
func setnsSyscall() uintptr {
	switch runtime.GOARCH {
	case "arm":
		return 375
	case "386":
		return 346
	default:
		// amd64, arm64, riscv64, loong64, ppc64(le), mips(64), s390x, ...
		return 308
	}
}
