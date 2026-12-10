//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

// processMemoryCounters mirrors the Win32 PROCESS_MEMORY_COUNTERS layout.
type processMemoryCounters struct {
	cb                         uint32
	pageFaultCount             uint32
	peakWorkingSetSize         uintptr
	workingSetSize             uintptr
	quotaPeakPagedPoolUsage    uintptr
	quotaPagedPoolUsage        uintptr
	quotaPeakNonPagedPoolUsage uintptr
	quotaNonPagedPoolUsage     uintptr
	pagefileUsage              uintptr
	peakPagefileUsage          uintptr
}

// residentBytes returns the current working set (resident set size) of the
// process via GetProcessMemoryInfo.
func residentBytes() uint64 {
	psapi := syscall.NewLazyDLL("psapi.dll")
	procGetMem := psapi.NewProc("GetProcessMemoryInfo")
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	procGetCurrent := kernel32.NewProc("GetCurrentProcess")

	var pmc processMemoryCounters
	pmc.cb = uint32(unsafe.Sizeof(pmc))
	handle, _, _ := procGetCurrent.Call()
	ret, _, _ := procGetMem.Call(handle, uintptr(unsafe.Pointer(&pmc)), uintptr(pmc.cb))
	if ret == 0 {
		return 0
	}
	return uint64(pmc.workingSetSize)
}
