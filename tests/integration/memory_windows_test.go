//go:build integration && windows
// +build integration,windows

package integration

import (
	"syscall"
	"unsafe"
)

var (
	psapiDLL             = syscall.NewLazyDLL("psapi.dll")
	procGetProcessMemory = psapiDLL.NewProc("GetProcessMemoryInfo")
)

// processMemoryCounters mirrors PROCESS_MEMORY_COUNTERS from psapi.h.
type processMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

// processWorkingSetBytes returns the current working set size (resident
// memory) of the process identified by pid.
func processWorkingSetBytes(pid int) (int64, bool) {
	h, err := syscall.OpenProcess(0x0400|0x0010, false, uint32(pid)) // QUERY_INFORMATION | SYNCHRONIZE
	if err != nil {
		return 0, false
	}
	defer syscall.CloseHandle(h) //nolint:errcheck

	var counters processMemoryCounters
	counters.CB = uint32(unsafe.Sizeof(counters))

	ret, _, _ := procGetProcessMemory.Call(
		uintptr(h),
		uintptr(unsafe.Pointer(&counters)),
		uintptr(counters.CB),
	)
	if ret == 0 {
		return 0, false
	}
	return int64(counters.WorkingSetSize), true
}
