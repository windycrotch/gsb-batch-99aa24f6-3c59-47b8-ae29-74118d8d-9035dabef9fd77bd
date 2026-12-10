//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

// qpcCounter is a high-resolution monotonic counter read directly via
// QueryPerformanceCounter. Go 1.27's time.Since quantization on this particular
// Windows host (coarse/stalled monotonic readings inside tight loops) makes
// time.Now-based per-event percentiles misleading at microsecond scale; the
// raw QPC source the kernel provides is smooth at its 10 MHz frequency.
var (
	qpcDLL       = syscall.NewLazyDLL("kernel32.dll")
	procQPC      = qpcDLL.NewProc("QueryPerformanceCounter")
	procQPCFreq  = qpcDLL.NewProc("QueryPerformanceFrequency")
	qpcFrequency = func() int64 {
		var f int64
		procQPCFreq.Call(uintptr(unsafe.Pointer(&f)))
		if f == 0 {
			f = 10_000_000
		}
		return f
	}()
)

// nowNanos returns a monotonic timestamp in nanoseconds from QPC.
func nowNanos() int64 {
	var c int64
	procQPC.Call(uintptr(unsafe.Pointer(&c)))
	return c * 1_000_000_000 / qpcFrequency
}
