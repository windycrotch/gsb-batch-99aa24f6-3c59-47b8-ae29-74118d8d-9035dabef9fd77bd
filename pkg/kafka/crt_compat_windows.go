//go:build windows && cgo

package kafka

// Windows CRT link compatibility for the prebuilt librdkafka_windows.a vendored
// by confluent-kafka-go v1.9.3-RC3. That archive references the msvcrt-style
// dllimport slots __imp__vsnprintf and __imp__vsnprintf_s, which UCRT-based
// MinGW toolchains do not provide under those exact names. The C preamble
// below defines the two slots as data symbols pointing at local forwarding
// functions backed by the UCRT vsnprintf, so every binary/test importing
// pkg/kafka links with a plain go build / go test on Windows. The shim is
// local to this package and does not add a second CRT import library (which
// would interpose malloc/free and corrupt DuckDB-linked test binaries).

/*
#include <stdarg.h>
#include <stddef.h>

extern int vsnprintf(char *s, size_t n, const char *fmt, va_list ap);

static int kaflow_vsnprintf_compat(char *s, size_t n, const char *fmt, va_list ap) {
	return vsnprintf(s, n, fmt, ap);
}

// librdkafka calls the secure five-argument form with count == (size_t)-1.
static int kaflow_vsnprintf_s_compat(char *s, size_t sizeOfBuffer, size_t count,
		const char *fmt, va_list ap) {
	(void)count;
	if (s == NULL || sizeOfBuffer == 0) {
		return -1;
	}
	return vsnprintf(s, sizeOfBuffer, fmt, ap);
}

void *__imp__vsnprintf = (void *)kaflow_vsnprintf_compat;
void *__imp__vsnprintf_s = (void *)kaflow_vsnprintf_s_compat;
*/
import "C"
