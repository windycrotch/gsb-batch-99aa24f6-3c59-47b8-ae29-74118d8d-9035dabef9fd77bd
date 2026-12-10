//go:build js
// +build js

package assert

// exit is a no-op under gopherjs where os.Exit is unavailable.
func exit(code int) {}
