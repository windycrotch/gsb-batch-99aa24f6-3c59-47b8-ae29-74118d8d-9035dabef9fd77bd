//go:build !js
// +build !js

package assert

import "os"

// exit terminates the process with the provided status code.
func exit(code int) {
	os.Exit(code)
}
