//go:build !windows

package cmd

import (
	"github.com/fvbock/endless"
	"github.com/gin-gonic/gin"
)

// listenAndServe keeps the production listener (fvbock/endless provides
// zero-downtime restart via POSIX signals) on Linux/macOS — including the
// Docker image built from this repository.
func listenAndServe(address string, g *gin.Engine) error {
	return endless.ListenAndServe(address, g)
}
