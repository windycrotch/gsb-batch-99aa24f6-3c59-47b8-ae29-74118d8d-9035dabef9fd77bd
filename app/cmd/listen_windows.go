//go:build windows

package cmd

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// listenAndServe is the Windows-local verification listener. fvbock/endless
// references POSIX signals (SIGUSR1/SIGUSR2/SIGTSTP, syscall.Kill) that do
// not exist on Windows, so the package cannot compile natively there. The
// request path, Gin engine, middleware, DAL and transactions are identical to
// the Linux production build; only the process supervisor differs.
func listenAndServe(address string, g *gin.Engine) error {
	srv := &http.Server{
		Addr:    address,
		Handler: g,
	}
	return srv.ListenAndServe()
}
