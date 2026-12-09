package core

/**
 * server.go - server
 *
 * @author Illarion Kovalchuk
 * @author Yaroslav Pogrebnyak <yyyaroslav@gmail.com>
 */

import (
	"github.com/yyyar/gobetween/config"
)

/**
 * Server interface
 */
type Server interface {

	/**
	 * Start server
	 */
	Start() error

	/**
	 * Stop accepting new connections and gracefully drain
	 * established ones. Returns immediately, shutdown
	 * completes in background.
	 */
	Stop()

	/**
	 * Get server configuration
	 */
	Cfg() config.Server
}
