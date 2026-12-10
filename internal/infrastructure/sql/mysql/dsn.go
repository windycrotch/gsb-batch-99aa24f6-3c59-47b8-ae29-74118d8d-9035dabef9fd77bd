package mysql

import "fmt"

// CreateDSN creates a DSN (Data Source Name) string for MySQL connections.
//
// interpolateParams makes the driver escape and interpolate arguments
// client-side and use the text protocol instead of Prepare/Execute/Close round
// trips for every statement. The service issues many short indexed queries on
// the latency-sensitive create path; the extra round trips materially inflate
// P95 under the per-customer lock queue. All values are still escaped by the
// driver, so injection safety is preserved.
func CreateDSN(address, dbname, user, pass string, readTimeoutSec int, writeTimeoutSec int) string {
	return fmt.Sprintf(
		"%s:%s@tcp(%s)/%s?parseTime=true&interpolateParams=true&readTimeout=%ds&writeTimeout=%ds",
		user,
		pass,
		address,
		dbname,
		readTimeoutSec,
		writeTimeoutSec,
	)
}
