package zero

const (
	// STUnknown Unknown
	STUnknown = iota
	// STInited Inited
	STInited
	// STRunning Running
	STRunning
	// STStopping is the transitional state while shutdown is in progress:
	// no new connections are accepted.
	STStopping
	// STStop Stop
	STStop
)

const (
	// MsgHeartbeat heartbeat
	MsgHeartbeat = iota
)
