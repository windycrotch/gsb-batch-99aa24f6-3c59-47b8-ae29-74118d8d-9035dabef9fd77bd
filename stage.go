package tango

// Stage describes one processing step of the pipeline.
//
// Channel is the queue feeding the stage. It may be nil, in which case Tango
// creates an unbuffered channel on Start. A buffered channel absorbs spikes;
// its capacity is the only bound on how much data can pile up at that stage,
// which is what makes backpressure real: once the channel is full, the
// upstream stage (and ultimately the producer) blocks instead of accumulating
// data without limit. Tango never closes a channel supplied by the caller.
//
// Function processes one message and returns the value handed to the next
// stage. A non-nil error fails only that message: it is reported through the
// accomplished callback and processing continues with the next message. A
// panicking function is recovered the same way, so one bad message can never
// kill the process. A nil Function passes the message through unchanged.
//
// Workers optionally sets the number of concurrent processing goroutines for
// the stage. It defaults to 1, which means strictly one processing goroutine
// per stage. Raise it for stages whose throughput is dominated by waiting
// (network calls, sleeps) when a single goroutine cannot meet the throughput
// budget; the ordering and exactly-once guarantees are unaffected.
type Stage struct {
	Channel  chan interface{}
	Function func(interface{}) (interface{}, error)
	Workers  int
}

// AccomplishedCallback is the terminal outcome of a message that entered the
// pipeline. It is invoked exactly once per accepted message:
//   - err == nil: the message passed every stage; result is the last stage's
//     output.
//   - err != nil: some stage rejected (or panicked on) the message; result is
//     nil and err wraps the failing stage index and the original error.
//
// Callbacks may run concurrently from different stage workers, so an
// implementation must be safe for concurrent use.
type AccomplishedCallback func(result interface{}, err error)
