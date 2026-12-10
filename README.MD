## <p align="center">Tango - Open Source Golang Pipeline with Backpressure</p>

<p align="center">
  <img src="./image/logo.png" alt="">
</p>

Tango is a multi-stage processing pipeline built to be safely hosted by a
long-running service. It applies real backpressure to the producer when a
stage is slower than the others, isolates per-message failures (one bad
message never kills the process), and supports a graceful, programmatic
shutdown in which every accepted message gets an explicit outcome.

## Guarantees

- **Real backpressure.** Handoffs between stages (and from the producer into
  the first stage) are plain blocking channel sends. When a stage is
  saturated, the upstream side simply blocks — there is no unbounded buffer
  and no timer-based forced re-send. A buffered `Stage.Channel` only caps how
  many messages may pile up at that stage.
- **Per-message error isolation.** A stage returning an error (or panicking)
  fails only that message. The error, the failing stage index and the
  original message are delivered through the accomplished callback; the
  worker keeps processing subsequent messages and the process is never
  terminated.
- **Exactly-once terminal callback.** Every message taken from the producer
  channel triggers the accomplished callback exactly once, either with the
  final result (`err == nil`) or with an error.
- **Graceful stop.** `Stop()` stops accepting new messages immediately.
  Messages already in the pipeline are processed to completion or reported
  with `ErrStopped`; `Start()` returns only after that drain finishes and all
  internal goroutines have exited.
- **Deterministic lifecycle.** `Stop()` is idempotent and safe to call
  concurrently with producer shutdown. Repeated stops, stops before `Start`
  and restarting the same instance after a run are all defined: no panics, no
  deadlocks, no double channel closes. Tango never closes a channel supplied
  by the caller.

## Usage example

```go
package main

import (
    "fmt"
    "time"

    "github.com/usedatabrew/tango"
)

func main() {
    instance := tango.NewTango()

    stages := []tango.Stage{
        {
            Function: func(msg interface{}) (interface{}, error) {
                return msg, nil
            },
        },
        {
            // Workers defaults to 1. Raise it for a stage whose throughput
            // is dominated by waiting (sleeps, network calls); ordering and
            // the exactly-once guarantees are unaffected.
            Workers: 4,
            Function: func(msg interface{}) (interface{}, error) {
                if msg.(int)%10 == 0 {
                    time.Sleep(10 * time.Millisecond)
                }
                return msg, nil
            },
        },
        {
            Function: func(msg interface{}) (interface{}, error) {
                return msg, nil
            },
        },
    }
    instance.SetStages(stages)

    // The caller owns the producer channel and closes it when production
    // ends; Tango never closes it.
    producerChannel := make(chan interface{})
    go func() {
        for i := 0; i < 1_000_000; i++ {
            producerChannel <- i
        }
        close(producerChannel)
    }()

    instance.SetProducerChannel(producerChannel)

    instance.OnProcessed(func(result interface{}, err error) {
        if err != nil {
            // Per-message failure, observable without crashing the process.
            var se *tango.StageError
            if errors.As(err, &se) {
                fmt.Printf("stage %d rejected message %v: %v\n",
                    se.Stage(), se.Message(), err)
            } else {
                fmt.Printf("message failed: %v\n", err) // e.g. tango.ErrStopped
            }
            return
        }
        fmt.Println("message processed", result)
    })

    // Stop can be requested at any time, e.g. from another goroutine when a
    // shutdown signal arrives. It is safe to call multiple times.
    // go func() { time.Sleep(time.Minute); instance.Stop() }()

    // Start blocks until the producer channel is closed (or Stop is
    // requested) and every accepted message has its terminal callback.
    if err := instance.Start(); err != nil {
        panic(err)
    }

    // The instance is reusable: configure a new producer channel and Start
    // again on the same object.
}
```

## Buffered channels

Pass a buffered channel to a stage to absorb bursts. The capacity is the
bound on how much data can accumulate at that stage, which is exactly what
keeps backpressure effective:

```go
stage := tango.Stage{
    Channel: make(chan interface{}, 100),
    Function: func(msg interface{}) (interface{}, error) {
        return msg, nil
    },
}
```

Tango never closes channels you supply. If a stage's `Channel` is nil, Tango
creates an unbuffered internal channel for it on every `Start`, so the same
instance can be restarted without rebuilding stages.

## Accomplished callback

The callback receives the terminal outcome of every message that entered the
pipeline, exactly once. On failure the result is nil and the error is either:

- `*tango.StageError` — a stage rejected (or panicked on) the message; use
  `Stage()` for the 1-based stage index, `Message()` for the rejected input,
  and `errors.Unwrap` for the original error;
- `tango.ErrStopped` — the message was accepted but could not be handed to
  the first stage because `Stop` was requested.

Callbacks may run concurrently when a stage has more than one worker, so the
implementation must be safe for concurrent use.

## Lifecycle reference

| Method      | Behaviour                                                                 |
|-------------|---------------------------------------------------------------------------|
| `Start()`   | Blocks until fully drained; returns `ErrAlreadyRunning` if called twice concurrently, `ErrNoProducer`/`ErrNoStages` for missing configuration. |
| `Stop()`    | Non-blocking, idempotent. Stops intake; in-flight messages drain first.   |
| `Accepted()`| Number of messages taken from the producer channel in the current/last run; equals success + failure callbacks. |
