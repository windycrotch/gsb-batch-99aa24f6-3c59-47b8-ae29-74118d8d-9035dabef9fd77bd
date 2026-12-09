# zero

A lightweight TCP long-connection service with heartbeat. The server assigns a
session per accepted connection; the business layer can unicast to one session
or broadcast to all of them, and receives a callback when a connection drops.

## Requirements

Go 1.21+ (standard library only; no external dependencies, builds offline).

## Usage

```go
package main

import (
	"time"

	"github.com/9b9387/zero"
)

func main() {
	host := "127.0.0.1:18787"

	ss, err := zero.NewSocketService(host)
	if err != nil {
		panic(err)
	}

	// hbInterval: period of server->client heartbeat frames (0 disables).
	// hbTimeout:  a connection that receives NO data for this long is
	//             declared offline, removed from the online set and reported
	//             through the disconnect callback exactly once.
	if err := ss.SetHeartBeat(5*time.Second, 2*time.Second); err != nil {
		panic(err)
	}

	ss.RegMessageHandler(handleMessage)
	ss.RegConnectHandler(handleConnect)
	ss.RegDisconnectHandler(handleDisconnect)

	go func() {
		// Broadcast never blocks the caller. A slow or dead peer is
		// disconnected instead of stalling delivery to the others.
		_ = ss.Broadcast(zero.NewMessage(1, []byte("hello everyone")))
	}()

	// Serv blocks until Stop is called and returns the shutdown reason.
	if err := ss.Serv(); err != nil {
		// log and exit
	}
}

func handleMessage(s *zero.Session, msg *zero.Message) {}
func handleConnect(s *zero.Session)                    {}
func handleDisconnect(s *zero.Session, err error)      {}
```

## Delivery and lifecycle guarantees

- **Exactly-once broadcast.** Every session online at the time of a
  `Broadcast` is offered the frame exactly once. Each connection has a single
  dedicated writer goroutine, so frames are never interleaved or duplicated on
  the wire.
- **Non-blocking send.** Outbound data goes through a bounded per-connection
  queue. `Broadcast`/`Unicast` never block indefinitely: a momentarily full
  queue gets a short bounded drain grace, and a peer whose queue stays full (a
  genuine slow/dead consumer) is disconnected rather than stalling the
  broadcaster or other sessions.
- **Safe unicast.** `Unicast` to an unknown or already-closed session returns
  an error instead of blocking or panicking.
- **Real heartbeat/idle timeout.** When `hbTimeout` is set, any received bytes
  (heartbeats included) renew the read deadline; a fully silent connection is
  closed when the timeout fires, fires the disconnect callback exactly once,
  and is removed from the online set (so it stops counting and stops receiving
  broadcasts).
- **Orderly shutdown.** `Stop` stops accepting new connections, closes every
  session, lets in-flight broadcasts and heartbeat goroutines finish, and
  returns within a bounded grace period (3s). The listening port is released
  and immediately reusable. `Stop` is idempotent and safe to call concurrently.

## Tests

`acceptance_test.go` contains local, loopback-only acceptance tests (no
external network):

- 200 connections, 50 broadcast rounds: every session receives every round
  exactly once; per-broadcast P95 <= 50ms and P99 <= 150ms.
- 5 non-reading slow clients under real backpressure: P95 stays <= 200ms while
  healthy sessions keep receiving every message once, and the slow clients are
  evicted.
- 2s idle timeout: a silent client is judged offline within 2-4s, the
  disconnect callback fires exactly once, and the count drops to zero; a
  heartbeating client stays alive and is detected within 4s after going silent.
- Unicast to unknown/dead sessions returns safely.
- Shutdown completes within 3s, closes all sessions, and the port is reusable.

Run them with:

```
go test -race -count=1 ./...
```
