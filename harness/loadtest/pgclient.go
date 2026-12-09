package main

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

// pgClient is a minimal PostgreSQL v3.0 client supporting the simple query
// protocol. It is intentionally dependency-free so the load harness builds
// with the standard library only.
type pgClient struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialPG(addr string, timeout time.Duration) (*pgClient, error) {
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	// Bound the whole handshake (Startup + auth/Ready) so a wedged proxy
	// can never block a load goroutine forever.
	_ = c.SetDeadline(time.Now().Add(timeout))
	cl := &pgClient{conn: c, r: bufio.NewReader(c)}
	if err := cl.handshake(); err != nil {
		c.Close()
		return nil, err
	}
	_ = c.SetDeadline(time.Time{})
	return cl, nil
}

// handshake sends a StartupMessage and consumes the authentication/parameter
// exchange until ReadyForQuery.
func (c *pgClient) handshake() error {
	// StartupMessage: length(4) + protocol(4)=196608 + key/value pairs + \0.
	var body []byte
	body = append(body, 'u', 's', 'e', 'r', 0)
	body = append(body, "loadtest"...)
	body = append(body, 0)
	body = append(body, 'd', 'a', 't', 'a', 'b', 'a', 's', 'e', 0)
	body = append(body, "loadtest"...)
	body = append(body, 0)
	body = append(body, 0) // terminating zero for the key/value list

	msg := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(msg[0:4], uint32(8+len(body)))
	binary.BigEndian.PutUint32(msg[4:8], 196608) // protocol 3.0
	copy(msg[8:], body)
	if _, err := c.conn.Write(msg); err != nil {
		return err
	}

	for {
		mt, body, err := c.readMsg()
		if err != nil {
			return err
		}
		switch mt {
		case 'R': // Authentication
			if len(body) >= 4 {
				authType := binary.BigEndian.Uint32(body[:4])
				if authType != 0 {
					return fmt.Errorf("unsupported auth type %d in harness", authType)
				}
			}
		case 'E':
			return fmt.Errorf("startup error: %s", extractErrField(body, 'M'))
		case 'Z':
			return nil
		}
	}
}

// Query runs a simple query and drains the response until ReadyForQuery.
// It returns the elapsed time and a non-nil error if the backend/proxy
// returned an ErrorResponse or the connection broke.
func (c *pgClient) Query(sql string, deadline time.Duration) (time.Duration, error) {
	if deadline > 0 {
		_ = c.conn.SetDeadline(time.Now().Add(deadline))
		defer c.conn.SetDeadline(time.Time{})
	}

	q := []byte(sql)
	msg := make([]byte, 1+4+len(q)+1)
	msg[0] = 'Q'
	binary.BigEndian.PutUint32(msg[1:5], uint32(4+len(q)+1))
	copy(msg[5:], q)
	msg[len(msg)-1] = 0

	start := time.Now()
	if _, err := c.conn.Write(msg); err != nil {
		return time.Since(start), err
	}

	var errMsg string
	for {
		mt, body, err := c.readMsg()
		if err != nil {
			return time.Since(start), err
		}
		switch mt {
		case 'E':
			errMsg = extractErrField(body, 'M')
		case 'Z':
			d := time.Since(start)
			if errMsg != "" {
				return d, fmt.Errorf("pg error: %s", errMsg)
			}
			return d, nil
		}
	}
}

func (c *pgClient) Close() error { return c.conn.Close() }

func (c *pgClient) readMsg() (byte, []byte, error) {
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(c.r, hdr); err != nil {
		return 0, nil, err
	}
	mt := hdr[0]
	length := int(binary.BigEndian.Uint32(hdr[1:5]))
	if length < 4 {
		return mt, nil, fmt.Errorf("bad message length %d", length)
	}
	body := make([]byte, length-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(c.r, body); err != nil {
			return mt, nil, err
		}
	}
	return mt, body, nil
}

func extractErrField(body []byte, want byte) string {
	for i := 0; i < len(body); {
		fieldType := body[i]
		i++
		if fieldType == 0 {
			break
		}
		end := i
		for end < len(body) && body[end] != 0 {
			end++
		}
		if fieldType == want {
			return string(body[i:end])
		}
		i = end + 1
	}
	return "unknown error"
}

// latencyStats collects samples and computes percentiles.
type latencyStats struct {
	samples []float64 // milliseconds
	errs    int64
}

func (l *latencyStats) add(d time.Duration, err error) {
	if err != nil {
		l.errs++
		return
	}
	l.samples = append(l.samples, float64(d.Microseconds())/1000.0)
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}
