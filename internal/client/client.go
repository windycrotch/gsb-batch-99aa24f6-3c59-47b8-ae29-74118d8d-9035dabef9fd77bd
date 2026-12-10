// Package client is a minimal TCP client for the room gateway, speaking
// the existing CommandMessage frame format. It is used by the stress tool
// and the integration tests.
package client

import (
    "fmt"
    "io"
    "net"
    "time"

    "github.com/dualface/go-gbc/gbc/impl"
)

const (
    CmdJoin  = 1
    CmdLeave = 2
    CmdSay   = 3
)

// Client is a single TCP connection to the gateway.
type Client struct {
    conn net.Conn
}

// Dial connects to the gateway at addr.
func Dial(addr string) (*Client, error) {
    conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
    if err != nil {
        return nil, err
    }
    return &Client{conn: conn}, nil
}

// Close closes the underlying connection.
func (c *Client) Close() error {
    return c.conn.Close()
}

// Send sends a CommandMessage frame.
func (c *Client) Send(mainCmd, subCmd uint16, data []byte) error {
    frame := impl.NewCommandMessageFromData(mainCmd, subCmd, impl.CommandMessageClangType, data).GenBytes()
    c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
    for len(frame) > 0 {
        n, err := c.conn.Write(frame)
        if err != nil {
            return err
        }
        frame = frame[n:]
    }
    return nil
}

// Recv reads exactly one CommandMessage frame.
func (c *Client) Recv(timeout time.Duration) (*impl.CommandMessage, error) {
    c.conn.SetReadDeadline(time.Now().Add(timeout))

    header := make([]byte, impl.CommandMessageHeaderLen)
    if _, err := io.ReadFull(c.conn, header); err != nil {
        return nil, err
    }

    msg, err := impl.NewCommandMessageFromHeaderBuf(header)
    if err != nil {
        return nil, err
    }

    buf := make([]byte, msg.RemainsBytes())
    if _, err := io.ReadFull(c.conn, buf); err != nil {
        return nil, err
    }
    if _, err := msg.WriteBytes(buf); err != nil {
        return nil, err
    }
    return msg, nil
}

// Join joins a room and waits for the JOIN_OK reply.
func (c *Client) Join(room string) error {
    if err := c.Send(CmdJoin, 0, []byte(room)); err != nil {
        return err
    }
    msg, err := c.Recv(5 * time.Second)
    if err != nil {
        return err
    }
    if msg.MainCmdId() != CmdJoin || msg.SubCmdId() != 0 {
        return fmt.Errorf("join rejected: %s", string(msg.DataBytes()))
    }
    return nil
}

// Leave leaves the current room and waits for the LEAVE_OK reply.
func (c *Client) Leave() error {
    if err := c.Send(CmdLeave, 0, nil); err != nil {
        return err
    }
    msg, err := c.Recv(5 * time.Second)
    if err != nil {
        return err
    }
    if msg.MainCmdId() != CmdLeave || msg.SubCmdId() != 0 {
        return fmt.Errorf("leave rejected")
    }
    return nil
}

// Say broadcasts payload to the current room.
func (c *Client) Say(payload []byte) error {
    return c.Send(CmdSay, 0, payload)
}
