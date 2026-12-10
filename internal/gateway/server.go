// Package gateway implements a room-based game gateway on top of gbc.
//
// Protocol (carried in the existing CommandMessage frame format, unchanged):
//
//	mainCmd 1 (join):  data = room name. Reply: mainCmd 1, subCmd 0 = OK, 1 = ERR.
//	mainCmd 2 (leave): leave the current room. Reply: mainCmd 2, subCmd 0 = OK.
//	mainCmd 3 (say):   data = payload, broadcast as-is to every connection
//	                   currently in the same room (mainCmd 3, subCmd 0).
//
// A connection belongs to at most one room at a time. Disconnects and
// leaves remove the connection from its room, so room membership always
// reflects connections that are actually online.
package gateway

import (
    "fmt"
    "net"
    "strings"
    "sync"

    "github.com/dualface/go-cli-colorlog"
    "github.com/dualface/go-gbc/gbc"
    "github.com/dualface/go-gbc/gbc/impl"
)

const (
    CmdJoin  = 1
    CmdLeave = 2
    CmdSay   = 3

    SubOK  = 0
    SubErr = 1
)

// Server is a room-based broadcast gateway.
type Server struct {
    CM *impl.BasicConnectionManager

    mu    sync.Mutex
    rooms map[string]*impl.BasicConnectionGroup
}

// NewServer creates a gateway server with its own connection manager.
func NewServer() *Server {
    s := &Server{
        CM:    impl.NewBasicConnectionManager(),
        rooms: make(map[string]*impl.BasicConnectionGroup),
    }

    s.CM.OnConnect(func(rawConn net.Conn) gbc.Connection {
        return impl.NewBasicConnection(rawConn, impl.NewCommandMessageInputFilter())
    })
    s.CM.DefaultGroup.OnRawMessage(s.handleMessage)
    return s
}

// Start begins accepting connections and blocks until Stop is called and
// the drain completes.
func (s *Server) Start(l net.Listener) error {
    return s.CM.Start(l)
}

// Stop initiates a graceful, idempotent shutdown.
func (s *Server) Stop() {
    s.CM.Stop()
}

// RoomCount returns the number of connections currently in a room.
func (s *Server) RoomCount(room string) int {
    s.mu.Lock()
    g, ok := s.rooms[room]
    s.mu.Unlock()
    if !ok {
        return 0
    }
    return g.ConnCount()
}

// RoomCounts snapshots the online count of every room.
func (s *Server) RoomCounts() map[string]int {
    s.mu.Lock()
    rooms := make([]*impl.BasicConnectionGroup, 0, len(s.rooms))
    names := make([]string, 0, len(s.rooms))
    for name, g := range s.rooms {
        names = append(names, name)
        rooms = append(rooms, g)
    }
    s.mu.Unlock()

    counts := make(map[string]int, len(rooms))
    for i, g := range rooms {
        counts[names[i]] = g.ConnCount()
    }
    return counts
}

// message handling

func (s *Server) handleMessage(m gbc.RawMessage) error {
    env, ok := m.(impl.RawMessageEnvelope)
    if !ok {
        return nil
    }
    msg, ok := env.Msg.(*impl.CommandMessage)
    if !ok {
        return nil
    }

    conn := env.From
    switch msg.MainCmdId() {
    case CmdJoin:
        s.join(conn, strings.TrimSpace(string(msg.DataBytes())))
    case CmdLeave:
        s.leave(conn)
    case CmdSay:
        s.say(conn, msg.DataBytes())
    default:
        clog.PrintWarn("unknown command %d from connection", msg.MainCmdId())
    }
    return nil
}

func (s *Server) join(conn gbc.Connection, room string) {
    if room == "" {
        s.reply(conn, CmdJoin, SubErr, "empty room name")
        return
    }

    // a connection can only be in one room: leave the current room first
    s.leaveCurrent(conn)

    g := s.room(room)
    if err := g.Add(conn); err != nil {
        s.reply(conn, CmdJoin, SubErr, fmt.Sprintf("join failed: %s", err))
        return
    }
    s.reply(conn, CmdJoin, SubOK, room)
}

func (s *Server) leave(conn gbc.Connection) {
    s.leaveCurrent(conn)
    s.reply(conn, CmdLeave, SubOK, "")
}

func (s *Server) say(conn gbc.Connection, data []byte) {
    g := groupOf(conn)
    if g == nil || g == s.CM.DefaultGroup {
        s.reply(conn, CmdSay, SubErr, "not in a room")
        return
    }

    // build the frame once, deliver to every current member of the room
    frame := impl.NewCommandMessageFromData(CmdSay, SubOK, impl.CommandMessageClangType, data).GenBytes()
    g.BroadcastWrite(frame)
}

// helpers

func (s *Server) room(name string) *impl.BasicConnectionGroup {
    s.mu.Lock()
    defer s.mu.Unlock()

    g, ok := s.rooms[name]
    if ok {
        return g
    }

    g = impl.NewBasicConnectionGroup("room:"+name, nil)
    g.OnRawMessage(s.handleMessage)
    g.Start()
    s.CM.AddGroup(g)
    s.rooms[name] = g
    return g
}

func (s *Server) leaveCurrent(conn gbc.Connection) {
    if g := groupOf(conn); g != nil {
        g.Remove(conn)
    }
}

func (s *Server) reply(conn gbc.Connection, mainCmd int, subCmd int, text string) {
    frame := impl.NewCommandMessageFromData(uint16(mainCmd), uint16(subCmd), impl.CommandMessageClangType, []byte(text)).GenBytes()
    conn.Write(frame)
}

func groupOf(conn gbc.Connection) *impl.BasicConnectionGroup {
    if gc, ok := conn.(interface{ Group() *impl.BasicConnectionGroup }); ok {
        return gc.Group()
    }
    return nil
}
