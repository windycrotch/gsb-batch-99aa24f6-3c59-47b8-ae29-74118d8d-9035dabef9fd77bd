package hnet

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"sync"

	"github.com/hexis-revival/go-raknet"
	"github.com/hexis-revival/hexagon/common"
)

const HNET_PACKET_SIZE = 9

// maxFramePayload guards against absurd length prefixes on stream transports.
// RakNet datagrams and replay packs can be large, so the limit is generous.
const maxFramePayload = 32 << 20

type HNetServer struct {
	Players  PlayerCollection
	State    *common.State
	Listener *raknet.Listener
	Logger   *common.Logger
	Host     string
	Port     int

	// presenceMu serializes multi-step presence/relationship transitions
	// (account claim on login, spectate edge changes and session teardown).
	// It is never held while performing network writes. Lock order is
	// presenceMu -> PlayerCollection.mu.
	presenceMu sync.Mutex

	// PlaytimeSink, when set, receives settled playing seconds per user and
	// overrides the database update. It is a test/integration seam; the
	// production path leaves it nil and persists via common.UpdatePlaytime.
	PlaytimeSink func(userId uint32, seconds int)
}

func NewServer(host string, port int, logger *common.Logger, state *common.State) *HNetServer {
	return &HNetServer{
		Players: NewPlayerCollection(),
		Logger:  logger,
		State:   state,
		Host:    host,
		Port:    port,
	}
}

// ClaimSession atomically registers p as the current session for its account
// and returns the session that previously held the account (or nil). The
// caller is responsible for tearing the returned session down.
func (server *HNetServer) ClaimSession(player *Player) *Player {
	server.presenceMu.Lock()
	defer server.presenceMu.Unlock()

	oldSession := server.Players.ByID(player.Info.Id)

	if oldSession == player {
		return nil
	}

	server.Players.Add(player)
	return oldSession
}

// RecordPlaytime persists a settled playing segment. Calls with zero seconds
// are ignored. The sink seam is used by tests; otherwise the value is written
// to the database when a State is configured.
func (server *HNetServer) RecordPlaytime(userId uint32, seconds int) {
	if seconds <= 0 {
		return
	}

	if server.PlaytimeSink != nil {
		server.PlaytimeSink(userId, seconds)
		return
	}

	if server.State == nil || server.State.Database == nil {
		return
	}

	if err := common.UpdatePlaytime(int(userId), seconds, server.State); err != nil {
		if server.Logger != nil {
			server.Logger.Errorf("Failed to update playtime for user %d: %s", userId, err)
		}
	}
}

func (server *HNetServer) Serve() {
	// Set hexis protocol version
	raknet.SetProtocolVersion(6)

	bind := fmt.Sprintf("%s:%d", server.Host, server.Port)
	listener, err := raknet.Listen(bind)

	if err != nil {
		server.Logger.Errorf("Failed to listen on %s: '%s'", bind, err)
		return
	}

	defer listener.Close()

	server.Logger.Infof("Listening on %s", listener.Addr())
	server.Listener = listener

	for {
		conn, err := listener.Accept()
		if err != nil {
			server.Logger.Errorf("Failed to accept connection: %s", err)
			continue
		}

		go server.HandleConnection(conn)
	}
}

func (server *HNetServer) HandleConnection(conn net.Conn) {
	logger := common.CreateLogger(
		conn.RemoteAddr().String(),
		server.Logger.GetLevel(),
	)

	player := &Player{
		Conn:       conn,
		Logger:     logger,
		Server:     server,
		Info:       NewUserInfo(),
		Stats:      NewUserStats(),
		Spectators: NewPlayerCollection(),
	}

	player.OnConnect()
	defer server.CloseConnection(player)

	reader := newFrameReader(conn)

	for {
		packetId, packetData, err := reader.ReadFrame()

		if err != nil {
			if err != io.EOF {
				player.Logger.Debugf("Error receiving data: %s", err)
			}
			break
		}

		handler, ok := Handlers[packetId]

		if !ok {
			player.Logger.Warningf("Unknown packetId: %d -> '%s'", packetId, common.FormatBytes(packetData))
			continue
		}

		stream := common.NewIOStream(packetData, binary.BigEndian)

		// Isolate handler panics to the packet: a single malformed packet must
		// not tear down the whole connection, and the deferred cleanup still
		// runs when the read loop exits.
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					player.Logger.Errorf("Panic handling packet '%d': '%s'", packetId, recovered)
					player.Logger.Debug(string(debug.Stack()))
				}
			}()

			if err := handler(stream, player); err != nil {
				player.Logger.Errorf("Error handling packet '%d': %s", packetId, err)
			}
		}()
	}
}

func (server *HNetServer) CloseConnection(player *Player) {
	if recovered := recover(); recovered != nil {
		server.Logger.Errorf("Panic: '%s'", recovered)
		server.Logger.Debug(string(debug.Stack()))
	}

	player.OnDisconnect()
}

// frameReader reassembles the 9-byte framed protocol from any net.Conn.
//
// RakNet connections deliver one complete protocol message per ReadPacket
// call; stream transports (TCP, net.Pipe in tests) may deliver partial or
// coalesced frames, so bytes are accumulated and frames parsed sequentially.
type frameReader struct {
	conn    net.Conn
	buffer  []byte
	scratch [32 * 1024]byte
}

// packetReader is implemented by the RakNet connection and returns one
// complete inbound message without a fixed-size read buffer.
type packetReader interface {
	ReadPacket() ([]byte, error)
}

func newFrameReader(conn net.Conn) *frameReader {
	return &frameReader{conn: conn}
}

func (reader *frameReader) ReadFrame() (uint32, []byte, error) {
	for {
		if len(reader.buffer) >= HNET_PACKET_SIZE {
			magicByte := reader.buffer[0]
			packetId := binary.BigEndian.Uint32(reader.buffer[1:5])
			packetSize := binary.BigEndian.Uint32(reader.buffer[5:9])

			if magicByte != 0x87 {
				return 0, nil, fmt.Errorf("invalid magic byte: %d", magicByte)
			}

			if uint64(packetSize) > maxFramePayload {
				return 0, nil, fmt.Errorf("packet size %d exceeds limit", packetSize)
			}

			frameLength := HNET_PACKET_SIZE + int(packetSize)

			if len(reader.buffer) >= frameLength {
				packetData := make([]byte, packetSize)
				copy(packetData, reader.buffer[HNET_PACKET_SIZE:frameLength])

				reader.buffer = reader.buffer[frameLength:]
				if len(reader.buffer) == 0 {
					reader.buffer = nil
				}

				return packetId, packetData, nil
			}
		}

		// Need more bytes. Prefer the message-oriented RakNet API when present.
		if messageReader, ok := reader.conn.(packetReader); ok {
			message, err := messageReader.ReadPacket()
			if err != nil {
				return 0, nil, err
			}

			if len(message) > 0 {
				reader.buffer = append(reader.buffer, message...)
			}

			continue
		}

		n, err := reader.conn.Read(reader.scratch[:])
		if n > 0 {
			reader.buffer = append(reader.buffer, reader.scratch[:n]...)
		}

		if err != nil {
			return 0, nil, err
		}
	}
}
