package hnet

import (
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"sync"
	"time"

	"github.com/hexis-revival/hexagon/common"
)

// maxPlaytimeSettlementSeconds caps a single playing-segment accrual at
// five hours, matching the original behaviour.
const maxPlaytimeSettlementSeconds = 3600 * 5

// spectateLeave is a queued notification to send after relationship state
// has been mutated outside the global lock.
type spectateLeave struct {
	host   *Player
	userId uint32
}

type Player struct {
	Conn       net.Conn
	Logger     *common.Logger
	Server     *HNetServer
	Client     *ClientInfo
	Info       *UserInfo
	Stats      *UserStats
	Host       *Player
	Spectators PlayerCollection

	// writeMu serializes every frame written to this connection. Multiple
	// goroutines (per-connection handlers and cross-player broadcasts) can
	// write to the same Player concurrently; without this lock protocol
	// frames could interleave on stream transports.
	writeMu sync.Mutex

	// statusMu guards Stats.Status replacement and the playtime segment
	// accounting anchor so status transitions and disconnect settlement can
	// never double-count the same playing interval.
	statusMu sync.RWMutex

	// teardownOnce guarantees the session is detached from the online set and
	// the relationship graph exactly once, no matter how many paths trigger
	// cleanup (read-loop exit, explicit CloseConnection, duplicate-login
	// eviction and the deferred server cleanup).
	teardownOnce sync.Once
}

func (player *Player) Send(data []byte) error {
	player.Logger.Verbosef("<- %s", common.FormatBytes(data))

	player.writeMu.Lock()
	defer player.writeMu.Unlock()

	_, err := player.Conn.Write(data)
	return err
}

func (player *Player) Receive() ([]byte, error) {
	buffer := make([]byte, 1024*1024)
	n, err := player.Conn.Read(buffer)

	if err != nil {
		return nil, err
	}

	buffer = buffer[:n]
	player.Logger.Verbosef("-> %s", common.FormatBytes(buffer))
	return buffer, nil
}

func (player *Player) OnConnect() {
	player.Logger.Debug("-> Connected")
}

// OnDisconnect performs the one-time full detachment of this session:
// identity-safe removal from the online set, bidirectional cleanup of every
// spectating relationship (both as spectator and as host), departure
// broadcast and transport close. It is safe to call concurrently and repeatedly.
func (player *Player) OnDisconnect() {
	player.teardownOnce.Do(player.teardown)
}

func (player *Player) teardown() {
	server := player.Server

	// Close the final playing segment first; this synchronizes with any
	// status transition still in flight on this connection's handler.
	player.settlePlayingTime()

	var leaveNotifications []spectateLeave
	var quitId uint32

	if server != nil {
		server.presenceMu.Lock()

		// 1. Remove from the global online set. Remove is identity conditional:
		//    if this session was already replaced by a duplicate login, the map
		//    now points at the new session and this is a no-op.
		server.Players.Remove(player)

		if player.Info != nil {
			quitId = player.Info.Id
		}

		// 2. This player was a spectator: detach the edge from the host and
		//    queue a STOP_SPECTATING notification for the host.
		if player.Host != nil {
			host := player.Host
			player.Host = nil
			host.Spectators.Remove(player)

			if player.Info != nil {
				leaveNotifications = append(leaveNotifications, spectateLeave{
					host:   host,
					userId: player.Info.Id,
				})
			}
		}

		// 3. This player was a host: atomically clear its spectator set and
		//    reset every spectator's Host pointer so nobody keeps a dangling
		//    reference to the gone session.
		spectators := player.Spectators.Drain()

		for _, spectator := range spectators {
			if spectator != nil && spectator.Host == player {
				spectator.Host = nil
			}
		}

		server.presenceMu.Unlock()
	} else {
		// Defensive path for Players constructed without a server.
		if player.Info != nil {
			quitId = player.Info.Id
		}

		if player.Host != nil {
			host := player.Host
			player.Host = nil
			host.Spectators.Remove(player)
			leaveNotifications = append(leaveNotifications, spectateLeave{
				host:   host,
				userId: player.Info.Id,
			})
		}

		for _, spectator := range player.Spectators.Drain() {
			if spectator != nil && spectator.Host == player {
				spectator.Host = nil
			}
		}
	}

	// 4. Tell former hosts that this spectator is gone. State is already
	//    consistent; a failed write just means the host transport is gone too
	//    and its own teardown will reap the rest.
	for _, leave := range leaveNotifications {
		response := &SpectateRequest{UserId: leave.userId}
		_ = leave.host.SendPacket(SERVER_STOP_SPECTATING, response)
	}

	// 5. Announce the departure to everyone still online. Recipients with the
	//    same account id are skipped: after a duplicate-login kick the
	//    replacement session already owns that id and must not receive a QUIT
	//    for its own account.
	if quitId != 0 && server != nil {
		quit := &QuitResponse{UserId: quitId}

		for _, recipient := range server.Players.All() {
			if recipient == nil || recipient.Info == nil {
				continue
			}

			if recipient.Info.Id == quitId {
				continue
			}

			recipient.LogOutgoingPacket(SERVER_USER_QUIT, quit)
			_ = recipient.SendPacket(SERVER_USER_QUIT, quit)
		}
	}

	// 6. Close the transport so the connection read loop unblocks and exits.
	if player.Conn != nil {
		_ = player.Conn.Close()
	}

	addr := ""
	if player.Conn != nil {
		addr = player.Conn.RemoteAddr().String()
	}

	player.Logger.Infof("Disconnected -> <%s>", addr)
}

// CloseConnection revokes the session on the wire (best effort) and runs the
// full idempotent detachment. It is the explicit entry point used by login
// failures, middleware and duplicate-login eviction.
func (player *Player) CloseConnection() {
	_ = player.RevokeLogin()
	player.OnDisconnect()
}

func (player *Player) LogIncomingPacket(packetId uint32, packet Serializable) {
	if packet == nil {
		player.Logger.Debugf("-> %d: nil", packetId)
		return
	}

	player.Logger.Debugf("-> %d: %s", packetId, packet.String())
}

func (player *Player) LogOutgoingPacket(packetId uint32, packet Serializable) {
	if packet == nil {
		player.Logger.Debugf("<- %d: nil", packetId)
		return
	}

	player.Logger.Debugf("<- %d: %s", packetId, packet.String())
}

func (player *Player) SendPacketData(packetId uint32, data []byte) error {
	stream := common.NewIOStream([]byte{}, binary.BigEndian)
	stream.WriteU8(0x87)
	stream.WriteU32(packetId)
	stream.WriteU32(uint32(len(data)))
	stream.Write(data)
	return player.Send(stream.Get())
}

func (player *Player) SendPacket(packetId uint32, packet Serializable) error {
	player.LogOutgoingPacket(packetId, packet)
	stream := common.NewIOStream([]byte{}, binary.BigEndian)
	packet.Serialize(stream)
	return player.SendPacketData(packetId, stream.Get())
}

func (player *Player) IsAuthenticated() bool {
	return player.Info.Id != 0 || player.Info.Name != ""
}

// CurrentStatus returns the latest applied status under the status lock. The
// returned Status is treated as immutable once published.
func (player *Player) CurrentStatus() *Status {
	player.statusMu.RLock()
	defer player.statusMu.RUnlock()

	if player.Stats == nil {
		return nil
	}

	return player.Stats.Status
}

// ApplyStatus installs a status update in chronological order.
//
// A status whose LastChanged is older than the currently installed one is a
// late/out-of-order update and is discarded without replacing the current
// state or touching playtime. When the previous status was ACTION_PLAYING,
// the elapsed playing segment is settled exactly once through the server
// playtime sink before the new status becomes current.
//
// Returns false when the update was rejected as stale.
func (player *Player) ApplyStatus(next *Status) bool {
	if next == nil || player.Stats == nil {
		return false
	}

	player.statusMu.Lock()
	current := player.Stats.Status

	if current != nil && !next.LastChanged.IsZero() && !current.LastChanged.IsZero() {
		if next.LastChanged.Before(current.LastChanged) {
			player.statusMu.Unlock()
			player.Logger.Debugf(
				"Discarding out-of-order status action=%d for user %d (current action=%d)",
				next.Action, player.Info.Id, current.Action,
			)
			return false
		}
	}

	settleSeconds := 0

	if current != nil && current.Action == ACTION_PLAYING {
		end := next.LastChanged
		if end.IsZero() {
			end = time.Now()
		}

		elapsed := end.Sub(current.LastChanged)
		if elapsed < 0 {
			elapsed = 0
		}

		settleSeconds = int(math.Min(elapsed.Seconds(), float64(maxPlaytimeSettlementSeconds)))
	}

	player.Stats.Status = next
	player.statusMu.Unlock()

	if settleSeconds > 0 && player.Server != nil {
		player.Server.RecordPlaytime(player.Info.Id, settleSeconds)
	}

	return true
}

// settlePlayingTime closes the currently active playing segment at disconnect
// time. It atomically installs a terminal idle status so a status transition
// processed concurrently cannot settle the same interval again.
func (player *Player) settlePlayingTime() {
	if player.Stats == nil {
		return
	}

	player.statusMu.Lock()
	current := player.Stats.Status
	settleSeconds := 0

	if current != nil && current.Action == ACTION_PLAYING && !current.LastChanged.IsZero() {
		elapsed := time.Since(current.LastChanged)
		if elapsed < 0 {
			elapsed = 0
		}

		settleSeconds = int(math.Min(elapsed.Seconds(), float64(maxPlaytimeSettlementSeconds)))

		terminal := *current
		terminal.Action = ACTION_IDLE
		terminal.LastChanged = time.Now()
		player.Stats.Status = &terminal
	}

	player.statusMu.Unlock()

	if settleSeconds > 0 && player.Server != nil {
		player.Server.RecordPlaytime(player.Info.Id, settleSeconds)
	}
}

func (player *Player) OnLoginSuccess(responsePassword string, userObject *common.User) error {
	// Ensure that the stats object exists. If Stats is already populated this
	// is a no-op and never touches the database.
	_ = userObject.EnsureStats(player.Server.State)

	// Populate player info & stats.
	player.ApplyUserData(userObject)

	// Atomically claim the account for this session and evict any previous
	// session currently holding it. This closes the race where two machines
	// log in the same account concurrently and both end up registered.
	oldSession := player.Server.ClaimSession(player)

	if oldSession != nil {
		// The replacement mapping is already in place. Tear the old session
		// down completely: revoke notice, bidirectional spectate cleanup,
		// QUIT broadcast and connection close. Its conditional removal from
		// the registry will not touch the new session.
		oldSession.CloseConnection()
	}

	versionString := "unknown"
	if player.Client != nil && player.Client.Version != nil {
		versionString = player.Client.Version.String()
	}

	player.Logger.Infof(
		"Login attempt as '%s' with version %s",
		player.Info.Name,
		versionString,
	)

	player.Logger.SetName(fmt.Sprintf(
		"Player \"%s\"",
		player.Info.Name,
	))

	response := LoginResponse{
		UserId:   player.Info.Id,
		Username: player.Info.Name,
		Client:   player.Client,
		Password: responsePassword,
	}

	// Deliver the login response on the critical path first. The presence
	// fanout below is O(online players) and must not inflate login latency;
	// the protocol does not require user-info frames to precede the response.
	if err := player.SendPacket(SERVER_LOGIN_RESPONSE, response); err != nil {
		player.CloseConnection()
		return err
	}

	// Announce the new session and exchange user info with everyone online.
	for _, other := range player.Server.Players.All() {
		_ = other.SendPacket(SERVER_USER_INFO, player.Info)
		_ = player.SendPacket(SERVER_USER_INFO, other.Info)
	}

	friendIds, err := player.GetFriendIds()
	if err != nil {
		// Friends list is supplementary; never turn it into a connection
		// failure after the login response has been delivered.
		player.Logger.Warningf("Failed to fetch friends list for '%s': %s", player.Info.Name, err)
		friendIds = []uint32{}
	}

	// Send friends list.
	friendsList := FriendsList{FriendIds: friendIds}

	if err := player.SendPacket(SERVER_FRIENDS_LIST, friendsList); err != nil {
		player.Logger.Warningf("Failed to send friends list: %s", err)
	}

	return nil
}

func (player *Player) OnLoginFailed(reason string) {
	player.Logger.Warningf("Login attempt failed: %s", reason)
	player.CloseConnection()
}

func (player *Player) RevokeLogin() error {
	return player.SendPacketData(SERVER_LOGIN_REVOKED, []byte{})
}

func (player *Player) Refresh() error {
	if player.Server == nil || player.Server.State == nil || player.Server.State.Database == nil {
		return nil
	}

	user, err := common.FetchUserById(
		int(player.Info.Id),
		player.Server.State,
		"Stats",
	)

	if err != nil {
		return err
	}

	return player.ApplyUserData(user)
}

func (player *Player) AddRelationship(targetId uint32, status common.RelationshipStatus) error {
	rel := &common.Relationship{
		UserId:   int(player.Info.Id),
		TargetId: int(targetId),
		Status:   status,
	}

	return common.CreateUserRelationship(rel, player.Server.State)
}

func (player *Player) RemoveRelationship(targetId uint32, status common.RelationshipStatus) error {
	rel, err := common.FetchUserRelationship(
		int(player.Info.Id),
		int(targetId),
		player.Server.State,
	)

	if err != nil {
		return err
	}

	return common.RemoveUserRelationship(rel, player.Server.State)
}

func (player *Player) GetFriendIds() ([]uint32, error) {
	// Tests and lightweight deployments may run without a database; an empty
	// friend list is then the correct result.
	if player.Server == nil || player.Server.State == nil || player.Server.State.Database == nil {
		return []uint32{}, nil
	}

	relationships, err := common.FetchUserRelationships(
		int(player.Info.Id),
		common.StatusFriend,
		player.Server.State,
	)

	if err != nil {
		return nil, err
	}

	friends := make([]uint32, 0, len(relationships))

	for _, rel := range relationships {
		friends = append(friends, uint32(rel.TargetId))
	}

	return friends, nil
}

func (player *Player) ApplyUserData(user *common.User) error {
	player.Info.Name = user.Name
	player.Info.Id = uint32(user.Id)
	player.Stats.UserId = uint32(user.Id)
	player.Stats.Rank = uint32(user.Stats.Rank)
	player.Stats.RankedScore = uint64(user.Stats.RankedScore)
	player.Stats.TotalScore = uint64(user.Stats.TotalScore)
	player.Stats.Plays = uint32(user.Stats.Playcount)
	player.Stats.Accuracy = user.Stats.Accuracy
	return nil
}

// CurrentHost returns the player this session is currently spectating, or nil.
func (player *Player) CurrentHost() *Player {
	if player.Server == nil {
		return player.Host
	}

	player.Server.presenceMu.Lock()
	defer player.Server.presenceMu.Unlock()

	return player.Host
}

// StartSpectating registers the bidirectional spectator edge and notifies
// both sides. Any pre-existing edge of this spectator (a missed STOP or a
// previous host) is reclaimed first so repeated/redirected requests cannot
// leave stale relationships.
func (player *Player) StartSpectating(host *Player) error {
	if host == nil {
		return fmt.Errorf("cannot start spectating a nil host")
	}

	if host == player {
		return fmt.Errorf("player %d cannot spectate itself", player.Info.Id)
	}

	server := player.Server

	var previousHost *Player

	if server != nil {
		server.presenceMu.Lock()

		// Reclaim an earlier edge of this spectator.
		if player.Host != nil && player.Host != host {
			previousHost = player.Host
			player.Host = nil
			previousHost.Spectators.Remove(player)
		}

		// The target must still be the live session registered for its account;
		// a concurrent disconnect or duplicate-login replacement may have
		// invalidated the pointer the handler resolved.
		if current := server.Players.ByID(host.Info.Id); current != host {
			server.presenceMu.Unlock()
			return fmt.Errorf("user %d is no longer online", host.Info.Id)
		}

		player.Host = host
		host.Spectators.Add(player)

		server.presenceMu.Unlock()
	} else {
		player.Host = host
		host.Spectators.Add(player)
	}

	// Notify the previous host that this spectator left it (redirect without
	// an explicit STOP), keeping its client-side spectator list consistent.
	if previousHost != nil {
		leaveResponse := &SpectateRequest{UserId: player.Info.Id}
		_ = previousHost.SendPacket(SERVER_STOP_SPECTATING, leaveResponse)
	}

	response := &SpectateRequest{
		UserId: player.Info.Id,
	}

	// Notify the host that a spectator joined.
	if err := host.SendPacket(SERVER_START_SPECTATING, response); err != nil {
		// The host transport is unusable: roll the edge back so no stale
		// spectator relationship survives.
		if server != nil {
			server.presenceMu.Lock()
			if player.Host == host {
				player.Host = nil
				host.Spectators.Remove(player)
			}
			server.presenceMu.Unlock()
		}

		return err
	}

	// Give the spectator the host's current status.
	if status := host.CurrentStatus(); status != nil {
		_ = player.SendPacket(SERVER_SPECTATE_STATUS_UPDATE, status)
	}

	player.Logger.Infof("Started spectating '%s'", host.Info.Name)
	return nil
}

// StopSpectating tears down the spectator edge on both sides and notifies the
// host. State is cleared before any network write so a dead host connection
// can never leave the relationship registered.
func (player *Player) StopSpectating() error {
	server := player.Server
	var host *Player

	if server != nil {
		server.presenceMu.Lock()
		host = player.Host

		if host != nil {
			player.Host = nil
			host.Spectators.Remove(player)
		}

		server.presenceMu.Unlock()
	} else {
		host = player.Host

		if host != nil {
			player.Host = nil
			host.Spectators.Remove(player)
		}
	}

	if host == nil {
		return nil
	}

	response := &SpectateRequest{
		UserId: player.Info.Id,
	}

	_ = host.SendPacket(SERVER_STOP_SPECTATING, response)
	player.Logger.Infof("Stopped spectating")
	return nil
}

func (player *Player) IsSpectating() bool {
	return player.CurrentHost() != nil
}

func (player *Player) HasSpectators() bool {
	return player.Spectators.Count() > 0
}
