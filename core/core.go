// Package core contains all the tools to make and work with Users and Rooms.
//
// A User is a client who has successfully logged into the server. You can think of clients who are not attached to a User
// as, for instance, someone in the login screen, but are still connected to the server. A client doesn't
// have to be a User to be able to call your CustomClientActions, so keep that in mind when making them (Refer to the Usage for CustomClientActions).
//
// Users have their own variables which can be accessed and changed anytime. A User variable can
// be anything compatible with interface{}, so pretty much anything.
//
// A Room represents a place on the server where a User can join other Users. Rooms can either be public or private. Private Rooms must be assigned an "owner", which is the name of a User, or the ServerName
// from ServerSettings. The server's name that will be used for ownership of private Rooms can be set with the ServerSettings
// option ServerName when starting the server. Though keep in mind, setting the ServerName in ServerSettings will prevent a User who wants to go by that name
// from logging in. Public Rooms will accept a join request from any User, and private Rooms will only
// accept a join request from someone who is on it's invite list. Only the owner of the Room or the server itself can invite
// Users to a private Room. But remember, just because a User owns a private room doesn't mean the server cannot also invite
// to the room via *Room.AddInvite() function.
//
// Rooms have their own variables which can be accessed and changed anytime. Like User variables, a Room variable can
// be anything compatible with interface{}.
package core

import (
	"errors"
	"github.com/hewiefreeman/GopherGameServer/helpers"
)

var (
	serverStarted bool
	serverPaused  bool

	serverName        string
	kickOnLogin       bool
	sqlFeatures       bool
	rememberMe        bool
	multiConnect      bool
	maxUserConns      uint8
	deleteRoomOnLeave bool = true
)

// RoomRecoveryState is used internally for persisting room states on shutdown.
type RoomRecoveryState struct {
	T string                 // rType
	P bool                   // private
	O string                 // owner
	M int                    // maxUsers
	I []string               // inviteList
	V map[string]interface{} // vars
	U []string               // users (room members) used to route reconnecting Users back to their room
}

//////////////////////////////////////////////////////////////////////////////////////////////////////
//   SERVER STARTUP FUNCTIONS   //////////////////////////////////////////////////////////////////////
//////////////////////////////////////////////////////////////////////////////////////////////////////

// SetServerStarted is for Gopher Game Server internal mechanics only.
func SetServerStarted(val bool) {
	if !serverStarted {
		serverStarted = val
	}
}

// SettingsSet is for Gopher Game Server internal mechanics only.
func SettingsSet(kickDups bool, name string, deleteOnLeave bool, sqlFeat bool, remMe bool, multiConn bool, maxConns uint8) {
	if !serverStarted {
		kickOnLogin = kickDups
		serverName = name
		sqlFeatures = sqlFeat
		rememberMe = remMe
		multiConnect = multiConn
		maxUserConns = maxConns
		deleteRoomOnLeave = deleteOnLeave
	}
}

//////////////////////////////////////////////////////////////////////////////////////////////////////
//   SERVER PAUSE AND RESUME   ///////////////////////////////////////////////////////////////////////
//////////////////////////////////////////////////////////////////////////////////////////////////////

// Pause is only for internal Gopher Game Server mechanics.
func Pause() {
	pause(false)
}

// PauseForShutdown detaches all connections for an orderly shut-down. Unlike Pause it never deletes
// owner-created rooms as a side effect: every room must survive so the state written afterwards
// matches what existed before the shut-down.
func PauseForShutdown() {
	pause(true)
}

func pause(shuttingDown bool) {
	if !serverPaused {
		serverPaused = true

		//
		clientResp := helpers.MakeClientResponse(helpers.ClientActionLogout, nil, helpers.NoError())
		usersMux.Lock()
		for _, user := range users {
			user.mux.Lock()
			for connID, conn := range user.conns {
				//REMOVE CONNECTION FROM THEIR ROOM
				currRoom := conn.room
				if currRoom != nil && currRoom.Name() != "" {
					user.mux.Unlock()
					currRoom.removeUser(user, connID, shuttingDown)
					user.mux.Lock()
				}

				//LOG CONNECTION OUT
				conn.clientMux.Lock()
				if *(conn.user) != nil {
					*(conn.user) = nil
				}
				conn.clientMux.Unlock()

				//SEND LOG OUT MESSAGE
				conn.socket.WriteJSON(clientResp)
			}
			user.mux.Unlock()
		}
		users = make(map[string]*User)
		usersMux.Unlock()
	}
}

// Resume is only for internal Gopher Game Server mechanics.
func Resume() {
	if serverPaused {
		serverPaused = false
	}
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   GET STATES FOR GENERATING RECOVERY FILE   ////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// GetRoomsState is only for internal Gopher Game Server mechanics.
func GetRoomsState() map[string]RoomRecoveryState {
	state := make(map[string]RoomRecoveryState)
	roomsMux.RLock()
	roomList := make([]*Room, 0, len(rooms))
	for _, room := range rooms {
		roomList = append(roomList, room)
	}
	roomsMux.RUnlock()
	for _, room := range roomList {
		state[room.name] = room.snapshotState()
	}
	//
	return state
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   RECOVERY: ROUTE A RECONNECTING USER BACK TO THEIR ROOM   //////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// RejoinResult reports the outcome of placing a reconnecting User back into the room they occupied
// before the restart. It is serialized to the client with the existing join-room protocol action,
// so no external protocol field changes.
type RejoinResult struct {
	RoomName string
	Err      error
}

// AutoRejoin is called after a User has successfully logged in. If the User was a member of a room
// at the moment the last recovery snapshot was taken, they are placed back into that same room. When
// the room is gone or full, an explicit error is returned instead of silently dropping the User. A
// successful login is never blocked by a rejoin failure.
func AutoRejoin(user *User, connID string) RejoinResult {
	if user == nil {
		return RejoinResult{}
	}
	roomName, pending := PendingRejoinRoom(user.Name())
	if !pending {
		return RejoinResult{}
	}
	room, roomErr := GetRoom(roomName)
	if roomErr != nil {
		// The room was deleted after recovery: report explicitly and forget the stale entry.
		removeRejoinUser(user.Name())
		return RejoinResult{RoomName: roomName, Err: errors.New("The room '" + roomName + "' no longer exists")}
	}
	// Rejoin via the membership-aware path: invite checks are bypassed for legitimate pre-shutdown
	// members, while capacity and per-connection idempotency remain enforced.
	if joinErr := room.RejoinUser(user, connID); joinErr != nil {
		// e.g. room is full. Keep the pending entry so a later connection can retry once a slot frees.
		return RejoinResult{RoomName: roomName, Err: joinErr}
	}
	// The User is back in their original room: the pending entry has been fulfilled.
	removeRejoinUser(user.Name())
	return RejoinResult{RoomName: roomName}
}
