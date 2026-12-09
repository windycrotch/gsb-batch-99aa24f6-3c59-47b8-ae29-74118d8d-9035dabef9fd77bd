package core

import (
	"errors"
	"github.com/hewiefreeman/GopherGameServer/helpers"
	"sort"
	"sync"
)

// Room represents a room on the server that Users can join and leave. Use core.NewRoom() to make a new Room.
//
// WARNING: When you use a *Room object in your code, DO NOT dereference it. Instead, there are
// many methods for *Room for maniupulating and retrieving any information about them you could possibly need.
// Dereferencing them could cause data races in the Room fields that get locked by mutexes.
type Room struct {
	name     string
	rType    string
	private  bool
	owner    string
	maxUsers int

	//mux LOCKS ALL FIELDS BELOW
	mux        sync.Mutex
	inviteList []string
	usersMap   map[string]*RoomUser
	vars       map[string]interface{}
}

// RoomUser represents a User inside of a Room. Use the *RoomUser.User() function to get a *User from a *RoomUser
type RoomUser struct {
	user *User

	mux   sync.Mutex
	conns map[string]*userConn
}

var (
	rooms    map[string]*Room = make(map[string]*Room)
	roomsMux sync.RWMutex

	// rejoinMux protects rejoinIndex. Reconnecting Users are placed back into the room they
	// were in before the server stopped through this index.
	rejoinMux   sync.RWMutex
	rejoinIndex = make(map[string]string) // userName -> roomName (from the last recovery)
)

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   MAKE A NEW ROOM   ////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// NewRoom adds a new room to the server. This can be called before or after starting the server.
// Parameters:
//
// - name (string): Name of the Room
//
// - rType (string): Room type name (Note: must be a valid RoomType's name)
//
// - isPrivate (bool): Indicates if the room is private or not
//
// - maxUsers (int): Maximum User capacity (Note: 0 means no limit)
//
// - owner (string): The owner of the room. If provided a blank string, will set the owner to the ServerName from ServerSettings
func NewRoom(name string, rType string, isPrivate bool, maxUsers int, owner string) (*Room, error) {
	//REJECT INCORRECT INPUT
	if len(name) == 0 {
		return &Room{}, errors.New("core.NewRoom() requires a name")
	} else if maxUsers < 0 {
		maxUsers = 0
	} else if owner == "" {
		owner = serverName
	}

	var roomType *RoomType
	var ok bool
	if roomType, ok = roomTypes[rType]; !ok {
		return &Room{}, errors.New("Invalid room type")
	}

	//ADD THE ROOM
	roomsMux.Lock()
	if _, ok := rooms[name]; ok {
		roomsMux.Unlock()
		return &Room{}, errors.New("A Room with the name '" + name + "' already exists")
	}
	theRoom := Room{name: name, private: isPrivate, inviteList: []string{}, usersMap: make(map[string]*RoomUser), maxUsers: maxUsers,
		vars: make(map[string]interface{}), owner: owner, rType: rType}
	rooms[name] = &theRoom
	roomsMux.Unlock()

	//CALLBACK
	if roomType.HasCreateCallback() {
		roomType.CreateCallback()(&theRoom)
	}

	return &theRoom, nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   DELETE A ROOM   //////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Delete deletes the Room from the server. Will also send a room leave message to all the Users in the Room that you can
// capture with the client APIs.
func (r *Room) Delete() error {
	r.mux.Lock()
	if r.usersMap == nil {
		r.mux.Unlock()
		return errors.New("The room '" + r.name + "' does not exist")
	}

	// Gather every affected connection's socket and owning User under the single room lock. The
	// RoomUser mutex is taken only briefly and never nested with a User mutex here, so the global
	// lock order (room -> RoomUser, User -> room) stays acyclic and this cannot deadlock.
	leaveMessage := helpers.MakeClientResponse(helpers.ClientActionLeaveRoom, nil, helpers.NoError())
	type target struct {
		conn *userConn
		user *User
	}
	var targets []target
	for _, ru := range r.usersMap {
		ru.mux.Lock()
		for _, c := range ru.conns {
			targets = append(targets, target{conn: c, user: ru.user})
		}
		ru.mux.Unlock()
	}
	r.usersMap = nil
	r.mux.Unlock()

	// Detach and notify connections outside any room/RoomUser lock.
	for _, tg := range targets {
		tg.user.mux.Lock()
		tg.conn.room = nil
		tg.user.mux.Unlock()
		tg.conn.socket.WriteJSON(leaveMessage)
	}

	// DELETE THE ROOM
	roomsMux.Lock()
	delete(rooms, r.name)
	roomsMux.Unlock()

	// FORGET ANY PENDING REJOIN ENTRIES FOR THIS ROOM
	removeRejoinRoom(r.name)

	// CALLBACK
	rType := roomTypes[r.rType]
	if rType.HasDeleteCallback() {
		rType.DeleteCallback()(r)
	}

	//
	return nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   GET A ROOM   /////////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// GetRoom finds a Room on the server. If the room does not exit, an error will be returned.
func GetRoom(roomName string) (*Room, error) {
	//REJECT INCORRECT INPUT
	if len(roomName) == 0 {
		return &Room{}, errors.New("core.GetRoom() requires a room name")
	}

	var room *Room
	var ok bool

	roomsMux.RLock()
	if room, ok = rooms[roomName]; !ok {
		roomsMux.RUnlock()
		return &Room{}, errors.New("The room '" + roomName + "' does not exist")
	}
	roomsMux.RUnlock()

	//
	return room, nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   ADD A USER   /////////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// AddUser adds a User to the Room. If you are using MultiConnect in ServerSettings, the connID
// parameter is the connection ID associated with one of the connections attached to that User. This must
// be provided when adding a User to a Room with MultiConnect enabled. Otherwise, an empty string can be used.
func (r *Room) AddUser(user *User, connID string) error {
	userName := user.Name()
	// REJECT INCORRECT INPUT
	if user == nil {
		return errors.New("*Room.AddUser() requires a valid User")
	} else if multiConnect && len(connID) == 0 {
		return errors.New("Must provide a connID when MultiConnect is enabled")
	} else if !multiConnect {
		connID = "1"
	}
	r.mux.Lock()
	if r.usersMap == nil {
		r.mux.Unlock()
		return errors.New("The room '" + r.name + "' does not exist")
	} else if r.maxUsers != 0 && len(r.usersMap) == r.maxUsers {
		// Do not count a User that is already present against the capacity when they add
		// another of their own connections (MultiConnect).
		if _, alreadyIn := r.usersMap[userName]; !alreadyIn {
			r.mux.Unlock()
			return errors.New("The room '" + r.name + "' is full")
		}
	}
	// CHECK IF THE ROOM IS PRIVATE, OWNER JOINS FREELY
	if r.private && userName != r.owner {
		// IF PRIVATE AND NOT OWNER, CHECK IF THIS USER IS ON THE INVITE LIST
		if len(r.inviteList) > 0 {
			found := false
			for i := 0; i < len(r.inviteList); i++ {
				if (r.inviteList)[i] == userName {
					// INVITED User
					found = true
					break
				}
			}
			if !found {
				r.mux.Unlock()
				return errors.New("User '" + userName + "' is not on the invite list")
			}
		} else {
			r.mux.Unlock()
			return errors.New("User '" + userName + "' is not on the invite list")
		}
	}

	// CHECK IF USER IS ALREADY IN THE ROOM
	var ru *RoomUser
	var ok bool
	if ru, ok = r.usersMap[userName]; ok {
		if !multiConnect {
			r.mux.Unlock()
			return errors.New("User '" + userName + "' is already in room '" + r.name + "'")
		}
		ru.mux.Lock()
		if _, ok := ru.conns[connID]; ok {
			r.mux.Unlock()
			ru.mux.Unlock()
			return errors.New("User '" + userName + "' is already in room '" + r.name + "'")
		}
		ru.mux.Unlock()
	}
	// ADD User TO ROOM
	user.mux.Lock()
	c := user.conns[connID]
	if c == nil {
		user.mux.Unlock()
		r.mux.Unlock()
		return errors.New("Invalid connection ID")
	}
	if ru != nil {
		(*r.usersMap[userName]).mux.Lock()
		(*r.usersMap[userName]).conns[connID] = c
		(*r.usersMap[userName]).mux.Unlock()
	} else {
		conns := make(map[string]*userConn)
		conns[connID] = c
		newUser := RoomUser{user: user, conns: conns}
		r.usersMap[userName] = &newUser
		ru = r.usersMap[userName]
	}
	// CHANGE USER'S ROOM
	c.room = r

	// Snapshot the other members while still holding the room lock so the broadcast below never
	// iterates the live map concurrently with another join/leave.
	var recipients []*RoomUser
	if roomTypes[r.rType].BroadcastUserEnter() {
		for name, other := range r.usersMap {
			if name != userName {
				recipients = append(recipients, other)
			}
		}
	}
	user.mux.Unlock()
	r.mux.Unlock()

	//
	roomType := roomTypes[r.rType]
	if roomType.BroadcastUserEnter() {
		//BROADCAST ENTER TO USERS IN ROOM
		message := map[string]map[string]interface{}{
			helpers.ServerActionUserEnter: {
				"u": userName,
				"g": user.isGuest,
			},
		}
		for _, u := range recipients {
			u.mux.Lock()
			for _, conn := range u.conns {
				(*conn).socket.WriteJSON(message)
			}
			u.mux.Unlock()
		}
	}
	// CALLBACK
	if roomType.HasUserEnterCallback() {
		roomType.UserEnterCallback()(r, ru)
	}

	// SEND RESPONSE TO CLIENT
	clientResp := helpers.MakeClientResponse(helpers.ClientActionJoinRoom, r.Name(), helpers.NoError())
	c.socket.WriteJSON(clientResp)

	//
	return nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   REMOVE A USER   //////////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// RemoveUser removes a User from the room. If you are using MultiConnect in ServerSettings, the connID
// parameter is the connection ID associated with one of the connections attached to that User. This must
// be provided when removing a User from a Room with MultiConnect enabled. Otherwise, an empty string can be used.
func (r *Room) RemoveUser(user *User, connID string) error {
	return r.removeUser(user, connID, false)
}

// removeUser is the internal implementation. When shuttingDown is true, the room is never deleted as a
// side effect (the whole room set, including owner-owned rooms, must survive so it can be persisted).
func (r *Room) removeUser(user *User, connID string, shuttingDown bool) error {
	//REJECT INCORRECT INPUT
	if user == nil || len(user.name) == 0 {
		return errors.New("*Room.RemoveUser() requires a valid *User")
	} else if multiConnect && len(connID) == 0 {
		return errors.New("Must provide a connID when MultiConnect is enabled")
	} else if !multiConnect {
		connID = "1"
	}
	//
	r.mux.Lock()
	if r.usersMap == nil {
		r.mux.Unlock()
		return errors.New("The room '" + r.name + "' does not exist")
	}
	var ok bool
	var ru *RoomUser
	if ru, ok = r.usersMap[user.name]; !ok {
		r.mux.Unlock()
		return errors.New("User '" + user.name + "' is not in room '" + r.name + "'")
	}
	ru.mux.Lock()
	var uConn *userConn
	if uConn, ok = ru.conns[connID]; !ok {
		r.mux.Unlock()
		ru.mux.Unlock()
		return errors.New("Invalid connID")
	}
	delete(ru.conns, connID)
	// Remove user when no conns are left in room
	userFullyLeft := false
	if len(ru.conns) == 0 {
		delete(r.usersMap, user.name)
		userFullyLeft = true
	}
	ru.mux.Unlock()
	// Snapshot the remaining members under the room lock; the broadcast after unlock must not
	// iterate the live map while another join/leave mutates it.
	var remaining []*RoomUser
	if !shuttingDown && roomTypes[r.rType].BroadcastUserLeave() {
		for _, other := range r.usersMap {
			remaining = append(remaining, other)
		}
	}
	r.mux.Unlock()
	//
	roomType := roomTypes[r.rType]

	// The room is deleted when the owner truly leaves (no remaining connections of theirs are in it),
	// RoomDeleteOnLeave is enabled, and we are not in the middle of an orderly shut-down.
	ownerLeft := userFullyLeft && user.name == r.owner
	if !shuttingDown && deleteRoomOnLeave && ownerLeft {
		deleteErr := r.Delete()
		if deleteErr != nil {
			return deleteErr
		}
	} else if !shuttingDown && roomType.BroadcastUserLeave() {
		//CONSTRUCT LEAVE MESSAGE
		message := map[string]map[string]interface{}{
			helpers.ServerActionUserLeave: {
				"u": user.name,
			},
		}

		//SEND MESSAGE TO THE USERS THAT REMAIN IN THE ROOM (not the one that just left)
		for _, u := range remaining {
			u.mux.Lock()
			if u.user.Name() != user.name {
				for _, conn := range u.conns {
					conn.socket.WriteJSON(message)
				}
			}
			u.mux.Unlock()
		}
	}

	// CHANGE USER'S ROOM
	user.mux.Lock()
	uConn.room = nil
	user.mux.Unlock()

	//CALLBACK
	if roomType.HasUserLeaveCallback() {
		roomType.UserLeaveCallback()(r, ru)
	}

	//SEND RESPONSE TO CLIENT
	clientResp := helpers.MakeClientResponse(helpers.ClientActionLeaveRoom, r.Name(), helpers.NoError())
	uConn.socket.WriteJSON(clientResp)

	//
	return nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   ADD TO inviteList   //////////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// AddInvite adds a User to a private Room's invite list. This is only meant for internal Gopher Game Server mechanics.
// If you want a User to invite someone to a private room, use the *User.Invite() function instead.
//
// NOTE: Remember that private rooms are designed to have an "owner",
// and only the owner should be able to send an invite and revoke an invitation for their Rooms. Also, *User.Invite()
// will send an invite notification message to the invited User that the client API can easily receive. Though if you wish to make
// your own implementations for sending and receiving these notifications, this function is safe to use.
func (r *Room) AddInvite(userName string) error {
	if !r.private {
		return errors.New("Room is not private")
	} else if len(userName) == 0 {
		return errors.New("*Room.AddInvite() requires a userName")
	}

	r.mux.Lock()
	if r.usersMap == nil {
		r.mux.Unlock()
		return errors.New("The room '" + r.name + "' does not exist")
	}
	for i := 0; i < len(r.inviteList); i++ {
		if r.inviteList[i] == userName {
			r.mux.Unlock()
			return errors.New("User '" + userName + "' is already on the invite list")
		}
	}
	r.inviteList = append(r.inviteList, userName)
	r.mux.Unlock()

	//
	return nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   REMOVE FROM inviteList   /////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// RemoveInvite removes a User from a private Room's invite list. To make a User remove someone from their room themselves,
// use the *User.RevokeInvite() function.
//
// NOTE: You can use this function safely, but remember that private rooms are designed to have an "owner",
// and only the owner should be able to send an invite and revoke an invitation for their Rooms. But if you find the
// need to break the rules here, by all means do so!
func (r *Room) RemoveInvite(userName string) error {
	if !r.private {
		return errors.New("Room is not private")
	} else if len(userName) == 0 {
		return errors.New("*Room.RemoveInvite() requires a userName")
	}

	r.mux.Lock()

	if r.usersMap == nil {
		r.mux.Unlock()
		return errors.New("The room '" + r.name + "' does not exist")
	}
	for i := 0; i < len(r.inviteList); i++ {
		if r.inviteList[i] == userName {
			r.inviteList[i] = r.inviteList[len(r.inviteList)-1]
			r.inviteList = r.inviteList[:len(r.inviteList)-1]
			break
		}
		if i == len(r.inviteList)-1 {
			r.mux.Unlock()
			return errors.New("User '" + userName + "' is not on the invite list")
		}
	}
	r.mux.Unlock()

	//
	return nil
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   Room ATTRIBUTE READERS   /////////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// Name gets the name of the Room.
func (r *Room) Name() string {
	return r.name
}

// Type gets the type of the Room.
func (r *Room) Type() string {
	return r.rType
}

// IsPrivate returns true of the Room is private.
func (r *Room) IsPrivate() bool {
	return r.private
}

// Owner gets the name of the owner of the room
func (r *Room) Owner() string {
	return r.owner
}

// MaxUsers gets the maximum User capacity of the Room.
func (r *Room) MaxUsers() int {
	return r.maxUsers
}

// NumUsers gets the number of Users in the Room.
func (r *Room) NumUsers() int {
	r.mux.Lock()
	defer r.mux.Unlock()
	if r.usersMap == nil {
		return 0
	}
	return len(r.usersMap)
}

// InviteList gets a private Room's invite list.
func (r *Room) InviteList() ([]string, error) {
	r.mux.Lock()
	if r.usersMap == nil {
		r.mux.Unlock()
		return []string{}, errors.New("The room '" + r.name + "' does not exist")
	}
	// Return a copy so callers can never mutate room state outside its lock.
	list := make([]string, len(r.inviteList))
	copy(list, r.inviteList)
	r.mux.Unlock()
	//
	return list, nil
}

// GetUserMap retrieves all the RoomUsers as a map[string]*RoomUser.
func (r *Room) GetUserMap() (map[string]*RoomUser, error) {
	var err error
	var userMap map[string]*RoomUser

	r.mux.Lock()
	if r.usersMap == nil {
		err = errors.New("The room '" + r.name + "' does not exist")
	} else {
		userMap = r.usersMap
	}
	r.mux.Unlock()

	return userMap, err
}

// snapshotUsers returns a copy of the current room membership map taken under the room lock.
// Iterating the returned copy and mutating the live room concurrently is therefore safe. Returns
// an error if the room has been deleted.
func (r *Room) snapshotUsers() (map[string]*RoomUser, error) {
	r.mux.Lock()
	defer r.mux.Unlock()
	if r.usersMap == nil {
		return nil, errors.New("The room '" + r.name + "' does not exist")
	}
	snapshot := make(map[string]*RoomUser, len(r.usersMap))
	for name, ru := range r.usersMap {
		snapshot[name] = ru
	}
	return snapshot, nil
}

// RoomCount returns the number of Rooms created on the server.
func RoomCount() int {
	roomsMux.RLock()
	length := len(rooms)
	roomsMux.RUnlock()
	return length
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   RoomUser ATTRIBUTE READERS   /////////////////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// User gets the *User object of a *RoomUser.
func (u *RoomUser) User() *User {
	return u.user
}

// ConnectionIDs returns a []string of all the RoomUser's connection IDs. With MultiConnect in ServerSettings enabled,
// this will give you all the connections for this User that are currently in the Room. Otherwise, if you want
// all the User's connection IDs (not just the connections in the specified Room), use *User.ConnectionIDs() after getting
// the *User object with the *RoomUser.User() function.
func (u *RoomUser) ConnectionIDs() []string {
	u.mux.Lock()
	ids := make([]string, 0, len(u.conns))
	for id := range u.conns {
		ids = append(ids, id)
	}
	u.mux.Unlock()
	return ids
}

///////////////////////////////////////////////////////////////////////////////////////////////////////////////////
//   RECOVERY: RESTORATION & REJOIN INDEX   ///////////////////////////////////////////////////////////////////////
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////

// setRejoinRoom records that userName should be placed back into roomName when they next log in.
func setRejoinRoom(userName string, roomName string) {
	if userName == "" || roomName == "" {
		return
	}
	rejoinMux.Lock()
	rejoinIndex[userName] = roomName
	rejoinMux.Unlock()
}

// removeRejoinRoom forgets all rejoin entries pointing at roomName (the room was deleted).
func removeRejoinRoom(roomName string) {
	rejoinMux.Lock()
	for userName, rn := range rejoinIndex {
		if rn == roomName {
			delete(rejoinIndex, userName)
		}
	}
	rejoinMux.Unlock()
}

// removeRejoinUser forgets the rejoin entry for a single user (e.g. once they have rejoined).
func removeRejoinUser(userName string) {
	rejoinMux.Lock()
	delete(rejoinIndex, userName)
	rejoinMux.Unlock()
}

// PendingRejoinRoom returns the room name the user was in before the last recovery, and whether an entry exists.
// Exported for observability and tests.
func PendingRejoinRoom(userName string) (string, bool) {
	rejoinMux.RLock()
	roomName, ok := rejoinIndex[userName]
	rejoinMux.RUnlock()
	return roomName, ok
}

// restoreRoom creates a Room directly from a recovery state and builds its invite list, variables and
// membership index without going through the public per-call API. Returns the created room and any
// per-room error. A single bad room never aborts the whole recovery.
func restoreRoom(name string, st RoomRecoveryState) (*Room, error) {
	if len(name) == 0 {
		return nil, errors.New("recovery room requires a name")
	}
	if _, ok := roomTypes[st.T]; !ok {
		return nil, errors.New("Invalid room type '" + st.T + "'")
	}
	owner := st.O
	if owner == "" {
		owner = serverName
	}
	maxUsers := st.M
	if maxUsers < 0 {
		maxUsers = 0
	}
	invites := []string{}
	if st.I != nil {
		invites = make([]string, len(st.I))
		copy(invites, st.I)
	}
	vars := make(map[string]interface{})
	for k, v := range st.V {
		vars[k] = v
	}
	theRoom := Room{
		name:       name,
		rType:      st.T,
		private:    st.P,
		owner:      owner,
		maxUsers:   maxUsers,
		inviteList: invites,
		usersMap:   make(map[string]*RoomUser),
		vars:       vars,
	}

	roomsMux.Lock()
	if _, exists := rooms[name]; exists {
		roomsMux.Unlock()
		return nil, errors.New("A Room with the name '" + name + "' already exists")
	}
	rooms[name] = &theRoom
	roomsMux.Unlock()

	// Membership: reconnecting users are routed back to this room on login.
	for _, userName := range st.U {
		setRejoinRoom(userName, name)
	}

	if cb := roomTypes[st.T]; cb.HasCreateCallback() {
		cb.CreateCallback()(&theRoom)
	}
	return &theRoom, nil
}

// RejoinUser places a reconnecting User back into a room they were a member of before the server
// stopped. Unlike AddUser it intentionally bypasses the private-room invite check: the User's
// membership was established before the shut-down (and may have outlived a later invite revocation),
// so the recovery membership is the source of truth. Capacity and per-connection idempotency are
// still fully enforced, so the room can never overflow and a User is never counted twice.
func (r *Room) RejoinUser(user *User, connID string) error {
	userName := user.Name()
	if user == nil {
		return errors.New("*Room.RejoinUser() requires a valid User")
	} else if multiConnect && len(connID) == 0 {
		return errors.New("Must provide a connID when MultiConnect is enabled")
	} else if !multiConnect {
		connID = "1"
	}
	r.mux.Lock()
	if r.usersMap == nil {
		r.mux.Unlock()
		return errors.New("The room '" + r.name + "' does not exist")
	}
	// Capacity only counts Users not already present (their extra MultiConnect connections must not
	// consume another slot).
	if r.maxUsers != 0 {
		if _, alreadyIn := r.usersMap[userName]; !alreadyIn && len(r.usersMap) == r.maxUsers {
			r.mux.Unlock()
			return errors.New("The room '" + r.name + "' is full")
		}
	}
	var ru *RoomUser
	if existing, ok := r.usersMap[userName]; ok {
		if !multiConnect {
			r.mux.Unlock()
			return errors.New("User '" + userName + "' is already in room '" + r.name + "'")
		}
		existing.mux.Lock()
		if _, ok := existing.conns[connID]; ok {
			r.mux.Unlock()
			existing.mux.Unlock()
			return errors.New("User '" + userName + "' is already in room '" + r.name + "'")
		}
		existing.mux.Unlock()
		ru = existing
	}
	user.mux.Lock()
	c := user.conns[connID]
	if c == nil {
		user.mux.Unlock()
		r.mux.Unlock()
		return errors.New("Invalid connection ID")
	}
	if ru != nil {
		ru.mux.Lock()
		ru.conns[connID] = c
		ru.mux.Unlock()
	} else {
		conns := map[string]*userConn{connID: c}
		newUser := RoomUser{user: user, conns: conns}
		r.usersMap[userName] = &newUser
		ru = r.usersMap[userName]
	}
	c.room = r

	// Snapshot other members while holding the room lock for the enter broadcast.
	var recipients []*RoomUser
	if roomTypes[r.rType].BroadcastUserEnter() {
		for nm, other := range r.usersMap {
			if nm != userName {
				recipients = append(recipients, other)
			}
		}
	}
	user.mux.Unlock()
	r.mux.Unlock()

	roomType := roomTypes[r.rType]
	if roomType.BroadcastUserEnter() {
		message := map[string]map[string]interface{}{
			helpers.ServerActionUserEnter: {
				"u": userName,
				"g": user.isGuest,
			},
		}
		for _, u := range recipients {
			u.mux.Lock()
			for _, conn := range u.conns {
				conn.socket.WriteJSON(message)
			}
			u.mux.Unlock()
		}
	}
	if roomType.HasUserEnterCallback() {
		roomType.UserEnterCallback()(r, ru)
	}
	return nil
}

// RestoreRooms restores a batch of rooms from recovery states. It is safe to call concurrently with
// incoming connections: room creation is atomic, duplicate names are rejected, and no global lock is
// held across the whole batch. Per-room errors are collected and returned without aborting the rest.
func RestoreRooms(states map[string]RoomRecoveryState) []error {
	var errs []error
	// Sort the names so restoration (and any error output) is deterministic.
	names := make([]string, 0, len(states))
	for name := range states {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if _, err := restoreRoom(name, states[name]); err != nil {
			errs = append(errs, errors.New("room '"+name+"': "+err.Error()))
		}
	}
	return errs
}

// roomMemberNames returns a sorted snapshot of the user names currently in the room.
func (r *Room) memberNames() []string {
	r.mux.Lock()
	names := make([]string, 0, len(r.usersMap))
	for name := range r.usersMap {
		names = append(names, name)
	}
	r.mux.Unlock()
	sort.Strings(names)
	return names
}

// snapshotState builds a self-contained RoomRecoveryState (deep copies) for persistence.
func (r *Room) snapshotState() RoomRecoveryState {
	r.mux.Lock()
	invites := make([]string, len(r.inviteList))
	copy(invites, r.inviteList)
	vars := make(map[string]interface{}, len(r.vars))
	for k, v := range r.vars {
		vars[k] = v
	}
	users := make([]string, 0, len(r.usersMap))
	for name := range r.usersMap {
		users = append(users, name)
	}
	sort.Strings(users)
	st := RoomRecoveryState{
		T: r.rType,
		P: r.private,
		O: r.owner,
		M: r.maxUsers,
		I: invites,
		V: vars,
		U: users,
	}
	r.mux.Unlock()
	return st
}

// ResetServerState clears all in-memory rooms, users and recovery indices. For tests only.
func ResetServerState() {
	roomsMux.Lock()
	rooms = make(map[string]*Room)
	roomsMux.Unlock()
	rejoinMux.Lock()
	rejoinIndex = make(map[string]string)
	rejoinMux.Unlock()
	usersMux.Lock()
	users = make(map[string]*User)
	usersMux.Unlock()
	serverStarted = false
	serverPaused = false
}
