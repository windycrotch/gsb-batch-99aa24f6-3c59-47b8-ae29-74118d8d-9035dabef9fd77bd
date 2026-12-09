package adapter

import (
	"fmt"
	"sync"

	"github.com/getsentry/sentry-go"
	"github.com/kwa0x2/swiftchat-backend/service"
	"github.com/kwa0x2/swiftchat-backend/socket/gateway"
	"github.com/zishang520/socket.io/socket"
)

type ISocketAdapter interface {
	HandleConnection()
	EmitToFriendsAndSentRequests(event, userEmail string, emitData interface{}) error
}

type socketAdapter struct {
	Gateway        gateway.ISocketGateway
	MessageService service.IMessageService
	FriendService  service.IFriendService
	RequestService service.IRequestService

	// presence is the deduplicated, reference-counted online roster keyed by
	// email, with one entry per live socket connection.
	presence *PresenceRegistry

	// presenceBroadcastMu serializes "roster mutation + snapshot + broadcast"
	// so that broadcasts cannot overtake each other and every online client
	// observes the same final roster order after a churn burst.
	presenceBroadcastMu sync.Mutex
}

func NewSocketAdapter(gateway gateway.ISocketGateway, messageService service.IMessageService, friendService service.IFriendService, requestService service.IRequestService) ISocketAdapter {
	return &socketAdapter{
		Gateway:        gateway,
		MessageService: messageService,
		FriendService:  friendService,
		RequestService: requestService,
		presence:       NewPresenceRegistry(),
	}
}

// PublishOnlineRoster broadcasts the current deduplicated online email list to
// every connected socket. Callers must hold presenceBroadcastMu (see
// handlePresenceConnect/handlePresenceDisconnect).
func (adapter *socketAdapter) PublishOnlineRoster() []string {
	roster := adapter.presence.Snapshot()
	adapter.Gateway.Emit("onlineUsers", roster) // Broadcast online users
	return roster
}

// handlePresenceConnect registers a new socket connection for an email and
// immediately broadcasts the authoritative roster. The broadcast happens on
// every connect so monitors measuring change latency always observe an event;
// the roster itself stays deduplicated by email.
func (adapter *socketAdapter) handlePresenceConnect(email, connectionID string) {
	adapter.presenceBroadcastMu.Lock()
	defer adapter.presenceBroadcastMu.Unlock()

	adapter.presence.Connect(email, connectionID)
	adapter.PublishOnlineRoster()
}

// PresenceSnapshot returns the current online roster (used by tests and any
// future REST/debug surface).
func (adapter *socketAdapter) PresenceSnapshot() []string {
	return adapter.presence.Snapshot()
}

// region "HandleConnection" manages user connections
func (adapter *socketAdapter) HandleConnection() {
	adapter.Gateway.OnConnection(func(socketio *socket.Socket) {
		ctx := socketio.Request().Context()

		// The Socket.IO endpoint is behind SessionMiddleware, which always
		// injects id/email. Use safe assertions so a malformed/expired handshake
		// cannot panic the whole server.
		connectedUserID, _ := ctx.Value("id").(string)
		connectedUserMail, _ := ctx.Value("email").(string)
		if connectedUserID == "" || connectedUserMail == "" {
			fmt.Printf("socket connection rejected: missing session identity (socket=%s)\n", socketio.Id())
			_ = socketio.Disconnect(true)
			return
		}

		connectionID := string(socketio.Id())
		fmt.Println(connectedUserMail, " is  online (conn=", connectionID, ")")

		// Register the disconnect listener before publishing presence so a
		// close arriving immediately after connection is never missed.
		socketio.On("disconnect", func(...any) {
			fmt.Println(connectedUserMail, " disconnected (conn=", connectionID, ")")
			adapter.handleDisconnect(connectedUserMail, connectionID)
		})

		adapter.handlePresenceConnect(connectedUserMail, connectionID)

		socketio.On("joinRoom", func(roomData ...any) {
			adapter.handleJoinRoom(socketio, roomData...)
		})

		socketio.On("sendMessage", func(args ...any) {
			adapter.handleSendMessage(connectedUserID, connectedUserMail, args...)
		})

		socketio.On("deleteMessage", func(args ...any) {
			adapter.handleDeleteMessage(args...)
		})

		socketio.On("editMessage", func(args ...any) {
			adapter.handleEditMessage(args...)
		})

		socketio.On("updateMessageStarred", func(args ...any) {
			adapter.handleUpdateMessageStarred(args...)
		})

		socketio.On("readMessage", func(args ...any) {
			adapter.handleReadMessage(connectedUserID, connectedUserMail, args...)
		})

		socketio.On("getOnlineUsers", func(args ...any) {
			adapter.handleGetOnlineUsers(args...)
		})
	})
}

// endregion

// region "EmitToFriendsAndSentRequests" sends a specified event and data to all friends, sent friend requests, and blocked users of the given user.
func (adapter *socketAdapter) EmitToFriendsAndSentRequests(event, userEmail string, emitData interface{}) error {
	// Retrieve the list of friends for the given userEmail.
	friends, err := adapter.FriendService.GetFriends(userEmail, true)
	if err != nil {
		sentry.CaptureException(err)
		return err
	}

	// Retrieve the list of sent friend requests by the user.
	requests, ReqErr := adapter.RequestService.GetSentRequests(userEmail)
	if ReqErr != nil {
		sentry.CaptureException(err)
		return ReqErr
	}

	// Retrieve the list of blocked users.
	blockedUsers, BlockedErr := adapter.FriendService.GetBlockedUsers(userEmail)
	if BlockedErr != nil {
		sentry.CaptureException(err)
		return BlockedErr
	}

	// Use a map to avoid duplicate emails.
	emailSet := make(map[string]struct{})

	// Add friends' emails to the map.
	for _, friend := range friends {
		emailSet[friend.UserEmail] = struct{}{}
	}

	// Add the receiver's emails from the sent requests to the map.
	for _, request := range requests {
		emailSet[request.ReceiverEmail] = struct{}{}
	}

	// Add blocked users' emails to the map.
	for _, blockedUser := range blockedUsers {
		emailSet[blockedUser.UserEmail] = struct{}{}
	}

	// Use a WaitGroup to synchronize the event emission to all emails.
	var wg sync.WaitGroup
	for email := range emailSet {
		wg.Add(1) // Increment the WaitGroup counter.
		go func(email string) {
			defer wg.Done() // Decrement the counter when the goroutine completes.
			// Emit the event to the friend's notification room with the provided data.
			adapter.Gateway.EmitToNotificationRoom(event, email, emitData)
		}(email) // Pass the unique email to the goroutine.
	}
	wg.Wait() // Wait for all goroutines to finish.

	return nil // Return nil indicating success.
}

// endregion
