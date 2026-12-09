package adapter

import (
	"fmt"

	"github.com/kwa0x2/swiftchat-backend/utils"
)

// region "handleDisconnect" handles a single socket disconnect.
//
// The online roster is keyed by email with a set of live connection IDs, so a
// multi-device account keeps its single roster entry until its LAST connection
// closes. The mutation and the roster broadcast are serialized with
// presenceBroadcastMu to guarantee ordered, race-free updates.
func (adapter *socketAdapter) handleDisconnect(email, connectionID string) {
	adapter.presenceBroadcastMu.Lock()
	defer adapter.presenceBroadcastMu.Unlock()

	lastConnection := adapter.presence.Disconnect(email, connectionID)
	if lastConnection {
		fmt.Println(email, " is offline (last connection closed, conn=", connectionID, ")")
	} else {
		fmt.Println(email, " still online (other connections remain, conn=", connectionID, " closed)")
	}

	// Broadcast the authoritative deduplicated roster exactly once per
	// disconnect event. Clients replace their whole list with this snapshot.
	adapter.PublishOnlineRoster()
}

// endregion

// region "handleGetOnlineUsers" answers a roster request with the current
// deduplicated online email list via the Socket.IO acknowledgement. This gives
// clients (and the verification harness) a deterministic resync path that does
// not depend on having observed every broadcast, e.g. after a reconnect.
func (adapter *socketAdapter) handleGetOnlineUsers(args ...any) {
	_, callback := utils.ExtractArgs(args)
	if callback == nil {
		return
	}
	roster := adapter.PresenceSnapshot()
	callback([]interface{}{roster}, nil)
}

// endregion
