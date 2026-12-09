package hnet

import (
	"sync"
)

// PlayerCollection is the concurrency-safe registry of live sessions for a
// server (and the per-host set of spectators).
//
// Every map access goes through mu. Entries are keyed by account id and by
// display name. Removal is identity conditional: Remove only deletes a
// mapping when it still points at the exact Player passed in, so the late
// cleanup of a session that was superseded by a fresh duplicate login can
// never delete the replacement session.
//
// A PlayerCollection value must not be copied after first use. All users
// hold it either as a pointer field of a pointer-receiver struct or through
// the value returned by NewPlayerCollection at construction time.
type PlayerCollection struct {
	mu      sync.RWMutex
	idMap   map[uint32]*Player
	nameMap map[string]*Player
}

func NewPlayerCollection() PlayerCollection {
	return PlayerCollection{
		idMap:   make(map[uint32]*Player),
		nameMap: make(map[string]*Player),
	}
}

// Add registers (or replaces) the player's id/name mappings.
func (collection *PlayerCollection) Add(player *Player) {
	if collection == nil || player == nil || player.Info == nil {
		return
	}

	collection.mu.Lock()
	defer collection.mu.Unlock()

	collection.idMap[player.Info.Id] = player

	if player.Info.Name != "" {
		collection.nameMap[player.Info.Name] = player
	}
}

// Remove unregisters the player only if the maps currently reference this
// exact session. This makes duplicate-login eviction safe: the old session's
// deferred disconnect cleanup is a no-op for mappings that now belong to the
// new session.
func (collection *PlayerCollection) Remove(player *Player) {
	if collection == nil || player == nil || player.Info == nil {
		return
	}

	collection.mu.Lock()
	defer collection.mu.Unlock()

	if current, ok := collection.idMap[player.Info.Id]; ok && current == player {
		delete(collection.idMap, player.Info.Id)
	}

	if player.Info.Name != "" {
		if current, ok := collection.nameMap[player.Info.Name]; ok && current == player {
			delete(collection.nameMap, player.Info.Name)
		}
	}
}

// Count returns the number of registered sessions keyed by account id.
func (collection *PlayerCollection) Count() int {
	if collection == nil {
		return 0
	}

	collection.mu.RLock()
	defer collection.mu.RUnlock()

	return len(collection.idMap)
}

func (collection *PlayerCollection) ByID(id uint32) *Player {
	if collection == nil {
		return nil
	}

	collection.mu.RLock()
	defer collection.mu.RUnlock()

	return collection.idMap[id]
}

func (collection *PlayerCollection) ByName(name string) *Player {
	if collection == nil {
		return nil
	}

	collection.mu.RLock()
	defer collection.mu.RUnlock()

	return collection.nameMap[name]
}

// All returns a stable snapshot of the registered players as pointers.
// Pointers are returned because Player contains mutexes and nested
// collections and must never be copied by value.
func (collection *PlayerCollection) All() []*Player {
	if collection == nil {
		return nil
	}

	collection.mu.RLock()
	defer collection.mu.RUnlock()

	players := make([]*Player, 0, len(collection.idMap))

	for _, player := range collection.idMap {
		players = append(players, player)
	}

	return players
}

// Drain removes every entry and returns the snapshot that was removed. It
// is used when a host session tears down so its spectator set is cleared
// atomically with the relationship reset.
func (collection *PlayerCollection) Drain() []*Player {
	if collection == nil {
		return nil
	}

	collection.mu.Lock()
	defer collection.mu.Unlock()

	players := make([]*Player, 0, len(collection.idMap))

	for _, player := range collection.idMap {
		players = append(players, player)
	}

	collection.idMap = make(map[uint32]*Player)
	collection.nameMap = make(map[string]*Player)

	return players
}

// Broadcast sends a packet to every player in the collection. The recipient
// snapshot is taken under the read lock; network writes happen without the
// lock so a slow client cannot block registry operations.
func (collection *PlayerCollection) Broadcast(packetId uint32, packet Serializable) {
	for _, player := range collection.All() {
		if player == nil {
			continue
		}

		player.LogOutgoingPacket(packetId, packet)
		_ = player.SendPacket(packetId, packet)
	}
}
