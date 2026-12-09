package service

import (
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/repository"
	"github.com/kwa0x2/swiftchat-backend/types"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// These integration tests exercise the real transactional message/room path
// against Postgres. They only run when SWIFTCHAT_TEST_DSN is set (the local
// verification stack uses postgres://swiftchat:swiftchat@localhost:5439/swiftchat).
// In plain `go test ./...` environments without the DSN they are skipped.
func gsbTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("SWIFTCHAT_TEST_DSN")
	if dsn == "" {
		t.Skip("SWIFTCHAT_TEST_DSN not set; skipping Postgres integration test")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	if err := sqlDB.Ping(); err != nil {
		t.Fatalf("ping db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

type gsbTxFixtures struct {
	db            *gorm.DB
	messageSvc    IMessageService
	roomID        uuid.UUID
	user1ID       string
	user2ID       string
	marker        string
}

func gsbSetupTxFixtures(t *testing.T) *gsbTxFixtures {
	t.Helper()
	db := gsbTestDB(t)
	marker := "txtest" + uuid.NewString()[:8]
	u1 := "u1-" + marker
	u2 := "u2-" + marker
	email1 := marker + "-a@test.local"
	email2 := marker + "-b@test.local"

	for _, u := range []models.User{
		{UserID: u1, UserEmail: email1, UserName: ("n" + marker)[:9], UserPhoto: ""},
		{UserID: u2, UserEmail: email2, UserName: ("m" + marker)[:9], UserPhoto: ""},
	} {
		if err := db.Create(&u).Error; err != nil {
			t.Fatalf("create user %s: %v", u.UserID, err)
		}
	}
	t.Cleanup(func() {
		db.Exec(`DELETE FROM "MESSAGE" WHERE room_id IN (SELECT room_id FROM "ROOM" WHERE created_user_id IN ?)`, []string{u1, u2})
		db.Exec(`DELETE FROM "USER_ROOM" WHERE user_id IN ?`, []string{u1, u2})
		db.Exec(`DELETE FROM "ROOM" WHERE created_user_id IN ?`, []string{u1, u2})
		db.Exec(`DELETE FROM "USER" WHERE user_id IN ?`, []string{u1, u2})
	})

	roomRepo := repository.NewRoomRepository(db)
	userRoomRepo := repository.NewUserRoomRepository(db)
	userRoomSvc := NewUserRoomService(userRoomRepo)
	roomSvc := NewRoomService(roomRepo, userRoomSvc)
	msgRepo := repository.NewMessageRepository(db)
	msgSvc := NewMessageService(msgRepo, roomSvc)

	roomIDStr, err := roomSvc.CreateAndAddUsers(u1, u2)
	if err != nil {
		t.Fatalf("create room: %v", err)
	}
	roomID, err := uuid.Parse(roomIDStr)
	if err != nil {
		t.Fatalf("parse room id: %v", err)
	}
	return &gsbTxFixtures{
		db:         db,
		messageSvc: msgSvc,
		roomID:     roomID,
		user1ID:    u1,
		user2ID:    u2,
		marker:     marker,
	}
}

func TestInsertAndUpdateRoom_Concurrent50_SelfConsistent(t *testing.T) {
	f := gsbSetupTxFixtures(t)
	const n = 50
	var wg sync.WaitGroup
	errs := make(chan error, n)
	ids := make(chan uuid.UUID, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msg := &models.Message{
				SenderID:       f.user1ID,
				MessageContent: fmt.Sprintf("%s-conc-%03d", f.marker, i),
				RoomID:         f.roomID,
				MessageType:    types.Text,
			}
			added, err := f.messageSvc.InsertAndUpdateRoom(msg)
			if err != nil {
				errs <- err
				return
			}
			ids <- added.MessageID
		}(i)
	}
	wg.Wait()
	close(errs)
	close(ids)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent send failed: %v", err)
		}
	}
	idSet := map[uuid.UUID]struct{}{}
	for id := range ids {
		if _, dup := idSet[id]; dup {
			t.Fatalf("duplicate message id %s", id)
		}
		idSet[id] = struct{}{}
	}
	if len(idSet) != n {
		t.Fatalf("expected %d distinct ids, got %d", n, len(idSet))
	}

	var count int64
	if err := f.db.Model(&models.Message{}).Where("room_id = ?", f.roomID).Count(&count).Error; err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if count != n {
		t.Fatalf("history count = %d, want %d", count, n)
	}

	var room models.Room
	if err := f.db.Where("room_id = ?", f.roomID).First(&room).Error; err != nil {
		t.Fatalf("load room: %v", err)
	}
	if _, ok := idSet[room.LastMessageID]; !ok {
		t.Fatalf("ROOM.last_message_id %s is not one of the %d sent messages", room.LastMessageID, n)
	}
	var referenced int64
	f.db.Model(&models.Message{}).Where("message_id = ?", room.LastMessageID).Count(&referenced)
	if referenced != 1 {
		t.Fatalf("last_message_id does not reference an existing MESSAGE row (count=%d)", referenced)
	}

	// Reader is user2: all messages were sent by user1 and are live -> all readed.
	if err := f.messageSvc.ReadMessageByRoomId(f.user2ID, f.roomID.String(), nil); err != nil {
		t.Fatalf("read room: %v", err)
	}
	var readCount int64
	f.db.Model(&models.Message{}).
		Where(`room_id = ? AND "deletedAt" IS NULL AND message_read_status = ?`, f.roomID, types.Readed).
		Count(&readCount)
	if readCount != n {
		t.Fatalf("read status self-consistency: %d/%d readed", readCount, n)
	}
}

func TestInsertAndUpdateRoom_FailureRollback_NoResidue(t *testing.T) {
	f := gsbSetupTxFixtures(t)

	// One valid baseline message so the room has a known last message.
	base, err := f.messageSvc.InsertAndUpdateRoom(&models.Message{
		SenderID: f.user1ID, MessageContent: f.marker + "-base", RoomID: f.roomID, MessageType: types.Text,
	})
	if err != nil {
		t.Fatalf("base send: %v", err)
	}
	var roomBefore models.Room
	if err := f.db.Where("room_id = ?", f.roomID).First(&roomBefore).Error; err != nil {
		t.Fatalf("load room before: %v", err)
	}

	// Invalid enum value -> MESSAGE insert fails -> transaction rolls back.
	_, err = f.messageSvc.InsertAndUpdateRoom(&models.Message{
		SenderID: f.user1ID, MessageContent: f.marker + "-bogus", RoomID: f.roomID, MessageType: types.MessageType("not_a_type"),
	})
	if err == nil {
		t.Fatal("expected error for invalid message_type, got nil")
	}
	var bogusCount int64
	f.db.Model(&models.Message{}).Where("message_content = ?", f.marker+"-bogus").Count(&bogusCount)
	if bogusCount != 0 {
		t.Fatalf("failed message residue count=%d", bogusCount)
	}

	// Nonexistent room -> FK violation -> rollback.
	ghostRoom := uuid.New()
	_, err = f.messageSvc.InsertAndUpdateRoom(&models.Message{
		SenderID: f.user1ID, MessageContent: f.marker + "-ghost", RoomID: ghostRoom, MessageType: types.Text,
	})
	if err == nil {
		t.Fatal("expected error for nonexistent room, got nil")
	}
	var ghostCount int64
	f.db.Model(&models.Message{}).Where("room_id = ?", ghostRoom).Count(&ghostCount)
	if ghostCount != 0 {
		t.Fatalf("ghost room residue count=%d", ghostCount)
	}

	// Room last message unchanged and still points at the base message.
	var roomAfter models.Room
	if err := f.db.Where("room_id = ?", f.roomID).First(&roomAfter).Error; err != nil {
		t.Fatalf("load room after: %v", err)
	}
	if roomAfter.LastMessageID != base.MessageID {
		t.Fatalf("last_message_id changed: before=%s after=%s base=%s", roomBefore.LastMessageID, roomAfter.LastMessageID, base.MessageID)
	}
	if roomAfter.LastMessageID.String() != base.MessageID.String() {
		t.Fatalf("last_message_id mismatch")
	}
}

func TestReadRoom_NeverRewritesDeletedMessages(t *testing.T) {
	f := gsbSetupTxFixtures(t)

	live, err := f.messageSvc.InsertAndUpdateRoom(&models.Message{
		SenderID: f.user1ID, MessageContent: f.marker + "-live", RoomID: f.roomID, MessageType: types.Text,
	})
	if err != nil {
		t.Fatalf("live send: %v", err)
	}
	deleted, err := f.messageSvc.InsertAndUpdateRoom(&models.Message{
		SenderID: f.user1ID, MessageContent: f.marker + "-deleted", RoomID: f.roomID, MessageType: types.Text,
	})
	if err != nil {
		t.Fatalf("deleted-candidate send: %v", err)
	}
	if err := f.messageSvc.DeleteById(deleted.MessageID); err != nil {
		t.Fatalf("soft delete: %v", err)
	}

	// Reader user2 marks the whole room read.
	if err := f.messageSvc.ReadMessageByRoomId(f.user2ID, f.roomID.String(), nil); err != nil {
		t.Fatalf("read room: %v", err)
	}

	history, err := f.messageSvc.GetMessageHistoryByRoomID(f.roomID)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	byID := map[uuid.UUID]*models.Message{}
	for _, m := range history {
		byID[m.MessageID] = m
	}
	liveRow := byID[live.MessageID]
	delRow := byID[deleted.MessageID]
	if liveRow == nil || delRow == nil {
		t.Fatalf("history missing rows: live=%v deleted=%v", liveRow != nil, delRow != nil)
	}
	if liveRow.MessageReadStatus != types.Readed {
		t.Fatalf("live message should be readed, got %q", liveRow.MessageReadStatus)
	}
	if delRow.MessageReadStatus != types.Unread {
		t.Fatalf("deleted message must keep unread status, got %q", delRow.MessageReadStatus)
	}
	if delRow.MessageContent != "" {
		t.Fatalf("deleted history content must be empty, got %q", delRow.MessageContent)
	}
	if !delRow.DeletedAt.Valid {
		t.Fatal("deleted message must retain DeletedAt marker")
	}

	// Explicit read of the deleted id is also a no-op.
	idStr := deleted.MessageID.String()
	if err := f.messageSvc.ReadMessageByRoomId(f.user2ID, f.roomID.String(), &idStr); err != nil {
		t.Fatalf("explicit read: %v", err)
	}
	var status types.ReadStatus
	f.db.Unscoped().Model(&models.Message{}).Where("message_id = ?", deleted.MessageID).Select("message_read_status").Scan(&status)
	if status != types.Unread {
		t.Fatalf("explicit read rewrote deleted message status to %q", status)
	}
}
