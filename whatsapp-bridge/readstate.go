package main

import (
	"context"
	"database/sql"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// Our own read/unread state, one row per chat. An incoming message is unread
// when it is newer than its chat's read_up_to. It is a table of its own, not
// columns on chats, because chats rows are rewritten with INSERT OR REPLACE.
//
// updated_at is when the last applied read/unread action happened. Every
// connect replays old chat marks, and it is what keeps them from undoing
// something newer.
const readStateDDL = `CREATE TABLE chat_read_state (
	chat_jid      TEXT PRIMARY KEY,
	read_up_to    TIMESTAMP,
	marked_unread BOOLEAN NOT NULL DEFAULT 0,
	updated_at    TIMESTAMP
)`

// chat_unread is what consumers read. Statuses and newsletters are left out:
// WhatsApp doesn't count them as unread chats.
const chatUnreadViewDDL = `CREATE VIEW IF NOT EXISTS chat_unread AS
	SELECT c.jid AS chat_jid, c.name AS name, r.read_up_to AS read_up_to,
		COALESCE(r.marked_unread, 0) AS marked_unread,
		(SELECT count(*) FROM messages m
		 WHERE m.chat_jid = c.jid AND m.is_from_me = 0
		   AND m.timestamp > COALESCE(r.read_up_to, '')) AS unread_count
	FROM chats c LEFT JOIN chat_read_state r ON r.chat_jid = c.jid
	WHERE c.jid != 'status@broadcast' AND c.jid NOT LIKE '%@newsletter'`

// initReadState creates the table and view. What was read before tracking
// started is unknown, so on creation every existing chat is taken as read up
// to now. A chat that shows up later has no row, and is unread from its first
// message.
func initReadState(db *sql.DB, now time.Time) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var exists int
	if err := tx.QueryRow(`SELECT count(*) FROM main.sqlite_master WHERE type = 'table' AND name = 'chat_read_state'`).Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		if _, err := tx.Exec(readStateDDL); err != nil {
			return err
		}
		// Our last own message counts as the last action, so an unread mark
		// older than it isn't revived by the replay on connect.
		if _, err := tx.Exec(`INSERT INTO chat_read_state (chat_jid, read_up_to, updated_at)
			SELECT jid, ?, (SELECT max(timestamp) FROM messages WHERE chat_jid = jid AND is_from_me = 1)
			FROM chats`, now.Local()); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(chatUnreadViewDDL); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkChatRead records that everything up to upTo was read, by an action that
// happened at `at`. read_up_to never moves back.
//
// Times are stored in local time, like messages.timestamp, because SQLite
// compares them as text.
func (store *MessageStore) MarkChatRead(chatJID string, upTo, at time.Time) error {
	_, err := store.db.Exec(`INSERT INTO chat_read_state (chat_jid, read_up_to, marked_unread, updated_at)
		VALUES (?, ?, 0, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET
			read_up_to = max(COALESCE(read_up_to, ''), excluded.read_up_to),
			marked_unread = CASE WHEN excluded.updated_at >= COALESCE(updated_at, '') THEN 0 ELSE marked_unread END,
			updated_at = max(COALESCE(updated_at, ''), excluded.updated_at)`,
		chatJID, upTo.Local(), at.Local())
	return err
}

// MarkChatUnread records a manual "mark as unread". It is ignored when a newer
// action is already known.
func (store *MessageStore) MarkChatUnread(chatJID string, at time.Time) error {
	_, err := store.db.Exec(`INSERT INTO chat_read_state (chat_jid, marked_unread, updated_at)
		VALUES (?, 1, ?)
		ON CONFLICT(chat_jid) DO UPDATE SET marked_unread = 1, updated_at = excluded.updated_at
		WHERE excluded.updated_at > COALESCE(updated_at, '')`,
		chatJID, at.Local())
	return err
}

// isEditInReadChat reports whether a message is already stored (so what just
// arrived is an edit of it) in a chat with nothing unread. An edit replaces the
// row with a newer timestamp, which would otherwise make it unread again.
func (store *MessageStore) isEditInReadChat(id, chatJID string) bool {
	var ok bool
	err := store.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM messages WHERE id = ? AND chat_jid = ?)
		AND COALESCE((SELECT unread_count FROM chat_unread WHERE chat_jid = ?), 1) = 0`,
		id, chatJID, chatJID).Scan(&ok)
	return err == nil && ok
}

// extendRead moves read_up_to forward without touching a manual unread mark.
func (store *MessageStore) extendRead(chatJID string, upTo time.Time) error {
	_, err := store.db.Exec(`UPDATE chat_read_state SET read_up_to = max(COALESCE(read_up_to, ''), ?) WHERE chat_jid = ?`,
		upTo.Local(), chatJID)
	return err
}

// seedReadState sets a chat's state from the unread count history sync reports
// at pairing. A chat that already has a state keeps it.
func (store *MessageStore) seedReadState(chatJID string, unread uint32) error {
	_, err := store.db.Exec(`INSERT OR IGNORE INTO chat_read_state (chat_jid, read_up_to)
		SELECT chat_jid, timestamp FROM messages
		WHERE chat_jid = ? AND is_from_me = 0
		ORDER BY timestamp DESC LIMIT 1 OFFSET ?`, chatJID, unread)
	return err
}

// readMessages returns, per chat, the newest timestamp among the given
// message IDs. Looking the chat up by message ID, instead of trusting the
// receipt's JID, finds it whether it is stored under its LID, its phone
// number, or (for broadcast lists) the sender's DM.
func (store *MessageStore) readMessages(ids []types.MessageID) (map[string]time.Time, error) {
	found := map[string]time.Time{}
	for _, id := range ids {
		rows, err := store.db.Query(`SELECT chat_jid, timestamp FROM messages WHERE id = ?`, id)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var chat string
			var ts time.Time
			if err := rows.Scan(&chat, &ts); err != nil {
				rows.Close()
				return nil, err
			}
			if ts.After(found[chat]) {
				found[chat] = ts
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return found, nil
}

// isOwnRead reports whether a receipt means that we read something on another
// device: "read-self" with read receipts turned off, "read" from ourselves
// with them on. A "read" from anyone else is about messages we sent.
func isOwnRead(v *events.Receipt) bool {
	return v.Type == types.ReceiptTypeReadSelf || (v.Type == types.ReceiptTypeRead && v.IsFromMe)
}

// handleReadReceipt applies a read receipt sent by one of our own devices.
func handleReadReceipt(client *whatsmeow.Client, messageStore *MessageStore, v *events.Receipt) {
	if !isOwnRead(v) {
		return
	}
	read, err := messageStore.readMessages(v.MessageIDs)
	if err != nil {
		logger.Warnf("Failed to look up read messages: %v", err)
		return
	}
	if len(read) == 0 {
		// None of them is stored (e.g. a type we don't render): they were
		// sent before they were read, so the time of reading covers them.
		read = map[string]time.Time{}
		for _, jid := range storedChatJIDs(client, messageStore, v.Chat) {
			read[jid] = v.Timestamp
		}
	}
	for chat, upTo := range read {
		tracef("Read on another device: %s up to %s", chat, upTo)
		if err := messageStore.MarkChatRead(chat, upTo, v.Timestamp); err != nil {
			logger.Warnf("Failed to store read state of %s: %v", chat, err)
		}
	}
}

// handleMarkChatAsRead applies a whole chat being marked read or unread on
// another device.
func handleMarkChatAsRead(client *whatsmeow.Client, messageStore *MessageStore, v *events.MarkChatAsRead) {
	if v.Action == nil || v.JID.IsEmpty() {
		return
	}
	upTo := v.Timestamp
	if ts := v.Action.GetMessageRange().GetLastMessageTimestamp(); ts > 0 {
		upTo = time.Unix(ts, 0)
	}
	for i, chat := range storedChatJIDs(client, messageStore, v.JID) {
		var err error
		if v.Action.GetRead() || i > 0 {
			// Only the current form of a chat is marked unread, so it
			// isn't listed twice.
			err = messageStore.MarkChatRead(chat, upTo, v.Timestamp)
		} else {
			err = messageStore.MarkChatUnread(chat, v.Timestamp)
		}
		if err != nil {
			logger.Warnf("Failed to store read state of %s: %v", chat, err)
		}
	}
}

// storedChatJIDs returns the forms of a chat (LID and phone number) that have
// a chats row, most recently active first, or the JID as given when neither has.
func storedChatJIDs(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID) []string {
	forms := []types.JID{jid.ToNonAD()}
	ctx := context.Background()
	switch jid.Server {
	case types.HiddenUserServer:
		if pn, err := client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			forms = append(forms, pn.ToNonAD())
		}
	case types.DefaultUserServer:
		if lid, err := client.Store.LIDs.GetLIDForPN(ctx, jid); err == nil && !lid.IsEmpty() {
			forms = append(forms, lid.ToNonAD())
		}
	}
	return messageStore.storedForms(forms)
}

func (store *MessageStore) storedForms(forms []types.JID) []string {
	first, last := forms[0].String(), forms[len(forms)-1].String()
	rows, err := store.db.Query(`SELECT jid FROM chats WHERE jid IN (?, ?)
		ORDER BY (SELECT max(timestamp) FROM messages WHERE chat_jid = jid) DESC`, first, last)
	if err != nil {
		logger.Warnf("Failed to look up chat %s: %v", first, err)
		return []string{first}
	}
	defer rows.Close()
	var stored []string
	for rows.Next() {
		var jid string
		if err := rows.Scan(&jid); err == nil {
			stored = append(stored, jid)
		}
	}
	if len(stored) == 0 {
		return []string{first}
	}
	return stored
}
