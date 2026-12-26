package main

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

var readT0 = time.Date(2026, 12, 26, 12, 0, 0, 0, time.Local)

func at(min int) time.Time { return readT0.Add(time.Duration(min) * time.Minute) }

func setupReadStateDB(t *testing.T) (*MessageStore, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "messages.db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE chats (jid TEXT PRIMARY KEY, name TEXT);
		CREATE TABLE messages (id TEXT, chat_jid TEXT, timestamp TIMESTAMP, is_from_me BOOLEAN, PRIMARY KEY (id, chat_jid))`); err != nil {
		t.Fatal(err)
	}
	return &MessageStore{db: db}, path
}

func addMsg(t *testing.T, s *MessageStore, chat, id string, ts time.Time, fromMe bool) {
	t.Helper()
	if _, err := s.db.Exec(`INSERT OR IGNORE INTO chats VALUES (?, ?)`, chat, chat); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO messages VALUES (?, ?, ?, ?)`, id, chat, ts, fromMe); err != nil {
		t.Fatal(err)
	}
}

func checkUnread(t *testing.T, s *MessageStore, step, chat string, count int, marked bool) {
	t.Helper()
	var n int
	var m bool
	if err := s.db.QueryRow(`SELECT unread_count, marked_unread FROM chat_unread WHERE chat_jid = ?`, chat).Scan(&n, &m); err != nil {
		t.Fatalf("%s: %v", step, err)
	}
	if n != count || m != marked {
		t.Errorf("%s: got unread=%d marked=%v, want unread=%d marked=%v", step, n, m, count, marked)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestReadState(t *testing.T) {
	s, _ := setupReadStateDB(t)
	addMsg(t, s, "a@lid", "old", at(-10), false)
	must(t, initReadState(s.db, at(0)))
	checkUnread(t, s, "existing chat starts read", "a@lid", 0, false)

	addMsg(t, s, "a@lid", "m1", at(1), false)
	addMsg(t, s, "a@lid", "m2", at(2), false)
	addMsg(t, s, "new@lid", "n1", at(2), false)
	must(t, initReadState(s.db, at(3))) // a restart must not seed again
	checkUnread(t, s, "two new", "a@lid", 2, false)
	checkUnread(t, s, "chat first seen after tracking began", "new@lid", 1, false)

	read, err := s.readMessages([]types.MessageID{"m1", "unknown"})
	must(t, err)
	if len(read) != 1 || !read["a@lid"].Equal(at(1)) {
		t.Fatalf("readMessages = %v", read)
	}
	must(t, s.MarkChatRead("a@lid", read["a@lid"], at(5)))
	checkUnread(t, s, "read only m1", "a@lid", 1, false)
	must(t, s.MarkChatRead("a@lid", at(2).UTC(), at(6).UTC()))
	checkUnread(t, s, "read m2, UTC input", "a@lid", 0, false)
	must(t, s.MarkChatRead("a@lid", at(1), at(1)))
	checkUnread(t, s, "older read doesn't move back", "a@lid", 0, false)

	must(t, s.MarkChatUnread("a@lid", at(4)))
	checkUnread(t, s, "stale unread mark ignored", "a@lid", 0, false)
	must(t, s.MarkChatUnread("a@lid", at(7)))
	checkUnread(t, s, "marked unread", "a@lid", 0, true)
	must(t, s.MarkChatRead("a@lid", at(2), at(6)))
	checkUnread(t, s, "stale read keeps the mark", "a@lid", 0, true)
	must(t, s.MarkChatRead("a@lid", at(2), at(8)))
	must(t, s.MarkChatUnread("a@lid", at(7)))
	checkUnread(t, s, "replayed mark doesn't come back", "a@lid", 0, false)
}

func TestEditKeepsChatRead(t *testing.T) {
	s, _ := setupReadStateDB(t)
	must(t, initReadState(s.db, at(0)))
	addMsg(t, s, "a@lid", "m1", at(1), false)
	if s.isEditInReadChat("m1", "a@lid") {
		t.Error("unread message reported as read")
	}
	must(t, s.MarkChatRead("a@lid", at(1), at(1)))
	must(t, s.MarkChatUnread("a@lid", at(2)))
	if !s.isEditInReadChat("m1", "a@lid") || s.isEditInReadChat("m2", "a@lid") {
		t.Error("want m1 seen as an edit in a read chat, and new m2 not")
	}
	_, err := s.db.Exec(`UPDATE messages SET timestamp = ? WHERE id = 'm1'`, at(3))
	must(t, err)
	must(t, s.extendRead("a@lid", at(3)))
	checkUnread(t, s, "edit stays read, mark stays", "a@lid", 0, true)
}

func TestStoredFormsNewestFirst(t *testing.T) {
	s, _ := setupReadStateDB(t)
	pn := types.NewJID("55", types.DefaultUserServer)
	lid := types.NewJID("1", types.HiddenUserServer)
	if got := s.storedForms([]types.JID{pn, lid}); len(got) != 1 || got[0] != pn.String() {
		t.Errorf("none stored: %v", got)
	}
	addMsg(t, s, pn.String(), "old", at(1), false)
	addMsg(t, s, lid.String(), "new", at(2), false)
	if got := s.storedForms([]types.JID{pn, lid}); len(got) != 2 || got[0] != lid.String() {
		t.Errorf("want LID chat first: %v", got)
	}
	if got := s.storedForms([]types.JID{pn}); len(got) != 1 || got[0] != pn.String() {
		t.Errorf("single form: %v", got)
	}
}

func TestSeedReadStateFromHistory(t *testing.T) {
	s, _ := setupReadStateDB(t)
	must(t, initReadState(s.db, at(0)))
	for i, id := range []string{"1", "2", "3"} {
		addMsg(t, s, "a@lid", id, at(i-10), false)
		addMsg(t, s, "b@lid", id, at(i-10), false)
	}
	must(t, s.seedReadState("a@lid", 2))
	must(t, s.seedReadState("b@lid", 0))
	checkUnread(t, s, "two unread", "a@lid", 2, false)
	checkUnread(t, s, "all read", "b@lid", 0, false)
	must(t, s.seedReadState("a@lid", 0))
	checkUnread(t, s, "existing state kept", "a@lid", 2, false)
}

func TestIsOwnRead(t *testing.T) {
	for _, c := range []struct {
		typ    types.ReceiptType
		fromMe bool
		want   bool
	}{
		{types.ReceiptTypeReadSelf, true, true},
		{types.ReceiptTypeRead, true, true},
		{types.ReceiptTypeRead, false, false},
		{types.ReceiptTypeDelivered, true, false},
		{types.ReceiptTypeSender, true, false},
	} {
		r := &events.Receipt{Type: c.typ}
		r.IsFromMe = c.fromMe
		if got := isOwnRead(r); got != c.want {
			t.Errorf("%q fromMe=%v: got %v", c.typ, c.fromMe, got)
		}
	}
}

func TestQueryReadsChatUnread(t *testing.T) {
	s, path := setupReadStateDB(t)
	must(t, initReadState(s.db, at(0)))
	addMsg(t, s, "a@lid", "m1", at(1), false)
	db, err := openQueryDB(path)
	must(t, err)
	defer db.Close()
	for _, q := range []string{
		`SELECT unread_count FROM chat_unread WHERE unread_count > 0 OR marked_unread`,
		`SELECT count(*) FROM chat_unread`,
	} {
		var n int
		if err := db.QueryRow(q).Scan(&n); err != nil || n != 1 {
			t.Errorf("%s: n=%d err=%v", q, n, err)
		}
	}
}
