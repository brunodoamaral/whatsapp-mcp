package main

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

// The contacts table must be read once, not once per message: see namesCTE.
func TestNamesQueryReadsContactsOnce(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // ATTACH is per connection
	if _, err := db.Exec(`ATTACH DATABASE ? AS wdb`, filepath.Join(t.TempDir(), "whatsapp.db")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		CREATE TABLE wdb.whatsmeow_contacts (our_jid TEXT, their_jid TEXT, first_name TEXT,
			full_name TEXT, push_name TEXT, PRIMARY KEY (our_jid, their_jid));
		CREATE TABLE messages (id TEXT, chat_jid TEXT, sender TEXT, full_name TEXT, content TEXT,
			timestamp TIMESTAMP, PRIMARY KEY (id, chat_jid));
		CREATE INDEX idx_messages_chat_timestamp ON messages(chat_jid, timestamp);
		INSERT INTO wdb.whatsmeow_contacts VALUES ('me', '1@s.whatsapp.net', '', 'Ana Contact', 'ana');
		INSERT INTO messages VALUES ('a', 'c', '1', 'ana', 'x', 1), ('b', 'c', '2', 'Bob Stored', 'x', 2),
			('d', 'c', '2', '', 'x', 3), ('e', 'c', '3', '', 'x', 4);`); err != nil {
		t.Fatal(err)
	}
	q := namesCTE + ` SELECT COALESCE(cn.display_name, sn.display_name, m.full_name, '') FROM messages m ` +
		namesJoin + ` WHERE m.chat_jid = 'c' ORDER BY m.timestamp, m.id`

	var names []string
	rows, err := db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		names = append(names, n)
	}
	rows.Close()
	if got := strings.Join(names, "|"); got != "Ana Contact|Bob Stored|Bob Stored|" {
		t.Errorf("names = %q", got)
	}

	rows, err = db.Query("EXPLAIN QUERY PLAN " + q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, detail)
	}
	text := strings.Join(plan, "\n")
	if !strings.Contains(text, "MATERIALIZE contact_names") || !strings.Contains(text, "SEARCH cn USING") {
		t.Errorf("contacts are scanned per message; plan:\n%s", text)
	}
}
