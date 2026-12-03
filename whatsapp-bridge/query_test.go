package main

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func setupQueryTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dir := t.TempDir()
	mPath := filepath.Join(dir, "messages.db")
	wPath := filepath.Join(dir, "whatsapp.db")

	for path, ddl := range map[string]string{
		mPath: `CREATE TABLE chats (jid TEXT PRIMARY KEY, name TEXT);
			CREATE TABLE messages (id TEXT, chat_jid TEXT, content TEXT, media_key BLOB);
			INSERT INTO chats VALUES ('1@lid', 'Alice');
			INSERT INTO messages VALUES ('m1', '1@lid', 'hi', x'deadbeef');`,
		wPath: `CREATE TABLE whatsmeow_device (jid TEXT, noise_key BLOB, identity_key BLOB);
			CREATE TABLE whatsmeow_sessions (our_jid TEXT, their_id TEXT, session BLOB);
			CREATE TABLE whatsmeow_app_state_sync_keys (jid TEXT, key_id BLOB, key_data BLOB);
			CREATE TABLE whatsmeow_lid_map (lid TEXT PRIMARY KEY, pn TEXT);
			CREATE TABLE whatsmeow_contacts (our_jid TEXT, their_jid TEXT, full_name TEXT);
			INSERT INTO whatsmeow_device VALUES ('me', x'01', x'02');
			INSERT INTO whatsmeow_sessions VALUES ('me', 'x', x'03');
			INSERT INTO whatsmeow_lid_map VALUES ('1', '5511');
			INSERT INTO whatsmeow_contacts VALUES ('me', '5511@s.whatsapp.net', 'Alice A');`,
	} {
		db, err := sql.Open("sqlite3", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(ddl); err != nil {
			t.Fatal(err)
		}
		db.Close()
	}

	old := queryWdbPath
	queryWdbPath = wPath
	t.Cleanup(func() { queryWdbPath = old })

	db, err := openQueryDB(mPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func TestQueryAuthorizerAllows(t *testing.T) {
	db := setupQueryTestDB(t)
	for _, q := range []string{
		`SELECT jid, name FROM chats`,
		`SELECT * FROM messages`,
		`SELECT count(*) FROM messages`,
		`SELECT c.name, l.pn FROM chats c JOIN wdb.whatsmeow_lid_map l ON c.jid = l.lid || '@lid'`,
		`SELECT full_name FROM wdb.whatsmeow_contacts`,
		`SELECT count(*) FROM whatsmeow_lid_map`,
		`SELECT value FROM json_each('[1,2]')`,
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 3) SELECT i FROM n`,
		`WITH x AS (SELECT chat_jid FROM messages) SELECT lower(chat_jid) FROM x`,
	} {
		rows, err := db.Query(q)
		if err != nil {
			t.Errorf("%s: unexpected error: %v", q, err)
			continue
		}
		rows.Close()
	}
}

func TestQueryAuthorizerHidesMediaKey(t *testing.T) {
	db := setupQueryTestDB(t)
	var key []byte
	if err := db.QueryRow(`SELECT media_key FROM messages`).Scan(&key); err != nil {
		t.Fatal(err)
	}
	if key != nil {
		t.Fatalf("media_key leaked: %x", key)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM messages WHERE media_key IS NOT NULL`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("media_key observable through WHERE: %d rows", n)
	}
}

func TestQueryAuthorizerDenies(t *testing.T) {
	db := setupQueryTestDB(t)
	for _, q := range []string{
		`SELECT * FROM wdb.whatsmeow_device`,
		`SELECT noise_key FROM wdb.whatsmeow_device`,
		`SELECT count(*) FROM wdb.whatsmeow_device`,
		`SELECT session FROM wdb.whatsmeow_sessions`,
		`SELECT key_data FROM wdb.whatsmeow_app_state_sync_keys`,
		`SELECT * FROM whatsmeow_device`,
		`SELECT c.name, (SELECT identity_key FROM wdb.whatsmeow_device) FROM chats c`,
		`WITH d AS (SELECT * FROM wdb.whatsmeow_device) SELECT * FROM d`,
		`SELECT * FROM chats WHERE EXISTS (SELECT 1 FROM wdb.whatsmeow_device WHERE hex(noise_key) LIKE '01%')`,
		`SELECT * FROM wdb.sqlite_master`,
		`SELECT * FROM pragma_table_info('whatsmeow_device', 'wdb')`,
		`SELECT load_extension('x')`,
		`SELECT count(*) FROM whatsmeow_device`,
		`SELECT count(*) FROM WHATSMEOW_SESSIONS`,
		`SELECT * FROM sqlite_dbpage('wdb')`,
	} {
		rows, err := db.Query(q)
		if err == nil {
			rows.Close()
			t.Errorf("%s: expected authorization error, got none", q)
			continue
		}
		if !strings.Contains(err.Error(), "not authorized") &&
			!strings.Contains(err.Error(), "prohibited") && !strings.Contains(err.Error(), "no such") {
			t.Errorf("%s: unexpected error kind: %v", q, err)
		}
	}
	// A second statement on the same pool still sees wdb (ATTACH per connection).
	if _, err := db.Query(`SELECT pn FROM wdb.whatsmeow_lid_map`); err != nil {
		t.Fatalf("wdb lost after denied queries: %v", err)
	}
}
