package main

import (
	"database/sql"
	"fmt"
	"os"
	"sort"
	"time"
	"strings"

	"github.com/blevesearch/bleve/v2"
	_ "github.com/mattn/go-sqlite3"
)

// Message represents a chat message for our client
type Message struct {
	Time      time.Time
	Sender    string
	FullName  string
	Content   string
	IsFromMe  bool
	MediaType string
	Filename  string
	ReplyToID string
}

// MessageStore handles message persistence (SQLite) and search (bleve + embeddings).
type MessageStore struct {
	db       *sql.DB
	index    bleve.Index
	embedder *Embedder
}

// NewMessageStore initialises the SQLite database, the bleve index (with vector
// support when available), and the ONNX embedding model.
func NewMessageStore() (*MessageStore, error) {
	return newMessageStore(true)
}

// NewMessageStoreDBOnly opens just the SQLite database, leaving the bleve index
// and the embedder uninitialised. bleve takes an exclusive lock on its index
// directory, so this is what lets the transcription backfill run alongside the
// live bridge instead of requiring it to be stopped. Only safe when the caller
// does not touch the index — see --transcribe-backfill --skip-index, which is
// meant to be followed by a full --reindex.
func NewMessageStoreDBOnly() (*MessageStore, error) {
	return newMessageStore(false)
}

func newMessageStore(withIndex bool) (*MessageStore, error) {
	if err := os.MkdirAll("store", 0755); err != nil {
		return nil, fmt.Errorf("failed to create store directory: %v", err)
	}

	db, err := sql.Open("sqlite3", "file:store/messages.db?_foreign_keys=on&_journal_mode=WAL&_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("failed to open message database: %v", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)    // keep the single connection alive so ATTACH persists
	db.SetConnMaxLifetime(0) // never expire the connection

	// Attach whatsapp.db (read-only) so queries can resolve contact names from whatsmeow_contacts.
	if _, attachErr := db.Exec(`ATTACH DATABASE 'file:store/whatsapp.db?mode=ro' AS wdb`); attachErr != nil {
		fmt.Printf("Warning: could not attach whatsapp.db for contact name lookup: %v\n", attachErr)
	}

	// Performance pragmas: memory-mapped I/O reduces disk overhead for large scans;
	// temp_store keeps CTE materialisation and sort buffers in RAM.
	_, _ = db.Exec(`PRAGMA mmap_size = 2147483648`)
	_, _ = db.Exec(`PRAGMA temp_store = MEMORY`)

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS chats (
			jid TEXT PRIMARY KEY,
			name TEXT,
			last_message_time TIMESTAMP,
			muted BOOLEAN DEFAULT FALSE
		);

		CREATE TABLE IF NOT EXISTS messages (
			id TEXT,
			chat_jid TEXT,
			sender TEXT,
			full_name TEXT,
			content TEXT,
			timestamp TIMESTAMP,
			is_from_me BOOLEAN,
			media_type TEXT,
			filename TEXT,
			url TEXT,
			media_key BLOB,
			file_sha256 BLOB,
			file_enc_sha256 BLOB,
			file_length INTEGER,
			reply_to_id TEXT,
			PRIMARY KEY (id, chat_jid),
			FOREIGN KEY (chat_jid) REFERENCES chats(jid)
		);

		CREATE INDEX IF NOT EXISTS idx_messages_chat_timestamp ON messages(chat_jid, timestamp);
	`)
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create tables: %v", err)
	}

	// Migration: add reply_to_id column to existing databases.
	_, _ = db.Exec(`ALTER TABLE messages ADD COLUMN reply_to_id TEXT`)

	// Migration: transcript_status tracks the voice-note transcription pipeline.
	// NULL means "not applicable" (non-audio, or audio predating this column);
	// see transcribe.go for the state machine. It doubles as the work queue, so
	// it gets a partial index over the states the workers poll for.
	_, _ = db.Exec(`ALTER TABLE messages ADD COLUMN transcript_status TEXT`)
	_, _ = db.Exec(`CREATE INDEX IF NOT EXISTS idx_messages_transcript_status
		ON messages(transcript_status) WHERE transcript_status IS NOT NULL`)

	// Migration: business and structured message types (extract.go). kind is
	// NULL for plain text and ordinary media; raw_json keeps the sanitized
	// proto of those richer types so a renderer can be fixed against what
	// actually arrived.
	_, _ = db.Exec(`ALTER TABLE messages ADD COLUMN kind TEXT`)
	_, _ = db.Exec(`ALTER TABLE messages ADD COLUMN raw_json TEXT`)

	// Messages no extractor understands are kept here rather than as empty
	// rows in messages, which every consumer (catch-up, /api/query callers)
	// would otherwise have to filter out.
	_, _ = db.Exec(`CREATE TABLE IF NOT EXISTS unhandled_messages (
		id TEXT,
		chat_jid TEXT,
		sender TEXT,
		timestamp TIMESTAMP,
		is_from_me BOOLEAN,
		kind TEXT,
		raw_json TEXT,
		PRIMARY KEY (id, chat_jid)
	)`)

	// Which messages we have read on our other devices (readstate.go).
	if err := initReadState(db, time.Now()); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to set up read state: %v", err)
	}

	if !withIndex {
		return &MessageStore{db: db}, nil
	}

	// Initialise embedder (best-effort — search still works text-only without it).
	logger.Infof("Initialising embedding model...")
	embedder, err := NewEmbedder(defaultEmbeddingModelID, defaultEmbeddingOnnxFile)
	if err != nil {
		logger.Warnf("Embedding model unavailable, falling back to text-only search: %v", err)
		embedder = nil
	} else {
		searchEnabled = true
		logger.Infof("Embedding model ready (dim=%d)", embedder.EmbDim())
	}

	// If we have an embedder, we need a vector-capable index. If the existing
	// index was created without vector fields, delete and recreate it.
	embDim := 0
	if embedder != nil {
		embDim = embedder.EmbDim()
	}

	index, err := openOrCreateIndex(embDim)
	if err != nil {
		if embedder != nil {
			embedder.Close()
		}
		db.Close()
		return nil, err
	}

	return &MessageStore{db: db, index: index, embedder: embedder}, nil
}

// Close releases all resources.
func (store *MessageStore) Close() error {
	if store.embedder != nil {
		store.embedder.Close()
	}
	if store.index != nil {
		store.index.Close()
	}
	return store.db.Close()
}

// Store a chat in the database
func (store *MessageStore) StoreChat(jid, name string, lastMessageTime time.Time) error {
	_, err := store.db.Exec(
		"INSERT OR REPLACE INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
		jid, name, lastMessageTime,
	)
	return err
}

// Helper to dereference string pointers for database storage
func stringPtrValue(s *string) interface{} {
	if s == nil {
		return nil
	}
	return *s
}

// nullableString returns nil for empty strings so they are stored as NULL.
func nullableString(s string) interface{} {
	if s == "" {
		return nil
	}
	return s
}

// Store a message in the database
func (store *MessageStore) StoreMessage(id, chatJID, sender, fullName string, content string, timestamp time.Time, isFromMe bool,
	mediaType, filename, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64, replyToID string,
	kind, rawJSON string) error {
	// Only store if there's actual content or media
	if content == "" && mediaType == "" {
		return nil
	}

	// INSERT OR REPLACE deletes and re-inserts the row, so a message redelivered
	// by history sync would otherwise wipe a transcript that has already landed.
	// Both content and transcript_status therefore fall back to the stored values
	// when the incoming message carries no text of its own. A fresh voice note
	// (audio, no caption) enters the pipeline as 'pending'.
	_, err := store.db.Exec(
		`INSERT OR REPLACE INTO messages
		(id, chat_jid, sender, full_name, content, timestamp, is_from_me, media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length, reply_to_id, transcript_status, kind, raw_json)
		VALUES (?, ?, ?, ?,
			COALESCE(NULLIF(?, ''), (SELECT content FROM messages WHERE id = ? AND chat_jid = ?)),
			?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
			COALESCE((SELECT transcript_status FROM messages WHERE id = ? AND chat_jid = ?),
			         CASE WHEN ? = 'audio' AND ? = '' THEN 'pending' END),
			?, ?)`,
		id, chatJID, sender, fullName,
		content, id, chatJID,
		timestamp, isFromMe, mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, nullableString(replyToID),
		id, chatJID,
		mediaType, content,
		nullableString(kind), nullableString(rawJSON),
	)
	if err != nil {
		return err
	}

	// Index message in bleve (with embedding if available).
	indexMessage(store.index, store.embedder, store.db, id, chatJID, sender, fullName, content, timestamp, isFromMe, mediaType, filename)

	return nil
}

// StoreUnhandled keeps a message no extractor could render (extract.go), so
// support for its type can be added, and checked, against real examples.
func (store *MessageStore) StoreUnhandled(id, chatJID, sender string, timestamp time.Time, isFromMe bool, kind, rawJSON string) error {
	_, err := store.db.Exec(
		`INSERT OR REPLACE INTO unhandled_messages (id, chat_jid, sender, timestamp, is_from_me, kind, raw_json)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		id, chatJID, sender, timestamp, isFromMe, kind, rawJSON)
	return err
}

// Get a single message by ID
func (store *MessageStore) GetMessage(id string, chatJID string) (*Message, error) {
	var msg Message
	var timestamp time.Time
	var mediaType, filename, replyToID sql.NullString
	err := store.db.QueryRow(
		"SELECT sender, COALESCE(full_name, ''), COALESCE(content, ''), timestamp, is_from_me, media_type, filename, reply_to_id FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&msg.Sender, &msg.FullName, &msg.Content, &timestamp, &msg.IsFromMe, &mediaType, &filename, &replyToID)

	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("message not found")
		}
		return nil, err
	}

	msg.Time = timestamp
	if mediaType.Valid {
		msg.MediaType = mediaType.String
	}
	if filename.Valid {
		msg.Filename = filename.String
	}
	if replyToID.Valid {
		msg.ReplyToID = replyToID.String
	}
	return &msg, nil
}

// Get messages from a chat
func (store *MessageStore) GetMessages(chatJID string, limit int) ([]Message, error) {
	rows, err := store.db.Query(
		"SELECT sender, COALESCE(full_name, ''), COALESCE(content, ''), timestamp, is_from_me, media_type, filename, reply_to_id FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT ?",
		chatJID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []Message
	for rows.Next() {
		var msg Message
		var timestamp time.Time
		var mediaType, filename, replyToID sql.NullString
		err := rows.Scan(&msg.Sender, &msg.FullName, &msg.Content, &timestamp, &msg.IsFromMe, &mediaType, &filename, &replyToID)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		if mediaType.Valid {
			msg.MediaType = mediaType.String
		}
		if filename.Valid {
			msg.Filename = filename.String
		}
		if replyToID.Valid {
			msg.ReplyToID = replyToID.String
		}
		messages = append(messages, msg)
	}

	return messages, nil
}

// Get all chats
func (store *MessageStore) GetChats() (map[string]time.Time, error) {
	rows, err := store.db.Query("SELECT jid, last_message_time FROM chats ORDER BY last_message_time DESC")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chats := make(map[string]time.Time)
	for rows.Next() {
		var jid string
		var lastMessageTime time.Time
		err := rows.Scan(&jid, &lastMessageTime)
		if err != nil {
			return nil, err
		}
		chats[jid] = lastMessageTime
	}

	return chats, nil
}

// ReIndexAllMessages delegates to the search module.
// chatFilter is an optional partial JID string; pass "" to reindex everything.
func (store *MessageStore) ReIndexAllMessages(maxRows int, chatFilter string) error {
	return reIndexAllMessages(store, maxRows, chatFilter)
}

// GetChatNameByJID returns the stored name for a chat, or "" if not found.
func (store *MessageStore) GetChatNameByJID(chatJID string) string {
	var name sql.NullString
	err := store.db.QueryRow("SELECT name FROM chats WHERE jid = ?", chatJID).Scan(&name)
	if err != nil || !name.Valid {
		return ""
	}
	return name.String
}

// Get mute status for a chat
func (store *MessageStore) IsChatMuted(chatJID string) (bool, error) {
	var muted bool
	err := store.db.QueryRow("SELECT muted FROM chats WHERE jid = ?", chatJID).Scan(&muted)
	if err == sql.ErrNoRows {
		return false, nil // Default to not muted
	}
	return muted, err
}

// Set mute status for a chat
func (store *MessageStore) SetChatMuted(chatJID string, muted bool) error {
	_, err := store.db.Exec("UPDATE chats SET muted = ? WHERE jid = ?", muted, chatJID)
	return err
}

// calculateUserMessageRatio calculates the ratio of user's messages in a chat.
func (store *MessageStore) calculateUserMessageRatio(chatJID string) (float64, error) {
	var totalMessages, userMessages int
	err := store.db.QueryRow(`
		SELECT COUNT(*) as total,
		       SUM(CASE WHEN is_from_me = 1 THEN 1 ELSE 0 END) as user
		FROM messages
		WHERE chat_jid = ?
	`, chatJID).Scan(&totalMessages, &userMessages)
	if err != nil {
		return 0, err
	}
	if totalMessages == 0 {
		return 0, nil
	}
	return float64(userMessages) / float64(totalMessages), nil
}

// MessageFilter holds optional constraints for GetMessagesFiltered.
type MessageFilter struct {
	Limit  int
	Offset int
	Start  *time.Time
	End    *time.Time
}

// GetMessagesFiltered returns messages for a chat with optional date range and
// pagination. Results are ordered newest-first.
func (store *MessageStore) GetMessagesFiltered(chatJID string, f MessageFilter) ([]MessageWithID, error) {
	query := "SELECT id, sender, COALESCE(full_name, ''), COALESCE(content, ''), timestamp, is_from_me, media_type, filename, reply_to_id, COALESCE(kind, '') FROM messages WHERE chat_jid = ?"
	args := []interface{}{chatJID}

	if f.Start != nil {
		query += " AND timestamp >= ?"
		args = append(args, *f.Start)
	}
	if f.End != nil {
		query += " AND timestamp <= ?"
		args = append(args, *f.End)
	}

	query += " ORDER BY timestamp DESC LIMIT ? OFFSET ?"
	args = append(args, f.Limit, f.Offset)

	rows, err := store.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var messages []MessageWithID
	for rows.Next() {
		var msg MessageWithID
		var timestamp time.Time
		var mediaType, filename, replyToID sql.NullString
		err := rows.Scan(&msg.ID, &msg.Sender, &msg.FullName, &msg.Content, &timestamp, &msg.IsFromMe, &mediaType, &filename, &replyToID, &msg.Kind)
		if err != nil {
			return nil, err
		}
		msg.Time = timestamp
		if mediaType.Valid {
			msg.MediaType = mediaType.String
		}
		if filename.Valid {
			msg.Filename = filename.String
		}
		if replyToID.Valid {
			msg.ReplyToID = replyToID.String
		}
		messages = append(messages, msg)
	}
	if messages == nil {
		messages = []MessageWithID{}
	}
	return messages, nil
}

// GetAllMessagesSince returns all messages across all chats with timestamp
// strictly after `since`, ordered oldest-first, as BroadcastMessages ready
// for WS catch-up delivery.
func (store *MessageStore) GetAllMessagesSince(since time.Time, chatJIDs []string) ([]BroadcastMessage, error) {
	rows, err := func() (*sql.Rows, error) {
		if len(chatJIDs) > 0 {
			placeholders := make([]string, len(chatJIDs))
			args := make([]interface{}, len(chatJIDs)+1)
			for i, jid := range chatJIDs {
				placeholders[i] = "?"
				args[i] = jid
			}
			args[len(chatJIDs)] = since

			query := fmt.Sprintf(`
				SELECT m.id, m.chat_jid, COALESCE(c.name, m.chat_jid),
					m.sender, COALESCE(m.full_name, ''), COALESCE(m.content, ''), m.timestamp,
					m.is_from_me, m.media_type, m.filename, m.reply_to_id, COALESCE(m.transcript_status, ''), COALESCE(m.kind, '')
				FROM messages m
				LEFT JOIN chats c ON c.jid = m.chat_jid
				WHERE m.chat_jid IN (%s) AND m.timestamp > ?
				ORDER BY m.timestamp ASC`, strings.Join(placeholders, ","))
			return store.db.Query(query, args...)
		} else {
			return store.db.Query(`
				SELECT m.id, m.chat_jid, COALESCE(c.name, m.chat_jid),
					m.sender, COALESCE(m.full_name, ''), COALESCE(m.content, ''), m.timestamp,
					m.is_from_me, m.media_type, m.filename, m.reply_to_id, COALESCE(m.transcript_status, ''), COALESCE(m.kind, '')
				FROM messages m
				LEFT JOIN chats c ON c.jid = m.chat_jid
				WHERE m.timestamp > ?
				ORDER BY m.timestamp ASC`,
				since)
		}
	}()

	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []BroadcastMessage
	for rows.Next() {
		var bm BroadcastMessage
		var msg MessageWithID
		var ts time.Time
		var mediaType, filename, replyToID sql.NullString
		err := rows.Scan(
			&msg.ID, &bm.ChatJID, &bm.ChatName,
			&msg.Sender, &msg.FullName, &msg.Content, &ts,
			&msg.IsFromMe, &mediaType, &filename, &replyToID, &msg.TranscriptStatus, &msg.Kind,
		)
		if err != nil {
			return nil, err
		}
		msg.Time = ts
		if mediaType.Valid {
			msg.MediaType = mediaType.String
		}
		if filename.Valid {
			msg.Filename = filename.String
		}
		if replyToID.Valid {
			msg.ReplyToID = replyToID.String
		}
		bm.Message = msg
		result = append(result, bm)
	}
	return result, nil
}

// GetMessagesSincePerJID returns missed messages for a filtered WS client
// that tracks a separate last-seen cursor per subscribed JID. Each JID in
// since is queried against its own cursor rather than a shared one, so a
// message on a quiet chat is never skipped just because a different
// subscribed chat advanced the client's marker first. Results are merged
// and returned oldest-first.
func (store *MessageStore) GetMessagesSincePerJID(since map[string]time.Time) ([]BroadcastMessage, error) {
	var result []BroadcastMessage
	for jid, t := range since {
		rows, err := store.db.Query(`
			SELECT m.id, m.chat_jid, COALESCE(c.name, m.chat_jid),
				m.sender, COALESCE(m.full_name, ''), COALESCE(m.content, ''), m.timestamp,
				m.is_from_me, m.media_type, m.filename, m.reply_to_id, COALESCE(m.transcript_status, ''), COALESCE(m.kind, '')
			FROM messages m
			LEFT JOIN chats c ON c.jid = m.chat_jid
			WHERE m.chat_jid = ? AND m.timestamp > ?
			ORDER BY m.timestamp ASC`,
			jid, t)
		if err != nil {
			return nil, err
		}

		for rows.Next() {
			var bm BroadcastMessage
			var msg MessageWithID
			var ts time.Time
			var mediaType, filename, replyToID sql.NullString
			err := rows.Scan(
				&msg.ID, &bm.ChatJID, &bm.ChatName,
				&msg.Sender, &msg.FullName, &msg.Content, &ts,
				&msg.IsFromMe, &mediaType, &filename, &replyToID, &msg.TranscriptStatus, &msg.Kind,
			)
			if err != nil {
				rows.Close()
				return nil, err
			}
			msg.Time = ts
			if mediaType.Valid {
				msg.MediaType = mediaType.String
			}
			if filename.Valid {
				msg.Filename = filename.String
			}
			if replyToID.Valid {
				msg.ReplyToID = replyToID.String
			}
			bm.Message = msg
			result = append(result, bm)
		}
		rows.Close()
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Message.Time.Before(result[j].Message.Time)
	})
	return result, nil
}

// SearchMessages delegates to the search module.
func (store *MessageStore) SearchMessages(queryStr string, chatJIDs []string, limit int, semanticWeight float64, daysSince int, fuzziness int) ([]SearchResult, error) {
	return searchMessages(store, queryStr, chatJIDs, limit, semanticWeight, daysSince, fuzziness)
}

// Store additional media info in the database
func (store *MessageStore) StoreMediaInfo(id, chatJID, url string, mediaKey, fileSHA256, fileEncSHA256 []byte, fileLength uint64) error {
	_, err := store.db.Exec(
		"UPDATE messages SET url = ?, media_key = ?, file_sha256 = ?, file_enc_sha256 = ?, file_length = ? WHERE id = ? AND chat_jid = ?",
		url, mediaKey, fileSHA256, fileEncSHA256, fileLength, id, chatJID,
	)
	return err
}

// Get media info from the database
func (store *MessageStore) GetMediaInfo(id, chatJID string) (string, string, string, []byte, []byte, []byte, uint64, error) {
	var mediaType, filename, url string
	var mediaKey, fileSHA256, fileEncSHA256 []byte
	var fileLength uint64

	err := store.db.QueryRow(
		"SELECT media_type, filename, url, media_key, file_sha256, file_enc_sha256, file_length FROM messages WHERE id = ? AND chat_jid = ?",
		id, chatJID,
	).Scan(&mediaType, &filename, &url, &mediaKey, &fileSHA256, &fileEncSHA256, &fileLength)

	return mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength, err
}
