package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/mattn/go-sqlite3"
)

// queryDB is a dedicated, read-only handle onto store/messages.db, separate from
// MessageStore's read-write connection. mode=ro and _query_only=1 make write
// statements fail at the SQLite driver level regardless of what the SQL parsing
// below catches, so this is safe even if the string checks below have a gap.
//
// Read-only is not enough on its own: whatsapp.db (attached as wdb) also holds
// the WhatsApp session — the device's noise/identity/pre-keys, Signal sessions,
// sender keys, app-state sync keys, message secrets — and messages.media_key
// decrypts media on the CDN. Reading any of that is account takeover, not just a
// leak. queryAuthorizer enforces an allowlist for every statement prepared on
// this connection.
var queryDB *sql.DB

const queryDriverName = "sqlite3_query"

// Tables /api/query may read, per schema. Both are allowlists, so a table
// added to either database later stays unreadable until it is listed here.
//
// Everything else in whatsapp.db (whatsmeow_device, _identity_keys, _pre_keys,
// _sessions, _sender_keys, _app_state_*, _message_secrets, _privacy_tokens,
// _nct_salt, _retry_buffer, _event_buffer, sqlite_master...) is denied. In main
// this also keeps out eponymous virtual tables other than json_each/json_tree
// (pragma_*, and sqlite_dbpage/dbstat if a build ever enables them, which would
// read wdb's raw pages).
var queryMainAllowedTables = map[string]bool{
	"chats":            true,
	"messages":         true,
	"client_last_seen": true,
	"chat_read_state":  true,
	"chat_unread":      true, // view over chats, messages and chat_read_state
	// raw_json there (and in messages) has every bytes field, media keys
	// included, stripped before it is stored (extract.go's richJSON).
	"unhandled_messages": true,
	"sqlite_master":      true,
	"sqlite_schema":      true,
	"json_each":          true,
	"json_tree":          true,
}

var queryWdbAllowedTables = map[string]bool{
	"whatsmeow_contacts": true,
	"whatsmeow_lid_map":  true,
}

// queryHiddenColumns are main-database columns that read as NULL rather than
// failing the query, so `SELECT * FROM messages` keeps working.
var queryHiddenColumns = map[string]map[string]bool{
	"messages": {"media_key": true},
}

// sqliteRecursive is SQLITE_RECURSIVE (recursive CTE); go-sqlite3 leaves the
// constant commented out.
const sqliteRecursive = 33

// queryAuthorizer is installed with sqlite3_set_authorizer on every queryDB
// connection, so it is checked by SQLite itself at prepare time, whatever the
// SQL text looks like (aliases, views, subqueries, CTEs all resolve to the same
// SQLITE_READ callbacks). It is an allowlist: any action not listed is denied.
// For SQLITE_READ, arg1 is the table, arg2 the column ("" for a table read with
// no column, e.g. count(*)), and dbName the schema ("main", "wdb").
//
// For a column-less read SQLite passes the schema only as written in the SQL,
// so `SELECT count(*) FROM whatsmeow_device` arrives with dbName "" even though
// it resolves to wdb. An empty dbName is therefore checked against the table
// name alone; whatsapp.db's and messages.db's table names don't overlap.
func queryAuthorizer(action int, arg1, arg2, dbName string) int {
	switch action {
	case sqlite3.SQLITE_SELECT, sqliteRecursive:
		return sqlite3.SQLITE_OK
	case sqlite3.SQLITE_FUNCTION:
		if strings.EqualFold(arg2, "load_extension") {
			return sqlite3.SQLITE_DENY
		}
		return sqlite3.SQLITE_OK
	case sqlite3.SQLITE_READ:
		table := strings.ToLower(arg1)
		var allowed bool
		switch strings.ToLower(dbName) {
		case "main":
			allowed = queryMainAllowedTables[table]
		case "wdb":
			allowed = queryWdbAllowedTables[table]
		case "":
			allowed = queryMainAllowedTables[table] || queryWdbAllowedTables[table]
		}
		if !allowed {
			return sqlite3.SQLITE_DENY
		}
		if queryHiddenColumns[table][strings.ToLower(arg2)] {
			return sqlite3.SQLITE_IGNORE
		}
		return sqlite3.SQLITE_OK
	}
	// PRAGMA (including pragma_* table-valued functions), ATTACH/DETACH and
	// every write/DDL action.
	return sqlite3.SQLITE_DENY
}

func init() {
	sql.Register(queryDriverName, &sqlite3.SQLiteDriver{
		ConnectHook: func(conn *sqlite3.SQLiteConn) error {
			// ATTACH runs before the authorizer is installed (the authorizer
			// denies ATTACH). Doing it here rather than once on the *sql.DB
			// means every physical connection the pool opens has wdb.
			if _, err := conn.Exec(`ATTACH DATABASE 'file:`+queryWdbPath+`?mode=ro' AS wdb`, nil); err != nil {
				fmt.Printf("Warning: could not attach whatsapp.db to query database: %v\n", err)
			}
			conn.RegisterAuthorizer(queryAuthorizer)
			return nil
		},
	})
}

// queryWdbPath is read by the ConnectHook; a var so tests can point it elsewhere.
var queryWdbPath = "store/whatsapp.db"

func initQueryDB() error {
	db, err := openQueryDB("store/messages.db")
	if err != nil {
		return err
	}
	queryDB = db
	return nil
}

func openQueryDB(messagesPath string) (*sql.DB, error) {
	db, err := sql.Open(queryDriverName, "file:"+messagesPath+"?mode=ro&_query_only=1&_busy_timeout=5000")
	if err != nil {
		return nil, fmt.Errorf("failed to open read-only query database: %v", err)
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping read-only query database: %v", err)
	}
	// The ConnectHook attaches wdb on every connection, but one connection
	// still keeps this from competing with MessageStore's writer.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	return db, nil
}

const (
	defaultQueryLimit = 500
	maxQueryLimit     = 5000
	queryTimeout      = 5 * time.Second
)

// leadingKeywordRE matches the first SQL keyword, ignoring leading whitespace and
// SQL comments, so `-- comment\nSELECT ...` and `  select ...` are both accepted.
var leadingKeywordRE = regexp.MustCompile(`^(?is)\s*(?:--[^\n]*\n\s*|/\*.*?\*/\s*)*(select|with)\b`)

type queryRequest struct {
	SQL   string        `json:"sql"`
	Args  []interface{} `json:"args"`
	Limit int           `json:"limit"`
}

type queryResponse struct {
	Columns   []string        `json:"columns"`
	Rows      [][]interface{} `json:"rows"`
	Truncated bool            `json:"truncated"`
}

// isReadOnlyQuery rejects anything that doesn't start with SELECT/WITH, and
// rejects multiple statements (a bare ';' outside of a quoted string literal).
// This is a pre-filter for a clearer error message; initQueryDB's mode=ro
// connection is what actually enforces read-only access.
func isReadOnlyQuery(sqlText string) error {
	if !leadingKeywordRE.MatchString(sqlText) {
		return fmt.Errorf("only SELECT/WITH statements are allowed")
	}

	inSingle, inDouble := false, false
	for i := 0; i < len(sqlText); i++ {
		c := sqlText[i]
		switch {
		case c == '\'' && !inDouble:
			inSingle = !inSingle
		case c == '"' && !inSingle:
			inDouble = !inDouble
		case c == ';' && !inSingle && !inDouble:
			rest := strings.TrimSpace(sqlText[i+1:])
			if rest != "" {
				return fmt.Errorf("multiple statements are not allowed")
			}
		}
	}
	return nil
}

// makeQueryHandler exposes read-only, ad-hoc SQL access to messages.db for
// trusted local tooling (e.g. the todo-bruno companion app's candidate-chat
// prefilter). Not intended to be exposed beyond localhost.
func makeQueryHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if queryDB == nil {
			http.Error(w, "Query database not initialised", http.StatusServiceUnavailable)
			return
		}

		var req queryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(req.SQL) == "" {
			http.Error(w, "sql is required", http.StatusBadRequest)
			return
		}
		if err := isReadOnlyQuery(req.SQL); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		limit := defaultQueryLimit
		if req.Limit > 0 {
			limit = req.Limit
		}
		if limit > maxQueryLimit {
			limit = maxQueryLimit
		}

		ctx, cancel := context.WithTimeout(r.Context(), queryTimeout)
		defer cancel()

		rows, err := queryDB.QueryContext(ctx, req.SQL, req.Args...)
		if err != nil {
			http.Error(w, fmt.Sprintf("Query failed: %v", err), http.StatusBadRequest)
			return
		}
		defer rows.Close()

		cols, err := rows.Columns()
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to read columns: %v", err), http.StatusInternalServerError)
			return
		}

		resp := queryResponse{Columns: cols, Rows: [][]interface{}{}}
		for rows.Next() {
			if len(resp.Rows) >= limit {
				resp.Truncated = true
				break
			}
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				http.Error(w, fmt.Sprintf("Failed to scan row: %v", err), http.StatusInternalServerError)
				return
			}
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					vals[i] = string(b)
				}
			}
			resp.Rows = append(resp.Rows, vals)
		}
		if err := rows.Err(); err != nil {
			http.Error(w, fmt.Sprintf("Query error: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}
}
