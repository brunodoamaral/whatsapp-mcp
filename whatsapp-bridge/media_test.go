package main

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waMmsRetry"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func TestMediaFilePathStaysInsideChatDir(t *testing.T) {
	cases := map[string]string{
		"invoice.pdf":           "m1_invoice.pdf",
		"../../x":               "m1_x",
		"/etc/passwd":           "m1_passwd",
		"..":                    "m1_file",
		".":                     "m1_file",
		"":                      "m1_file",
		"...":                   "m1_file",
		`a\..\..\b`:             "m1_b",
		"evil\x00name\n.pdf":    "m1_evilname.pdf",
		"dir/../../../etc/x.sh": "m1_x.sh",
		"relatório final.docx":  "m1_relatório final.docx",
	}
	for name, want := range cases {
		got, err := mediaFilePath("120363@g.us", "m1", name)
		if err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		if wantPath := filepath.Join("store", "120363@g.us", want); got != wantPath {
			t.Errorf("%q: got %q, want %q", name, got, wantPath)
		}
	}
}

func TestMediaFilePathRejectsBadIDs(t *testing.T) {
	for _, c := range [][2]string{{"..", "m1"}, {"1@lid", ".."}, {"", "m1"}, {"1@lid", ""}} {
		if p, err := mediaFilePath(c[0], c[1], "x.jpg"); err == nil {
			t.Errorf("chat %q id %q: expected error, got %q", c[0], c[1], p)
		}
	}
	// Separators in ids are reduced, never followed.
	p, err := mediaFilePath("1@lid", "../../m1", "x.jpg")
	if err != nil || p != filepath.Join("store", "1@lid", "m1_x.jpg") {
		t.Errorf("got %q, %v", p, err)
	}
}

func TestMediaFilePathDistinguishesMessages(t *testing.T) {
	a, _ := mediaFilePath("1@lid", "A", "invoice.pdf")
	b, _ := mediaFilePath("1@lid", "B", "invoice.pdf")
	if a == b {
		t.Fatalf("same path for two messages: %s", a)
	}
}

func TestMediaFilePathTruncatesLongNames(t *testing.T) {
	p, err := mediaFilePath("1@lid", "m1", strings.Repeat("é", 300)+".pdf")
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Base(p)
	if len(base) > 255 || !strings.HasSuffix(base, ".pdf") || !strings.HasPrefix(base, "m1_") {
		t.Fatalf("bad name (%d bytes): %q", len(base), base)
	}
}

func mediaTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "messages.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`CREATE TABLE messages (id TEXT, chat_jid TEXT, sender TEXT, is_from_me BOOLEAN,
		media_type TEXT, filename TEXT, url TEXT, media_key BLOB, file_sha256 BLOB,
		file_enc_sha256 BLOB, file_length INTEGER);
		INSERT INTO messages VALUES ('m1', '120363@g.us', '111', 0, 'document', '../../evil.pdf', '', x'01', x'02', x'03', 10);
		INSERT INTO messages VALUES ('t1', '120363@g.us', '111', 0, '', NULL, NULL, NULL, NULL, NULL, NULL);
		INSERT INTO messages VALUES ('s1', '120363@g.us', '111', 0, 'hologram', 'x.holo', '', x'01', x'02', x'03', 10);`)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestFetchServesCachedFileAndClassifiesErrors(t *testing.T) {
	logger = waLog.Noop
	db := mediaTestDB(t)
	t.Chdir(t.TempDir())
	f := NewMediaFetcher(nil, db, nil)
	ctx := context.Background()

	dest, _ := mediaFilePath("120363@g.us", "m1", "../../evil.pdf")
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, []byte("%PDF"), 0o644); err != nil {
		t.Fatal(err)
	}
	mf, err := f.Fetch(ctx, "m1", "120363@g.us", true)
	if err != nil || mf.Path != dest || mf.MediaType != "document" || mf.Filename != "../../evil.pdf" {
		t.Fatalf("got %+v, %v", mf, err)
	}

	if _, err := f.Fetch(ctx, "nope", "120363@g.us", true); !errors.Is(err, errMessageNotFound) {
		t.Errorf("unknown message: %v", err)
	}
	if _, err := f.Fetch(ctx, "t1", "120363@g.us", true); !errors.Is(err, errNotMedia) {
		t.Errorf("text message: %v", err)
	}
	if _, err := f.Fetch(ctx, "s1", "120363@g.us", true); !errors.Is(err, errNotMedia) {
		t.Errorf("unsupported media type: %v", err)
	}
}

type fakeRetrySend struct {
	calls atomic.Int32
	infos chan *types.MessageInfo
	err   error
}

func (f *fakeRetrySend) send(_ context.Context, info *types.MessageInfo, _ []byte) error {
	f.calls.Add(1)
	if f.infos != nil {
		f.infos <- info
	}
	return f.err
}

func newTestRetrier(t *testing.T, s *fakeRetrySend, result waMmsRetry.MediaRetryNotification_ResultType, timeout time.Duration) *MediaRetrier {
	logger = waLog.Noop
	r := NewMediaRetrier(nil, mediaTestDB(t))
	r.send = s.send
	r.timeout = timeout
	r.decrypt = func(evt *events.MediaRetry, key []byte) (*waMmsRetry.MediaRetryNotification, error) {
		return &waMmsRetry.MediaRetryNotification{
			StanzaID:   proto.String(string(evt.MessageID)),
			Result:     result.Enum(),
			DirectPath: proto.String("/v/t62/fresh.enc"),
		}, nil
	}
	return r
}

func waitPending(t *testing.T, r *MediaRetrier, id string, waiters int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		p := r.pending[id]
		n := 0
		if p != nil {
			n = len(p.waiters)
		}
		r.mu.Unlock()
		if n == waiters {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("never saw %d waiters for %s", waiters, id)
}

func TestRetrierSharesOneReceipt(t *testing.T) {
	s := &fakeRetrySend{infos: make(chan *types.MessageInfo, 4)}
	r := newTestRetrier(t, s, waMmsRetry.MediaRetryNotification_SUCCESS, 5*time.Second)

	var wg sync.WaitGroup
	paths := make([]string, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			paths[i], errs[i] = r.Request(context.Background(), "m1", "120363@g.us", []byte{1})
		}()
	}
	waitPending(t, r, "m1", 2)
	r.HandleEvent(&events.MediaRetry{MessageID: "m1"})
	wg.Wait()

	if n := s.calls.Load(); n != 1 {
		t.Errorf("sent %d receipts, want 1", n)
	}
	for i := range 2 {
		if errs[i] != nil || paths[i] != "/v/t62/fresh.enc" {
			t.Errorf("waiter %d: %q, %v", i, paths[i], errs[i])
		}
	}
	info := <-s.infos
	if !info.IsGroup || info.Sender.String() != "111@lid" || info.Chat.String() != "120363@g.us" || info.ID != "m1" {
		t.Errorf("bad MessageInfo: %+v", info)
	}
	if len(r.pending) != 0 {
		t.Errorf("pending not cleared")
	}
}

func TestRetrierFailureAndTimeout(t *testing.T) {
	r := newTestRetrier(t, &fakeRetrySend{}, waMmsRetry.MediaRetryNotification_NOT_FOUND, 5*time.Second)
	go func() {
		waitPending(t, r, "m1", 1)
		r.HandleEvent(&events.MediaRetry{MessageID: "m1"})
	}()
	if _, err := r.Request(context.Background(), "m1", "120363@g.us", []byte{1}); !errors.Is(err, errMediaGone) {
		t.Errorf("NOT_FOUND answer: %v", err)
	}

	r = newTestRetrier(t, &fakeRetrySend{}, waMmsRetry.MediaRetryNotification_SUCCESS, 50*time.Millisecond)
	if _, err := r.Request(context.Background(), "m1", "120363@g.us", []byte{1}); !errors.Is(err, errPhoneTimeout) {
		t.Errorf("no answer: %v", err)
	}

	r = newTestRetrier(t, &fakeRetrySend{err: errors.New("offline")}, waMmsRetry.MediaRetryNotification_SUCCESS, 5*time.Second)
	if _, err := r.Request(context.Background(), "m1", "120363@g.us", []byte{1}); !errors.Is(err, errMediaGone) {
		t.Errorf("send failure: %v", err)
	}

	// An answer nobody asked for is ignored.
	r.HandleEvent(&events.MediaRetry{MessageID: "other"})
}
