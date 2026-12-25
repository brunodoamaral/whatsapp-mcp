package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/go-chi/chi/v5"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
)

// MessageWithID is a Message enriched with its database primary key, used for
// HTTP API responses and WebSocket broadcasts.
type MessageWithID struct {
	ID        string    `json:"id"`
	Time      time.Time `json:"time"`
	Sender    string    `json:"sender"`
	FullName  string    `json:"full_name"`
	Content   string    `json:"content"`
	IsFromMe  bool      `json:"is_from_me"`
	MediaType string    `json:"media_type,omitempty"`
	Filename  string    `json:"filename,omitempty"`
	ReplyToID string    `json:"reply_to_id,omitempty"`
	// Kind is set for business and structured types (product, interactive,
	// template, buttons, list, order, reply, location, contact, poll, event,
	// group_invite; see extract.go) and empty for text and ordinary media.
	Kind string `json:"kind,omitempty"`
	// TranscriptStatus is the voice-note pipeline state (transcribe.go's ts*
	// constants); empty for anything that isn't an uncaptioned voice note.
	TranscriptStatus string `json:"transcript_status,omitempty"`
}

// splitAndTrim splits a string by a delimiter and trims whitespace from each element.
func splitAndTrim(s, sep string) []string {
	parts := strings.Split(s, sep)
	for i, part := range parts {
		parts[i] = strings.TrimSpace(part)
	}
	return parts
}

// startRESTServer initialises the chi router with all API routes and starts the server.
func startRESTServer(client *whatsmeow.Client, messageStore *MessageStore, fetcher *MediaFetcher, broadcaster *MessageBroadcaster, registry *ClientRegistry, port int) {
	r := chi.NewRouter()

	r.Post("/api/send", makeSendHandler(client))
	r.Post("/api/download", makeDownloadHandler(fetcher))
	r.Get("/api/media", makeMediaHandler(fetcher))
	r.Get("/api/search", makeSearchHandler(messageStore))
	r.Post("/api/chats/{jid}/mute", makeMuteHandler(messageStore))
	r.Get("/api/chats/{jid}/messages", makeGetMessagesHandler(messageStore))
	r.Post("/api/query", makeQueryHandler())
	r.Get("/api/contacts/{jid}/profile-picture", makeGetProfilePictureHandler(client))
	r.Get("/api/contacts/{jid}/avatar", makeGetAvatarHandler(client))
	r.Get("/ws/messages", makeWSHandler(broadcaster, registry, messageStore))

	serverAddr := fmt.Sprintf(":%d", port)
	logger.Infof("Starting REST API server on %s...", serverAddr)

	go func() {
		if err := http.ListenAndServe(serverAddr, r); err != nil {
			logger.Errorf("REST API server error: %v", err)
		}
	}()
}

func makeSendHandler(client *whatsmeow.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req SendMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		if req.Recipient == "" {
			http.Error(w, "Recipient is required", http.StatusBadRequest)
			return
		}

		if req.Message == "" && req.MediaPath == "" {
			http.Error(w, "Message or media path is required", http.StatusBadRequest)
			return
		}

		logger.Debugf("Received request to send message: %s %s", req.Message, req.MediaPath)

		success, message := sendWhatsAppMessage(client, req.Recipient, req.Message, req.MediaPath)
		logger.Debugf("Message sent: success=%v %s", success, message)

		w.Header().Set("Content-Type", "application/json")
		if !success {
			w.WriteHeader(http.StatusInternalServerError)
		}

		json.NewEncoder(w).Encode(SendMessageResponse{
			Success: success,
			Message: message,
		})
	}
}

func makeDownloadHandler(fetcher *MediaFetcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req DownloadMediaRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		if req.MessageID == "" || req.ChatJID == "" {
			http.Error(w, "Message ID and Chat JID are required", http.StatusBadRequest)
			return
		}

		mf, err := fetcher.Fetch(r.Context(), req.MessageID, req.ChatJID, true)
		w.Header().Set("Content-Type", "application/json")
		if err != nil {
			w.WriteHeader(mediaErrorStatus(err))
			json.NewEncoder(w).Encode(DownloadMediaResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to download media: %s", err),
			})
			return
		}
		absPath, _ := filepath.Abs(mf.Path)
		json.NewEncoder(w).Encode(DownloadMediaResponse{
			Success:  true,
			Message:  fmt.Sprintf("Successfully downloaded %s media", mf.MediaType),
			Filename: filepath.Base(mf.Path),
			Path:     absPath,
		})
	}
}

// makeMediaHandler serves a message's media bytes, downloading it first (and
// asking the phone to re-upload it if it expired) when it isn't cached.
func makeMediaHandler(fetcher *MediaFetcher) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		id, chatJID := q.Get("message_id"), q.Get("chat_jid")
		if id == "" || chatJID == "" {
			http.Error(w, "message_id and chat_jid are required", http.StatusBadRequest)
			return
		}
		mf, err := fetcher.Fetch(r.Context(), id, chatJID, true)
		if err != nil {
			http.Error(w, err.Error(), mediaErrorStatus(err))
			return
		}
		f, err := os.Open(mf.Path)
		if err != nil {
			http.Error(w, "media file unreadable", http.StatusInternalServerError)
			return
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			http.Error(w, "media file unreadable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", mediaContentType(mf, f))
		w.Header().Set("X-Media-Type", mf.MediaType)
		w.Header().Set("X-Filename", url.PathEscape(mf.Filename))
		w.Header().Set("X-Content-Type-Options", "nosniff")
		http.ServeContent(w, r, "", st.ModTime(), f)
	}
}

// mediaContentType guesses from the extension, then from the first bytes
// (no mimetype is stored for messages).
func mediaContentType(mf MediaFile, f *os.File) string {
	if ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(mf.Filename))); ct != "" {
		return ct
	}
	head := make([]byte, 512)
	n, _ := f.ReadAt(head, 0)
	return http.DetectContentType(head[:n])
}

func mediaErrorStatus(err error) int {
	switch {
	case errors.Is(err, errMessageNotFound), errors.Is(err, errNotMedia):
		return http.StatusNotFound
	case errors.Is(err, errMediaGone):
		return http.StatusGone
	case errors.Is(err, errPhoneTimeout):
		return http.StatusGatewayTimeout
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusBadGateway
	}
}

func makeSearchHandler(messageStore *MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("q")
		if query == "" {
			http.Error(w, "Query parameter 'q' is required", http.StatusBadRequest)
			return
		}

		chatJIDsStr := r.URL.Query().Get("chat_jid")
		limitStr := r.URL.Query().Get("limit")
		semanticWeightStr := r.URL.Query().Get("semantic_weight")
		daysSinceStr := r.URL.Query().Get("days_since")
		fuzzinessStr := r.URL.Query().Get("fuzziness")

		daysSince := 0 // default to no time filter
		if daysSinceStr != "" {
			if d, err := strconv.Atoi(daysSinceStr); err == nil && d >= 0 {
				daysSince = d
			}
		}

		// Split chatJIDs by comma if provided
		var chatJIDs []string
		if chatJIDsStr != "" {
			chatJIDs = splitAndTrim(chatJIDsStr, ",")
		}

		limit := 10 // default
		if limitStr != "" {
			if l, err := strconv.Atoi(limitStr); err == nil && l > 0 && l <= 100 {
				limit = l
			}
		}

		semanticWeight := 0.5 // default
		if semanticWeightStr != "" {
			if w, err := strconv.ParseFloat(semanticWeightStr, 64); err == nil && w >= 0 && w <= 1 {
				semanticWeight = w
			}
		}

		// Limit semanticWeight
		if semanticWeight > 1.0 {
			semanticWeight = 1.0
		} else if semanticWeight < 0.0 {
			semanticWeight = 0.0
		}

		// Typo tolerance: auto (bleve picks the edit distance per term from its
		// length) unless the caller asks for a fixed distance or turns it off
		// with 0. Above maxFuzziness bleve errors outright, so clamp instead.
		fuzziness := fuzzinessAuto
		if fuzzinessStr != "" && fuzzinessStr != "auto" {
			if f, err := strconv.Atoi(fuzzinessStr); err == nil && f >= 0 {
				if f > maxFuzziness {
					f = maxFuzziness
				}
				fuzziness = f
			}
		}

		results, err := messageStore.SearchMessages(query, chatJIDs, limit, semanticWeight, daysSince, fuzziness)
		if err != nil {
			http.Error(w, fmt.Sprintf("Search failed: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		fuzzinessOut := interface{}("auto")
		if fuzziness != fuzzinessAuto {
			fuzzinessOut = fuzziness
		}
		json.NewEncoder(w).Encode(map[string]interface{}{
			"query":     query,
			"fuzziness": fuzzinessOut,
			"results":   results,
			"total":     len(results),
		})
	}
}

// urlParamJID reads a {jid} path parameter and percent-decodes it. chi returns
// the raw path segment, so a correctly encoded JID like "5521994260844%40s.whatsapp.net"
// would otherwise be matched against the database verbatim and find nothing.
func urlParamJID(r *http.Request) string {
	raw := chi.URLParam(r, "jid")
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		return raw
	}
	return decoded
}

func makeMuteHandler(messageStore *MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		chatJID := urlParamJID(r)
		if chatJID == "" {
			http.Error(w, "Chat JID required", http.StatusBadRequest)
			return
		}

		var req struct {
			Muted bool `json:"muted"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid request format", http.StatusBadRequest)
			return
		}

		err := messageStore.SetChatMuted(chatJID, req.Muted)
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to update mute status: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"message": fmt.Sprintf("Chat %s muted status updated", chatJID),
		})
	}
}

func makeGetMessagesHandler(messageStore *MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		chatJID := urlParamJID(r)
		if chatJID == "" {
			http.Error(w, "Chat JID required", http.StatusBadRequest)
			return
		}

		q := r.URL.Query()

		limit := 50
		if s := q.Get("limit"); s != "" {
			if v, err := strconv.Atoi(s); err != nil || v < 0 {
				http.Error(w, "Invalid limit", http.StatusBadRequest)
				return
			} else if v > 200 {
				limit = 200
			} else {
				limit = v
			}
		}

		offset := 0
		if s := q.Get("offset"); s != "" {
			if v, err := strconv.Atoi(s); err != nil || v < 0 {
				http.Error(w, "Invalid offset", http.StatusBadRequest)
				return
			} else {
				offset = v
			}
		}

		filter := MessageFilter{Limit: limit, Offset: offset}

		if s := q.Get("start"); s != "" {
			t, err := time.Parse(time.RFC3339, s)
			if err != nil {
				http.Error(w, "Invalid start timestamp (use RFC3339)", http.StatusBadRequest)
				return
			}
			filter.Start = &t
		}

		if s := q.Get("end"); s != "" {
			t, err := time.Parse(time.RFC3339, s)
			if err != nil {
				http.Error(w, "Invalid end timestamp (use RFC3339)", http.StatusBadRequest)
				return
			}
			filter.End = &t
		}

		if filter.Start != nil && filter.End != nil && filter.Start.After(*filter.End) {
			http.Error(w, "start must be before end", http.StatusBadRequest)
			return
		}

		messages, err := messageStore.GetMessagesFiltered(chatJID, filter)
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to retrieve messages: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"chat_jid": chatJID,
			"messages": messages,
			"count":    len(messages),
		})
	}
}

func makeGetProfilePictureHandler(client *whatsmeow.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		jidStr := urlParamJID(r)
		if jidStr == "" {
			http.Error(w, "JID required", http.StatusBadRequest)
			return
		}

		jid, err := types.ParseJID(jidStr)
		if err != nil {
			http.Error(w, fmt.Sprintf("Invalid JID: %v", err), http.StatusBadRequest)
			return
		}

		params := &whatsmeow.GetProfilePictureParams{
			Preview:     r.URL.Query().Get("preview") == "true",
			IsCommunity: r.URL.Query().Get("is_community") == "true",
		}
		if knownID := r.URL.Query().Get("known_id"); knownID != "" {
			params.ExistingID = knownID
		}

		info, err := client.GetProfilePictureInfo(r.Context(), jid, params)
		if err != nil {
			http.Error(w, fmt.Sprintf("Failed to get profile picture: %v", err), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if info == nil {
			json.NewEncoder(w).Encode(map[string]interface{}{
				"changed": false,
			})
			return
		}

		json.NewEncoder(w).Encode(map[string]interface{}{
			"changed": true,
			"id":      info.ID,
			"url":     info.URL,
			"type":    info.Type,
		})
	}
}

// makeGetAvatarHandler serves the actual profile-picture bytes, backed by
// avatarDB, so a downstream consumer can drop a stable URL straight into an
// <img src> and get standard browser HTTP caching (ETag / If-None-Match /
// 304 / Cache-Control) instead of hitting WhatsApp's servers — and getting a
// fresh signed CDN URL — on every page view. See avatar.go for the cache
// freshness/revalidation design and CLAUDE.md for why this is a separate
// endpoint from /profile-picture rather than a change to it.
func makeGetAvatarHandler(client *whatsmeow.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		jidStr := urlParamJID(r)
		if jidStr == "" {
			http.Error(w, "JID required", http.StatusBadRequest)
			return
		}

		jid, err := types.ParseJID(jidStr)
		if err != nil {
			http.Error(w, fmt.Sprintf("Invalid JID: %v", err), http.StatusBadRequest)
			return
		}

		if avatarDB == nil {
			http.Error(w, "Avatar cache not initialised", http.StatusServiceUnavailable)
			return
		}

		rec, err := getAvatarRecord(jidStr)
		if err != nil {
			logger.Errorf("avatar cache lookup failed for %s: %v", jidStr, err)
			http.Error(w, "Avatar cache error", http.StatusInternalServerError)
			return
		}

		now := time.Now()
		stale := rec == nil || now.Sub(rec.RevalidatedAt) > avatarFreshness
		if stale {
			refreshed, rerr := refreshAvatar(r.Context(), client, jidStr, jid, rec, now)
			if rerr != nil {
				if refreshed == nil && rec == nil {
					// No cache at all and WhatsApp failed (including the
					// hang case, bounded by avatarFetchTimeout) — nothing
					// to fall back to.
					logger.Errorf("avatar fetch failed for %s: %v", jidStr, rerr)
					http.Error(w, fmt.Sprintf("Failed to get profile picture: %v", rerr), http.StatusBadGateway)
					return
				}
				// Serving what we already had beats a hard failure for
				// something as low-stakes as an avatar image.
				logger.Warnf("avatar revalidation failed for %s, serving stale cache: %v", jidStr, rerr)
			} else {
				rec = refreshed
			}
		}

		maxAge := int(avatarBrowserMaxAge.Seconds())

		if rec == nil || !rec.HasPicture {
			w.Header().Set("Cache-Control", fmt.Sprintf("private, max-age=%d", maxAge))
			http.Error(w, "No profile picture", http.StatusNotFound)
			return
		}

		etag := `"` + rec.PictureID + `"`
		w.Header().Set("ETag", etag)
		w.Header().Set("Cache-Control", fmt.Sprintf("private, max-age=%d", maxAge))
		if match := r.Header.Get("If-None-Match"); match == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}

		w.Header().Set("Content-Type", rec.ContentType)
		w.WriteHeader(http.StatusOK)
		w.Write(rec.Data)
	}
}

// sendAndTrack sends a message and updates the client's last-seen timestamp
// for the given JID bucket (see ClientRegistry for what the bucket means).
func sendAndTrack(ctx context.Context, conn *websocket.Conn, registry *ClientRegistry, clientName, jidKey string, msg BroadcastMessage) error {
	_ = registry.UpdateLastSeen(clientName, jidKey, msg.Message.Time)
	return sendToClient(ctx, conn, msg)
}

// mergeCatchUp drops still-held voice notes from a catch-up replay and adds
// released ones the replay doesn't already contain (filtered by channels,
// same as the live stream), keeping the result oldest-first.
func mergeCatchUp(missed []BroadcastMessage, held map[string]bool, released []BroadcastMessage, channels []string) []BroadcastMessage {
	out := missed[:0:0]
	seen := make(map[string]bool, len(missed))
	for _, m := range missed {
		key := holdKey(m.ChatJID, m.Message.ID)
		if held[key] {
			logger.Infof("WS catch-up: withholding held voice note id=%s", m.Message.ID)
			continue
		}
		seen[key] = true
		out = append(out, m)
	}
	for _, m := range released {
		key := holdKey(m.ChatJID, m.Message.ID)
		if seen[key] || (len(channels) > 0 && !slices.Contains(channels, m.ChatJID)) {
			continue
		}
		logger.Infof("WS catch-up: adding voice note id=%s released while disconnected", m.Message.ID)
		seen[key] = true
		out = append(out, m)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Message.Time.Before(out[j].Message.Time) })
	return out
}

// lastSeenKey returns the JID bucket a client's last-seen cursor should use
// for a message on chatJID: unfiltered clients (no jids param) share one
// global "" cursor, while filtered clients get one cursor per JID so that
// catch-up on one subscribed chat is never skipped just because another
// subscribed chat advanced the marker first.
func lastSeenKey(channels []string, chatJID string) string {
	if len(channels) == 0 {
		return ""
	}
	return chatJID
}

// sendToClient marshals msg and writes it to conn.
// Returns an error if writing fails.
func sendToClient(ctx context.Context, conn *websocket.Conn, msg BroadcastMessage) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return nil // skip un-marshallable messages
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = conn.Write(writeCtx, websocket.MessageText, data)
	cancel()
	return err
}

// sendTypingToClient marshals a typing update, wrapped under a "typing" key
// so it's distinguishable from a regular message payload, and writes it to
// conn. Returns an error if writing fails.
func sendTypingToClient(ctx context.Context, conn *websocket.Conn, msg TypingMessage) error {
	data, err := json.Marshal(map[string]TypingMessage{"typing": msg})
	if err != nil {
		return nil // skip un-marshallable messages
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = conn.Write(writeCtx, websocket.MessageText, data)
	cancel()
	return err
}

// sendGroupInfoToClient marshals a group-info update, wrapped under a
// "groupinfo" key, and writes it to conn. Returns an error if writing fails.
func sendGroupInfoToClient(ctx context.Context, conn *websocket.Conn, msg GroupInfoMessage) error {
	data, err := json.Marshal(map[string]GroupInfoMessage{"groupinfo": msg})
	if err != nil {
		return nil // skip un-marshallable messages
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = conn.Write(writeCtx, websocket.MessageText, data)
	cancel()
	return err
}

// sendPushNameToClient marshals a push-name update, wrapped under a
// "pushname" key, and writes it to conn. Returns an error if writing fails.
func sendPushNameToClient(ctx context.Context, conn *websocket.Conn, msg PushNameMessage) error {
	data, err := json.Marshal(map[string]PushNameMessage{"pushname": msg})
	if err != nil {
		return nil // skip un-marshallable messages
	}
	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = conn.Write(writeCtx, websocket.MessageText, data)
	cancel()
	return err
}

func makeWSHandler(broadcaster *MessageBroadcaster, registry *ClientRegistry, store *MessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		clientName := r.URL.Query().Get("client_name")
		if clientName == "" {
			logger.Warnf("WS reject: missing client_name from %s", r.RemoteAddr)
			http.Error(w, "client_name query parameter is required", http.StatusBadRequest)
			return
		}
		logger.Infof("WS connect attempt: client=%q remote=%s", clientName, r.RemoteAddr)

		channelsStr := r.URL.Query().Get("jids")

		// Split by , trim whitespace, and filter out empty strings
		var channels []string
		if channelsStr != "" {
			for _, c := range splitAndTrim(channelsStr, ",") {
				if c != "" {
					channels = append(channels, c)
				}
			}
		}
		wantTyping := r.URL.Query().Get("typing") == "true"
		wantGroupInfo := r.URL.Query().Get("groupinfo") == "true"
		wantPushName := r.URL.Query().Get("pushname") == "true"
		logger.Infof("WS parameters: client=%q jids=%v (%d channels) typing=%v groupinfo=%v pushname=%v", clientName, channelsStr, len(channels), wantTyping, wantGroupInfo, wantPushName)

		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			OriginPatterns: []string{"*"},
		})
		if err != nil {
			logger.Errorf("WS accept failed: client=%q err=%v", clientName, err)
			return
		}
		defer conn.CloseNow()
		logger.Infof("WS connected: client=%q", clientName)

		ctx := r.Context()

		// Catch-up: replay messages missed since last disconnect. Unfiltered
		// clients use one global "" cursor; filtered clients use one cursor
		// per subscribed JID so a quiet chat's backlog is never skipped just
		// because a different chat advanced a shared marker first.
		var missed []BroadcastMessage
		var catchUpErr error
		if len(channels) == 0 {
			if lastSeen, ok := registry.GetLastSeen(clientName, ""); ok {
				logger.Infof("WS catch-up start: client=%q lastSeen=%s (unfiltered)", clientName, lastSeen)
				missed, catchUpErr = store.GetAllMessagesSince(lastSeen, nil)
			} else {
				logger.Infof("WS catch-up skipped: client=%q (no lastSeen in registry)", clientName)
			}
		} else {
			since := make(map[string]time.Time)
			for _, jid := range channels {
				if lastSeen, ok := registry.GetLastSeen(clientName, jid); ok {
					since[jid] = lastSeen
				}
			}
			if len(since) > 0 {
				logger.Infof("WS catch-up start: client=%q cursors=%v", clientName, since)
				missed, catchUpErr = store.GetMessagesSincePerJID(since)
			} else {
				logger.Infof("WS catch-up skipped: client=%q (no lastSeen for any subscribed jid)", clientName)
			}
		}
		// Voice notes still held for their transcript are left out — they'll
		// arrive live, once, with the text. Ones released while this client
		// was away are added back even if its cursor has already passed them.
		defer registry.MarkDisconnected(clientName)
		held, released := broadcaster.catchUpView(registry.LastDisconnected(clientName))
		if catchUpErr == nil && (len(held) > 0 || len(released) > 0) {
			missed = mergeCatchUp(missed, held, released, channels)
		}
		if catchUpErr != nil {
			logger.Warnf("WS catch-up query failed for client %q: %v", clientName, catchUpErr)
		} else if missed != nil {
			logger.Infof("WS catch-up: client=%q replaying %d messages", clientName, len(missed))
			for _, msg := range missed {
				if err := sendAndTrack(ctx, conn, registry, clientName, lastSeenKey(channels, msg.ChatJID), msg); err != nil {
					logger.Warnf("WS catch-up aborted: client=%q sendAndTrack error", clientName)
					return
				}
			}
			logger.Infof("WS catch-up complete: client=%q", clientName)
		}

		ch, typingCh, groupInfoCh, pushNameCh := broadcaster.Subscribe(channels, SubscribeOptions{
			WantTyping:    wantTyping,
			WantGroupInfo: wantGroupInfo,
			WantPushName:  wantPushName,
		})
		defer broadcaster.Unsubscribe(ch)
		logger.Infof("WS subscribed to broadcaster: client=%q channels=%v typing=%v groupinfo=%v pushname=%v", clientName, channels, wantTyping, wantGroupInfo, wantPushName)

		for {
			select {
			case <-ctx.Done():
				logger.Infof("WS disconnect: client=%q context done", clientName)
				conn.Close(websocket.StatusNormalClosure, "client disconnected")
				return
			case msg, ok := <-ch:
				if !ok {
					logger.Warnf("WS broadcaster channel closed: client=%q", clientName)
					conn.Close(websocket.StatusNormalClosure, "broadcaster closed")
					return
				}
				// Always advance last-seen timestamp to avoid replaying
				// already-seen but filtered messages on reconnect.
				_ = registry.UpdateLastSeen(clientName, lastSeenKey(channels, msg.ChatJID), msg.Message.Time)
				logger.Debugf("WS received broadcast: client=%q chat=%q jid=%s id=%s", clientName, msg.ChatName, msg.ChatJID, msg.Message.ID)
				if err := sendToClient(ctx, conn, msg); err != nil {
					logger.Warnf("WS sendToClient error: client=%q chat=%q err=%v", clientName, msg.ChatName, err)
					return
				}
				logger.Debugf("WS sent message: client=%q chat=%q", clientName, msg.ChatName)
			// A nil typingCh (wantTyping == false) is never ready, so this
			// case simply never fires for clients that didn't opt in.
			case tmsg, ok := <-typingCh:
				if !ok {
					logger.Warnf("WS typing broadcaster channel closed: client=%q", clientName)
					conn.Close(websocket.StatusNormalClosure, "broadcaster closed")
					return
				}
				logger.Debugf("WS received typing: client=%q chat=%q jid=%s state=%s fromMe=%v", clientName, tmsg.ChatJID, tmsg.JID, tmsg.State, tmsg.IsFromMe)
				if err := sendTypingToClient(ctx, conn, tmsg); err != nil {
					logger.Warnf("WS sendTypingToClient error: client=%q chat=%q err=%v", clientName, tmsg.ChatJID, err)
					return
				}
			// A nil groupInfoCh (wantGroupInfo == false) is never ready, so
			// this case simply never fires for clients that didn't opt in.
			case gimsg, ok := <-groupInfoCh:
				if !ok {
					logger.Warnf("WS groupinfo broadcaster channel closed: client=%q", clientName)
					conn.Close(websocket.StatusNormalClosure, "broadcaster closed")
					return
				}
				logger.Debugf("WS received groupinfo: client=%q chat=%q", clientName, gimsg.ChatJID)
				if err := sendGroupInfoToClient(ctx, conn, gimsg); err != nil {
					logger.Warnf("WS sendGroupInfoToClient error: client=%q chat=%q err=%v", clientName, gimsg.ChatJID, err)
					return
				}
			// A nil pushNameCh (wantPushName == false) is never ready, so
			// this case simply never fires for clients that didn't opt in.
			case pnmsg, ok := <-pushNameCh:
				if !ok {
					logger.Warnf("WS pushname broadcaster channel closed: client=%q", clientName)
					conn.Close(websocket.StatusNormalClosure, "broadcaster closed")
					return
				}
				logger.Debugf("WS received pushname: client=%q jid=%s", clientName, pnmsg.JID)
				if err := sendPushNameToClient(ctx, conn, pnmsg); err != nil {
					logger.Warnf("WS sendPushNameToClient error: client=%q jid=%s err=%v", clientName, pnmsg.JID, err)
					return
				}
			}
		}
	}
}
