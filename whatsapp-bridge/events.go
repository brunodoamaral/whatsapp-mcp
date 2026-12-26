package main

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"strings"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Handle regular incoming messages with media support
func handleMessage(client *whatsmeow.Client, messageStore *MessageStore, msg *events.Message, logger waLog.Logger) *BroadcastMessage {
	// Save message to database. A message sent to a broadcast list we're on
	// is stored in the sender's DM chat, which is where WhatsApp shows it.
	chatJ := directChatJID(msg.Info)
	chatJID := chatJ.String()
	sender := msg.Info.Sender.User
	var senderName string

	// Address-book name first (resolving a @lid to its phone-number contact),
	// then push name
	if name := contactDisplayName(client, msg.Info.Sender.ToNonAD()); name != "" {
		senderName = name
	} else if sender != "" {
		// Fallback to sender
		senderName = sender
	} else {
		// Last fallback to JID
		senderName = msg.Info.Sender.User
	}

	// Check if this is a forwarded message and adjust chat JID if needed
	if msg.Message != nil && msg.Message.MessageContextInfo != nil {
		// This is a forwarded message - the chat JID should be the current chat, not the original
		// msg.Info.Chat should already contain the correct current chat JID
		tracef("Detected forwarded message from %s to chat %s", sender, chatJID)
	}

	// Get appropriate chat name (pass nil for conversation since we don't have one for regular messages)
	name := GetChatName(client, messageStore, chatJ, chatJID, nil, sender, logger)

	// Update chat in database with the message timestamp (keeps last message time updated)
	errChat := messageStore.StoreChat(chatJID, name, msg.Info.Timestamp)
	if errChat != nil {
		logger.Warnf("Failed to store chat: %v", errChat)
	}

	ex := extractMessage(msg.Message)
	if !ex.stored() {
		// Nothing a messages row could show. A type no extractor knows is
		// kept aside (with its raw proto) and logged, so it can be added.
		if ex.Kind != "" {
			logger.Infof("Unhandled message type %s id=%s chat=%s", ex.Kind, msg.Info.ID, chatJID)
			if err := messageStore.StoreUnhandled(msg.Info.ID, chatJID, sender, msg.Info.Timestamp,
				msg.Info.IsFromMe, ex.Kind, richJSON(msg.Message)); err != nil {
				logger.Warnf("Failed to store unhandled message %s: %v", msg.Info.ID, err)
			}
		}
		return nil
	}
	content := ex.Content
	mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := ex.Media.columns()
	kind := ex.storedKind()
	var rawJSON string
	if ex.Rich {
		rawJSON = richJSON(msg.Message)
	}

	// Extract reply-to message ID if this is a reply
	replyToID := quotedMessageID(msg.Message)

	readEdit := messageStore.isEditInReadChat(msg.Info.ID, chatJID)

	// Store message in database with contact's full name for indexing
	err := messageStore.StoreMessage(
		msg.Info.ID,
		chatJID,
		sender,
		senderName,
		content,
		msg.Info.Timestamp,
		msg.Info.IsFromMe,
		mediaType,
		filename,
		url,
		mediaKey,
		fileSHA256,
		fileEncSHA256,
		fileLength,
		replyToID,
		kind,
		rawJSON,
	)

	if err != nil {
		logger.Warnf("Failed to store message: %v", err)
		return nil
	}

	if readEdit {
		if err := messageStore.extendRead(chatJID, msg.Info.Timestamp); err != nil {
			logger.Warnf("Failed to store read state of %s: %v", chatJID, err)
		}
	}

	// Answering a chat from another device means having read it.
	if msg.Info.IsFromMe {
		if err := messageStore.MarkChatRead(chatJID, msg.Info.Timestamp, msg.Info.Timestamp); err != nil {
			logger.Warnf("Failed to store read state of %s: %v", chatJID, err)
		}
	}

	// An uncaptioned voice note carries its pipeline state in the broadcast,
	// read back rather than assumed: a redelivered message may already have
	// been transcribed, in which case it goes out with the transcript.
	var transcriptStatus string
	if mediaType == "audio" && content == "" {
		if err := messageStore.db.QueryRow(
			`SELECT COALESCE(content, ''), COALESCE(transcript_status, '') FROM messages WHERE id = ? AND chat_jid = ?`,
			msg.Info.ID, chatJID,
		).Scan(&content, &transcriptStatus); err != nil {
			logger.Warnf("Failed to read transcript state for %s: %v", msg.Info.ID, err)
		}
	}

	// Log message reception
	timestamp := msg.Info.Timestamp.Format("2006-01-02 15:04:05")
	direction := "←"
	if msg.Info.IsFromMe {
		direction = "→"
	}

	// Log based on message type
	if mediaType != "" {
		logger.Debugf("[%s] %s %s: [%s: %s] %s", timestamp, direction, sender, mediaType, filename, content)
	} else if content != "" {
		logger.Debugf("[%s] %s %s: %s", timestamp, direction, sender, content)
	}

	return &BroadcastMessage{
		ChatJID:  chatJID,
		ChatName: name,
		Message: MessageWithID{
			ID:        msg.Info.ID,
			Time:      msg.Info.Timestamp,
			Sender:    sender,
			FullName:  senderName,
			Content:   content,
			IsFromMe:  msg.Info.IsFromMe,
			MediaType: mediaType,
			Filename:  filename,
			ReplyToID: replyToID,
			Kind:      kind,

			TranscriptStatus: transcriptStatus,
		},
	}
}

// directChatJID returns the chat a message belongs to. A message sent to a
// broadcast list we're a recipient of belongs to the sender's DM chat: per
// whatsmeow's IsIncomingBroadcast, that is where WhatsApp shows it. Our own
// sends to our own lists stay in the list chat, and status@broadcast is not a
// broadcast list, so it passes through unchanged.
func directChatJID(info types.MessageInfo) types.JID {
	if info.IsIncomingBroadcast() && !info.IsFromMe {
		return info.Sender.ToNonAD()
	}
	return info.Chat
}

// contactDisplayName returns the best stored name for a user JID, or "".
// Address-book names win over push names, and a @lid is resolved to its
// phone-number contact, because the address-book name is stored on the PN
// contact while the LID contact usually only carries a push name.
func contactDisplayName(client *whatsmeow.Client, jid types.JID) string {
	ctx := context.Background()
	contact, _ := client.Store.Contacts.GetContact(ctx, jid)
	if contact.FullName != "" {
		return contact.FullName
	}
	var pnContact types.ContactInfo
	if jid.Server == types.HiddenUserServer {
		if pn, err := client.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			pnContact, _ = client.Store.Contacts.GetContact(ctx, pn)
			if pnContact.FullName != "" {
				return pnContact.FullName
			}
		}
	}
	if contact.PushName != "" {
		return contact.PushName
	}
	return pnContact.PushName
}

// GetChatName determines the appropriate name for a chat based on JID and other info
func GetChatName(client *whatsmeow.Client, messageStore *MessageStore, jid types.JID, chatJID string, conversation interface{}, sender string, logger waLog.Logger) string {
	// Always try to get the current name first, then check database as fallback
	var name string

	if jid.Server == "g.us" {
		// This is a group chat
		tracef("Getting name for group: %s", chatJID)

		// Use conversation data if provided (from history sync)
		if conversation != nil {
			// Extract name from conversation if available
			var displayName, convName *string
			v := reflect.ValueOf(conversation)
			if v.Kind() == reflect.Ptr && !v.IsNil() {
				v = v.Elem()

				// Try to find DisplayName field
				if displayNameField := v.FieldByName("DisplayName"); displayNameField.IsValid() && displayNameField.Kind() == reflect.Ptr && !displayNameField.IsNil() {
					dn := displayNameField.Elem().String()
					displayName = &dn
				}

				// Try to find Name field
				if nameField := v.FieldByName("Name"); nameField.IsValid() && nameField.Kind() == reflect.Ptr && !nameField.IsNil() {
					n := nameField.Elem().String()
					convName = &n
				}
			}

			// Use the name we found
			if displayName != nil && *displayName != "" {
				name = *displayName
			} else if convName != nil && *convName != "" {
				name = *convName
			}
		}

		// Then the name already stored. Renames arrive as events.GroupInfo
		// (applyGroupRename) and every connect re-syncs all names
		// (syncGroupNames), so a known group needs no network call here.
		if name == "" {
			name = storedGroupName(messageStore, chatJID)
		}

		// Only a group seen for the first time is looked up, with a short
		// timeout: this runs inside whatsmeow's node handler, and on a bad
		// link the default 75 s request timeout stalled every message.
		if name == "" {
			ctx, cancel := context.WithTimeout(context.Background(), groupInfoTimeout)
			groupInfo, err := client.GetGroupInfo(ctx, jid)
			cancel()
			if err == nil && groupInfo.Name != "" {
				name = groupInfo.Name
			} else {
				name = fallbackGroupName(jid)
			}
		}

		tracef("Using group name: %s", name)
	} else {
		// This is an individual contact
		tracef("Getting name for contact: %s", chatJID)

		if name = contactDisplayName(client, jid); name != "" {
			tracef("Found contact name: %s", name)
		} else if sender != "" {
			// Fallback to sender
			name = sender
			logger.Warnf("Using sender as fallback: %s", name)
		} else {
			// Last fallback to JID
			name = jid.User
			logger.Warnf("Using JID as last fallback: %s", name)
		}
	}

	// Update the database with the current name
	if name != "" {
		_, err := messageStore.db.Exec("INSERT OR REPLACE INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
			chatJID, name, time.Now())
		if err != nil {
			logger.Warnf("Failed to update chat name in database: %v\n%s", err, debug.Stack())
		}
	}

	return name
}

// Handle history sync events
func handleHistorySync(client *whatsmeow.Client, messageStore *MessageStore, historySync *events.HistorySync, logger waLog.Logger) {
	logger.Infof("Received history sync event with %d conversations", len(historySync.Data.Conversations))

	syncedCount := 0
	for _, conversation := range historySync.Data.Conversations {
		// Parse JID from the conversation
		if conversation.ID == nil {
			continue
		}

		chatJID := *conversation.ID

		// Try to parse the JID
		jid, err := types.ParseJID(chatJID)
		if err != nil {
			logger.Warnf("Failed to parse JID %s: %v", chatJID, err)
			continue
		}

		// Get appropriate chat name by passing the history sync conversation directly
		name := GetChatName(client, messageStore, jid, chatJID, conversation, "", logger)

		// Process messages
		messages := conversation.Messages
		if len(messages) > 0 {
			// Update chat with latest message timestamp
			latestMsg := messages[0]
			if latestMsg == nil || latestMsg.Message == nil {
				continue
			}

			// Get timestamp from message info
			timestamp := time.Time{}
			if ts := latestMsg.Message.GetMessageTimestamp(); ts != 0 {
				timestamp = time.Unix(int64(ts), 0)
			} else {
				continue
			}

			messageStore.StoreChat(chatJID, name, timestamp)

			// Store messages
			for _, msg := range messages {
				if msg == nil || msg.Message == nil {
					continue
				}

				// History sync only runs at pairing, so a type no extractor
				// knows is skipped here rather than kept in unhandled_messages.
				ex := extractMessage(msg.Message.Message)
				if !ex.stored() {
					continue
				}
				content := ex.Content
				mediaType, filename, url, mediaKey, fileSHA256, fileEncSHA256, fileLength := ex.Media.columns()
				histKind := ex.storedKind()
				var histRawJSON string
				if ex.Rich {
					histRawJSON = richJSON(msg.Message.Message)
				}
				tracef("Message content: %v, Media Type: %v", content, mediaType)

				// Determine sender
				var sender string
				isFromMe := false
				if msg.Message.Key != nil {
					if msg.Message.Key.FromMe != nil {
						isFromMe = *msg.Message.Key.FromMe
					}
					if !isFromMe && msg.Message.Key.Participant != nil && *msg.Message.Key.Participant != "" {
						sender = *msg.Message.Key.Participant
					} else if isFromMe {
						sender = client.Store.ID.User
					} else {
						sender = jid.User
					}
				} else {
					sender = jid.User
				}

				// Store message
				msgID := ""
				if msg.Message.Key != nil && msg.Message.Key.ID != nil {
					msgID = *msg.Message.Key.ID
				}

				// Get message timestamp
				timestamp := time.Time{}
				if ts := msg.Message.GetMessageTimestamp(); ts != 0 {
					timestamp = time.Unix(int64(ts), 0)
				} else {
					continue
				}

				// Determine sender's full name for indexing
				var senderFullName string
				if msg.Message.Key != nil && msg.Message.Key.Participant != nil && *msg.Message.Key.Participant != "" {
					// Try to get contact info for this participant
					jid, err := types.ParseJID(*msg.Message.Key.Participant)
					if err != nil {
						logger.Warnf("Failed to parse JID: %v", err)
						continue
					}
					// Same chain as live messages: a @lid participant is
					// resolved to its phone-number contact, where the
					// address-book name lives.
					senderFullName = contactDisplayName(client, jid)
					if senderFullName == "" {
						senderFullName = *msg.Message.Key.Participant
					}
				} else if isFromMe {
					senderFullName = "You"
				} else {
					senderFullName = sender
				}

				histReplyToID := quotedMessageID(msg.Message.Message)

				err = messageStore.StoreMessage(
					msgID,
					chatJID,
					sender,
					senderFullName,
					content,
					timestamp,
					isFromMe,
					mediaType,
					filename,
					url,
					mediaKey,
					fileSHA256,
					fileEncSHA256,
					fileLength,
					histReplyToID,
					histKind,
					histRawJSON,
				)
				if err != nil {
					logger.Warnf("Failed to store history message: %v", err)
				} else {
					syncedCount++
					// Log successful message storage
					if mediaType != "" {
						tracef("Stored message: [%s] %s -> %s: [%s: %s] %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, mediaType, filename, content)
					} else {
						tracef("Stored message: [%s] %s -> %s: %s",
							timestamp.Format("2006-01-02 15:04:05"), sender, chatJID, content)
					}
				}
			}
			if err := messageStore.seedReadState(chatJID, conversation.GetUnreadCount()); err != nil {
				logger.Warnf("Failed to seed read state of %s: %v", chatJID, err)
			}
		}
	}

	logger.Infof("History sync complete. Stored %d messages.", syncedCount)
}

// Request history sync from the server
func requestHistorySync(client *whatsmeow.Client) {
	if client == nil {
		logger.Errorf("Client is not initialized. Cannot request history sync.")
		return
	}

	if !client.IsConnected() {
		logger.Errorf("Client is not connected. Please ensure you are connected to WhatsApp first.")
		return
	}

	if client.Store.ID == nil {
		logger.Errorf("Client is not logged in. Please scan the QR code first.")
		return
	}

	// Build and send a history sync request
	historyMsg := client.BuildHistorySyncRequest(nil, 100)
	if historyMsg == nil {
		logger.Errorf("Failed to build history sync request.")
		return
	}

	_, err := client.SendMessage(context.Background(), types.JID{
		Server: "s.whatsapp.net",
		User:   "status",
	}, historyMsg)

	if err != nil {
		logger.Errorf("Failed to request history sync: %v", err)
	} else {
		logger.Infof("History sync requested. Waiting for server response...")
	}
}

// groupInfoTimeout bounds the one group lookup left on the message path.
const groupInfoTimeout = 10 * time.Second

func fallbackGroupName(jid types.JID) string { return fmt.Sprintf("Group %s", jid.User) }

// storedGroupName returns the group's stored name, or "" when it has none
// or only the fallback placeholder.
func storedGroupName(messageStore *MessageStore, chatJID string) string {
	var name string
	err := messageStore.db.QueryRow(`SELECT name FROM chats WHERE jid = ?`, chatJID).Scan(&name)
	if err != nil || name == "" || name == "Group "+strings.TrimSuffix(chatJID, "@g.us") {
		return ""
	}
	return name
}

// setGroupName renames a group chat that is already stored; it never creates
// a chats row. Reports whether the name changed.
func setGroupName(messageStore *MessageStore, chatJID, name string) bool {
	if name == "" {
		return false
	}
	res, err := messageStore.db.Exec(`UPDATE chats SET name = ? WHERE jid = ? AND name != ?`, name, chatJID, name)
	if err != nil {
		logger.Warnf("Failed to rename group %s: %v", chatJID, err)
		return false
	}
	n, _ := res.RowsAffected()
	return n > 0
}

// applyGroupRename stores a group's new name from a live events.GroupInfo.
func applyGroupRename(messageStore *MessageStore, v *events.GroupInfo) {
	if v.Name != nil && setGroupName(messageStore, v.JID.String(), v.Name.Name) {
		logger.Infof("Group renamed: %s → %q", v.JID, v.Name.Name)
	}
}

// syncGroupNames refreshes every stored group's name with one request. It
// runs on each connect, so names missed while offline, or replaced by the
// fallback placeholder when a lookup failed, are repaired.
func syncGroupNames(client *whatsmeow.Client, messageStore *MessageStore) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	groups, err := client.GetJoinedGroups(ctx)
	if err != nil {
		logger.Warnf("Group name sync failed: %v", err)
		return
	}
	renamed := 0
	for _, g := range groups {
		if setGroupName(messageStore, g.JID.String(), g.Name) {
			renamed++
		}
	}
	logger.Infof("Group name sync: %d groups, %d renamed", len(groups), renamed)
}
