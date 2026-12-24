package main

import (
	"fmt"
	"strings"
)

// RunRefillSenderNames gives a contact name to stored messages whose sender
// name is empty or just the sender's own id, wherever one is now resolvable
// from whatsapp.db, and renames DM chats still named after their number.
//
// History sync used to look a group participant up by its @lid only, while
// the address-book name lives on the phone-number contact, so most history
// senders were stored as raw ids. Run with the service stopped, then
// --reindex all, because the search docs embed sender names.
func RunRefillSenderNames(store *MessageStore) error {
	const unnamed = `is_from_me = 0 AND (full_name = '' OR full_name = sender
		OR full_name = substr(sender, 1, instr(sender, '@') - 1))`

	rows, err := store.db.Query(`SELECT DISTINCT sender FROM messages WHERE ` + unnamed)
	if err != nil {
		return err
	}
	var senders []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err == nil && s != "" {
			senders = append(senders, s)
		}
	}
	rows.Close()

	resolved, updated := 0, int64(0)
	for _, sender := range senders {
		// Live rows store the bare user part; try it as a LID first,
		// since that is what WhatsApp sends for group participants now.
		candidates := []string{sender}
		if !strings.Contains(sender, "@") {
			candidates = []string{sender + "@lid", sender + "@s.whatsapp.net"}
		}
		name := ""
		for _, jid := range candidates {
			if name, err = storedContactName(store.db, jid); err != nil {
				return fmt.Errorf("resolve %s: %w", sender, err)
			}
			if name != "" {
				break
			}
		}
		if name == "" {
			continue
		}
		res, err := store.db.Exec(`UPDATE messages SET full_name = ? WHERE sender = ? AND `+unnamed, name, sender)
		if err != nil {
			return fmt.Errorf("update %s: %w", sender, err)
		}
		n, _ := res.RowsAffected()
		updated += n
		resolved++
	}

	renamed, err := renameRawNumberChats(store.db)
	if err != nil {
		return fmt.Errorf("rename chats: %w", err)
	}
	logger.Infof("Sender-name refill done: %d of %d unnamed senders resolved, %d messages updated, %d chats renamed. Run --reindex all so search picks them up.",
		resolved, len(senders), updated, renamed)
	return nil
}
