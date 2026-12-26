package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/mdp/qrterminal"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Exit codes distinguish why the process is asking systemd (Restart=always)
// for a relaunch, visible via `systemctl --user status` / journal.
const (
	exitClientOutdated = 2 // events.ClientOutdated: WA rejected our client version outright
	exitMessageStall   = 3 // watchdog: no message observed for messageWatchdogThreshold
)

// messageWatchdogThreshold and messageWatchdogCheckInterval are a fallback
// safety net for the 2026-08-24 incident class: whatsmeow stops
// auto-reconnecting after some connect failures, and only re-fetches the
// latest WhatsApp client version at process startup (see main()). The
// primary response is the *events.ClientOutdated handler below, which exits
// immediately; this watchdog catches any other silent-stall mode by exiting
// if no message event has been observed in messageWatchdogThreshold.
const messageWatchdogThreshold = 3 * time.Hour
const messageWatchdogCheckInterval = 10 * time.Minute

// historyContactsWait bounds how long a history sync waits for the first
// contact sync before it is stored with whatever names are known.
const historyContactsWait = 3 * time.Minute

// lastMessageAt holds the UnixNano time of the last events.Message observed,
// updated from the whatsmeow event handler and read by runMessageWatchdog.
var lastMessageAt atomic.Int64

// runMessageWatchdog exits the process if no WhatsApp message has been
// observed for messageWatchdogThreshold. Intended to run as a goroutine for
// the lifetime of the process.
func runMessageWatchdog() {
	for {
		time.Sleep(messageWatchdogCheckInterval)
		last := time.Unix(0, lastMessageAt.Load())
		if silence := time.Since(last); silence > messageWatchdogThreshold {
			logger.Errorf("No WhatsApp messages received in %s (last at %s) - exiting so systemd restarts and refreshes the client version", silence.Round(time.Minute), last.Format(time.RFC3339))
			os.Exit(exitMessageStall)
		}
	}
}

// searchEnabled indicates whether vector/hybrid search is available.
// Set during NewMessageStore based on whether the embedder initialises successfully.
var searchEnabled bool

// package-level logger, initialized in main()
var logger waLog.Logger
var traceEnabled bool

// audioPipeline downloads and transcribes voice notes in the background.
// Created before the event handler is attached; its methods tolerate a nil
// receiver.
var audioPipeline *AudioPipeline

// tracef logs only when LOG_LEVEL=TRACE
func tracef(format string, args ...interface{}) {
	if traceEnabled {
		logger.Debugf("[TRACE] "+format, args...)
	}
}

func main() {
	// Set up logger
	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = "INFO"
	}
	if strings.ToUpper(logLevel) == "TRACE" {
		traceEnabled = true
		logLevel = "DEBUG"
	}
	logger = waLog.Stdout("Client", logLevel, true)

	reindex := flag.String("reindex", "", `rebuild the search index then exit; use "all" to reindex everything, or a partial JID/phone to reindex only matching chats`)
	cpuprofile := flag.String("cpuprofile", "", "write CPU profile to file (use with --reindex)")
	maxRows := flag.Int("max-rows", 0, "limit rows processed during --reindex (0 = unlimited, useful with --cpuprofile)")
	backfill := flag.Bool("transcribe-backfill", false, "transcribe all voice notes whose media is already on disk, then exit")
	backfillDays := flag.Int("transcribe-since-days", 0, "limit --transcribe-backfill to messages from the last N days (0 = all)")
	skipIndex := flag.Bool("skip-index", false, "with --transcribe-backfill: write transcripts to SQLite only, leaving the bleve index untouched so the bridge can keep running (requires a later --reindex all)")
	migrateBroadcast := flag.Bool("migrate-broadcast-chats", false, "move messages stored under broadcast-list chats into the sender's DM chat, fix raw-number chat names, then exit (run with the service stopped)")
	refillNames := flag.Bool("refill-sender-names", false, "give stored messages and DM chats a contact name where they only have a raw id, then exit (run with the service stopped, then --reindex all)")
	port := flag.Int("port", 8080, "port for the REST/WebSocket API; give each account's instance its own")
	alsoListenFlag := flag.String("also-listen", "", "besides localhost, serve the API on this address to peers in its network, as a CIDR (e.g. 172.17.0.1/16, Docker's bridge, for containers on this host)")
	pairPhone := flag.String("pair-phone", "", "when logging in, request an 8-digit pairing code for this phone number (international format, digits only, e.g. 15551234567) instead of showing a QR code")
	flag.Parse()
	alsoListen, err := parseAlsoListen(*alsoListenFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "invalid --also-listen:", err)
		os.Exit(2)
	}

	if *backfill {
		open := NewMessageStore
		if *skipIndex {
			open = NewMessageStoreDBOnly
		}
		messageStore, err := open()
		if err != nil {
			logger.Errorf("Failed to initialise message store: %v", err)
			os.Exit(1)
		}
		if err := RunTranscribeBackfill(messageStore, *maxRows, *backfillDays); err != nil {
			logger.Errorf("Backfill failed: %v", err)
			messageStore.Close()
			os.Exit(1)
		}
		messageStore.Close()
		os.Exit(0)
	}

	if *migrateBroadcast {
		messageStore, err := NewMessageStore()
		if err != nil {
			logger.Errorf("Failed to initialise message store: %v", err)
			os.Exit(1)
		}
		if err := RunMigrateBroadcastChats(messageStore); err != nil {
			logger.Errorf("Broadcast-chat migration failed: %v", err)
			messageStore.Close()
			os.Exit(1)
		}
		messageStore.Close()
		os.Exit(0)
	}

	if *refillNames {
		messageStore, err := NewMessageStoreDBOnly()
		if err != nil {
			logger.Errorf("Failed to initialise message store: %v", err)
			os.Exit(1)
		}
		if err := RunRefillSenderNames(messageStore); err != nil {
			logger.Errorf("Sender-name refill failed: %v", err)
			messageStore.Close()
			os.Exit(1)
		}
		messageStore.Close()
		os.Exit(0)
	}

	if *reindex != "" {
		var profFile *os.File
		stopProfile := func() {
			if profFile != nil {
				pprof.StopCPUProfile()
				profFile.Close()
				profFile = nil
			}
		}

		if *cpuprofile != "" {
			f, err := os.Create(*cpuprofile)
			if err != nil {
				logger.Errorf("Could not create CPU profile: %v", err)
				os.Exit(1)
			}
			if err := pprof.StartCPUProfile(f); err != nil {
				logger.Errorf("Could not start CPU profile: %v", err)
				f.Close()
				os.Exit(1)
			}
			profFile = f

			// Flush profile on Ctrl+C
			sigs := make(chan os.Signal, 1)
			signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
			go func() {
				<-sigs
				logger.Infof("Interrupted — flushing CPU profile to %s", *cpuprofile)
				stopProfile()
				os.Exit(1)
			}()
		}

		chatFilter := *reindex
		if chatFilter == "all" {
			chatFilter = ""
			logger.Infof("--reindex all: deleting existing index at %s", indexPath)
			if err := deleteIndex(); err != nil {
				logger.Errorf("Failed to delete index: %v", err)
				stopProfile()
				os.Exit(1)
			}
		} else {
			logger.Infof("--reindex %q: reindexing matching chats only", chatFilter)
		}
		messageStore, err := NewMessageStore()
		if err != nil {
			logger.Errorf("Failed to initialise message store: %v", err)
			stopProfile()
			os.Exit(1)
		}
		if err := messageStore.ReIndexAllMessages(*maxRows, chatFilter); err != nil {
			logger.Errorf("Re-indexing failed: %v", err)
			messageStore.Close()
			stopProfile()
			os.Exit(1)
		}
		messageStore.Close()
		stopProfile()
		logger.Infof("Re-indexing complete, exiting.")
		os.Exit(0)
	}

	logger.Infof("Starting WhatsApp client...")

	// Update WhatsApp version to latest
	logger.Infof("Fetching latest WhatsApp version...")
	latestVersion, err := whatsmeow.GetLatestVersion(context.Background(), nil)
	if err != nil {
		logger.Warnf("Failed to fetch latest WhatsApp version, using default: %v", err)
	} else {
		store.SetWAVersion(*latestVersion)
		logger.Infof("Updated WhatsApp version to: %s", latestVersion.String())
	}

	// Create database connection for storing session data
	dbLog := waLog.Stdout("Database", logLevel, true)

	// Create directory for database if it doesn't exist
	if err := os.MkdirAll("store", 0755); err != nil {
		logger.Errorf("Failed to create store directory: %v", err)
		return
	}

	container, err := sqlstore.New(context.Background(), "sqlite3", "file:store/whatsapp.db?_foreign_keys=on&_busy_timeout=5000", dbLog)
	if err != nil {
		logger.Errorf("Failed to connect to database: %v", err)
		return
	}

	// Get device store - This contains session information
	deviceStore, err := container.GetFirstDevice(context.Background())
	if err != nil {
		if err == sql.ErrNoRows {
			// No device exists, create one
			deviceStore = container.NewDevice()
			logger.Infof("Created new device")
		} else {
			logger.Errorf("Failed to get device: %v", err)
			return
		}
	}

	// Create client instance
	client := whatsmeow.NewClient(deviceStore, logger)
	if client == nil {
		logger.Errorf("Failed to create WhatsApp client")
		return
	}

	// History sync must wait for the first contact sync so chat and sender
	// names resolve, but it must not be dropped. ManualHistorySyncDownload
	// used to do the waiting: in manual mode whatsmeow discards the
	// notification and still acks it, so the phone never resends it, and a
	// fresh pairing lost most of its history. Instead the handler blocks on
	// contactsReady, which only stalls whatsmeow's own history goroutine.
	contactsReady := make(chan struct{})
	var contactsReadyOnce sync.Once
	markContactsReady := func() { contactsReadyOnce.Do(func() { close(contactsReady) }) }

	// Initialize message store
	messageStore, err := NewMessageStore()
	if err != nil {
		logger.Errorf("Failed to initialize message store: %v", err)
		return
	}
	defer messageStore.Close()

	// Re-index existing messages
	go func() {
		err := messageStore.ReIndexAllMessages(0, "")
		if err != nil {
			logger.Errorf("Failed to re-index messages: %v", err)
		}
	}()

	broadcaster := NewMessageBroadcaster(refreshFromStore(messageStore))

	// The voice-note pipeline exists before any message can arrive, so the
	// offline backlog delivered on connect is held for its transcript like
	// any live voice note. Its workers start once connected (see below).
	mediaRetrier := NewMediaRetrier(client, messageStore.db)
	mediaFetcher := NewMediaFetcher(client, messageStore.db, mediaRetrier)
	audioPipeline = NewAudioPipeline(mediaFetcher, messageStore)
	audioPipeline.Prepare()
	audioPipeline.onSettled = func(id, chatJID, status string) {
		broadcaster.Release(chatJID, id, status)
	}
	if audioPipeline.cfg.enabled {
		rehold(broadcaster, messageStore)
	}

	registry, err := NewClientRegistry(messageStore.db)
	if err != nil {
		logger.Errorf("Failed to initialize client registry: %v", err)
		return
	}

	// Setup event handling for messages and history sync
	client.AddEventHandler(func(evt interface{}) {
		switch v := evt.(type) {
		case *events.Message:
			lastMessageAt.Store(time.Now().UnixNano())
			// Process regular messages and broadcast to WebSocket subscribers
			if bm := handleMessage(client, messageStore, v, logger); bm != nil {
				dispatchMessage(broadcaster, *bm)
			}

		case *events.Contact:
			tracef("Syncing Contacts!")

		case *events.MediaRetry:
			mediaRetrier.HandleEvent(v)

		case *events.ChatPresence:
			// v.IsFromMe means the update is about our own account: another
			// of our linked devices composing/pausing in that chat, not a
			// separate WhatsApp user. See CLAUDE.md / API.md for details.
			broadcaster.BroadcastTyping(TypingMessage{
				ChatJID:  v.Chat.String(),
				JID:      v.Sender.String(),
				IsFromMe: v.IsFromMe,
				State:    string(v.State),
			})

		case *events.Receipt:
			handleReadReceipt(client, messageStore, v)

		case *events.MarkChatAsRead:
			handleMarkChatAsRead(client, messageStore, v)

		case *events.GroupInfo:
			applyGroupRename(messageStore, v)
			broadcaster.BroadcastGroupInfo(buildGroupInfoMessage(v))

		case *events.PushName:
			broadcaster.BroadcastPushName(PushNameMessage{
				JID:         v.JID.String(),
				OldPushName: v.OldPushName,
				NewPushName: v.NewPushName,
			})

		case *events.HistorySync:
			select {
			case <-contactsReady:
			case <-time.After(historyContactsWait):
				logger.Warnf("History sync: contacts not synced after %s, storing anyway", historyContactsWait)
			}
			handleHistorySync(client, messageStore, v, logger)

		case *events.Connected:
			// Mark ourselves online. Required for WhatsApp to send us any
			// chat-presence (typing/paused) updates at all — see
			// events.ChatPresence below — and as a side effect enables
			// active read receipts. This does make the account show as
			// "online" to contacts. Set DISABLE_AUTO_ONLINE=1 to skip this
			// (chat-presence/typing events won't fire, and the account
			// won't show as online).
			if os.Getenv("DISABLE_AUTO_ONLINE") == "1" {
				logger.Infof("Skipping automatic online presence (DISABLE_AUTO_ONLINE=1)")
			} else if err := client.SendPresence(context.Background(), types.PresenceAvailable); err != nil {
				logger.Warnf("Failed to send available presence: %v", err)
			}

			go syncGroupNames(client, messageStore)

			// Release any waiting history sync even if a step below fails.
			defer markContactsReady()

			// STEP 1: Fetch contacts from critical_unblock_low app state
			logger.Infof("Step 1: Syncing contacts...")
			err := client.FetchAppState(context.Background(), appstate.WAPatchCriticalUnblockLow, true, false)
			if err != nil {
				logger.Infof("Error syncing contacts: %v", err)
				return
			}
			logger.Infof("Contacts synced successfully ✓")
			allContacts, err := client.Store.Contacts.GetAllContacts(context.Background())
			logger.Infof("Total contacts in store1: %d, error: %v", len(allContacts), err)

			markContactsReady() // history sync can now resolve names

			// STEP 2: Fetch other critical app states
			logger.Infof("Step 2: Syncing critical block...")
			err = client.FetchAppState(context.Background(), appstate.WAPatchCriticalBlock, true, false)
			if err != nil {
				logger.Infof("Error syncing critical block: %v", err)
				return
			}
			logger.Infof("Critical block synced ✓")
			allContacts2, err := client.Store.Contacts.GetAllContacts(context.Background())
			logger.Infof("Total contacts in store2: %d, error: %v", len(allContacts2), err)

			// STEP 3: Sync other patches
			logger.Infof("Step 3: Syncing regular patches...")
			for _, patchName := range []appstate.WAPatchName{
				appstate.WAPatchRegularLow,
				appstate.WAPatchRegularHigh,
				appstate.WAPatchRegular,
			} {
				// A full sync emits no events by default, which would lose
				// chats marked read/unread while we were offline. Only this
				// patch carries them; the contacts one must stay silent, or
				// whatsmeow stores its contacts one by one.
				client.EmitAppStateEventsOnFullSync = patchName == appstate.WAPatchRegularLow
				err := client.FetchAppState(context.Background(), patchName, true, false)
				client.EmitAppStateEventsOnFullSync = false
				if err != nil {
					logger.Infof("Error syncing %s: %v", patchName, err)
				} else {
					logger.Infof("%s synced ✓", patchName)
				}
			}

			// STEP 4: Now history sync is ready
			logger.Infof("Step 4: Ready for history sync...")

			allContacts3, err := client.Store.Contacts.GetAllContacts(context.Background())
			logger.Infof("Total contacts in store3: %d, error: %v", len(allContacts3), err)

			// History sync notifications will now be processed
		case *events.LoggedOut:
			logger.Warnf("Device logged out, please scan QR code to log in again")

		case *events.ClientOutdated:
			// whatsmeow does not auto-reconnect after this failure, and only
			// re-fetches the latest WhatsApp client version at startup, so
			// staying up just means silently missing every message until
			// someone notices and restarts by hand (as happened 2026-08-24).
			// Exit now and let systemd (Restart=always) relaunch us.
			logger.Errorf("WhatsApp rejected our client version as outdated - exiting so systemd restarts and refreshes it")
			os.Exit(exitClientOutdated)
		}
	})

	// Create channel to track connection success
	connected := make(chan bool, 1)

	// Connect to WhatsApp
	if client.Store.ID == nil {
		// No ID stored, this is a new client, need to pair with phone
		qrChan, _ := client.GetQRChannel(context.Background())
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}

		go func() {
			for evt := range qrChan {
				if evt.Event == "code" {
					if *pairPhone == "" {
						logger.Infof("Scan this QR code with your WhatsApp app:")
						qrterminal.GenerateHalfBlock(evt.Code, qrterminal.L, os.Stdout)
					}
				} else if evt.Event == "success" {
					connected <- true
					return
				}
			}
		}()

		if *pairPhone != "" {
			// PairPhone requires the login websocket to be up first; the qrChan
			// goroutine above already triggered Connect(), so a short sleep is
			// whatsmeow's documented fallback to GetQRChannel's first event for
			// making sure that's established (see pair-code.go's PairPhone doc).
			time.Sleep(1 * time.Second)
			code, err := client.PairPhone(context.Background(), *pairPhone, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
			if err != nil {
				logger.Errorf("Failed to request pairing code: %v", err)
				return
			}
			logger.Infof("Enter this pairing code in WhatsApp (Settings > Linked Devices > Link a Device > Link with phone number instead): %s", code)
		}

		// Wait for connection
		select {
		case <-connected:
			logger.Infof("Successfully connected and authenticated!")
		case <-time.After(3 * time.Minute):
			logger.Errorf("Timeout waiting for QR code scan")
			return
		}
	} else {
		// Already logged in, just connect
		err = client.Connect()
		if err != nil {
			logger.Errorf("Failed to connect: %v", err)
			return
		}
		connected <- true
	}

	// Wait a moment for connection to stabilize
	time.Sleep(2 * time.Second)

	if !client.IsConnected() {
		logger.Errorf("Failed to establish stable connection")
		return
	}

	logger.Infof("Connected to WhatsApp!")

	// Start the message watchdog. Baseline it to now so a quiet startup
	// doesn't immediately look like a stall.
	lastMessageAt.Store(time.Now().UnixNano())
	go runMessageWatchdog()

	// Start voice-note download/transcription pipeline.
	audioPipeline.Start()
	defer audioPipeline.Stop()

	// Optional FUZZY_BOOST / FUZZY_LENGTH_SCALE overrides for /api/search
	// typo weighting.
	loadFuzzyBoostOverride()
	loadFuzzyLengthScaleOverride()

	// Read-only SQL query endpoint for trusted local tooling.
	if err := initQueryDB(); err != nil {
		logger.Errorf("Failed to init read-only query database: %v", err)
	}

	// Cache for /api/contacts/{jid}/avatar.
	if err := initAvatarDB(); err != nil {
		logger.Errorf("Failed to init avatar cache database: %v", err)
	}

	// Periodic Go-vs-native memory split in the log, and opt-in pprof.
	startMemReporter()
	startPprofServer()

	// Start REST API server
	startRESTServer(client, messageStore, mediaFetcher, broadcaster, registry, *port, alsoListen)

	// Create a channel to keep the main goroutine alive
	exitChan := make(chan os.Signal, 1)
	signal.Notify(exitChan, syscall.SIGINT, syscall.SIGTERM)

	logger.Infof("REST server is running. Press Ctrl+C to disconnect and exit.")

	// Wait for termination signal
	<-exitChan

	logger.Infof("Disconnecting...")
	// Disconnect client
	client.Disconnect()
}
