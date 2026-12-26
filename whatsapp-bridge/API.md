# WhatsApp Bridge API

Base URL: `http://localhost:8080`. The API listens on localhost only, plus the network given with `--also-listen` (Docker's bridge, for containers on the same host).

---

## Send message

```
POST /api/send
```

```json
{
  "recipient": "5511999999999@s.whatsapp.net",
  "message": "Hello!",
  "media_path": "/path/to/file.jpg"
}
```

`media_path` is optional. For groups use `@g.us` JIDs.

Response:
```json
{
  "success": true,
  "message": "Message sent to 5511999999999@s.whatsapp.net"
}
```

---

## Download media

```
POST /api/download
```

```json
{
  "message_id": "ABCDEF123",
  "chat_jid": "5511999999999@s.whatsapp.net"
}
```

Response:
```json
{
  "success": true,
  "message": "Successfully downloaded image media",
  "filename": "image_20260101_120000.jpg",
  "path": "/absolute/path/to/store/5511999999999_s.whatsapp.net/image_20260101_120000.jpg"
}
```

Files are saved as `store/{chat_jid_colons_replaced}/{message_id}_{name}` and cached (re-downloading the same message returns the existing file). `name` is the recorded filename reduced to one safe path element (a document's name comes from its sender). When the file has expired from WhatsApp's servers (403/404/410), the bridge asks the phone to re-upload it and waits up to 30 s; see the status codes under `GET /api/media`.

## Get media bytes

```
GET /api/media?chat_jid=120363000000000000@g.us&message_id=ABCDEF123
```

Downloads the media like `/api/download` (cache, then CDN, then a re-upload request to the phone) and streams the file. Supports `Range`.

| Header | Meaning |
|---|---|
| `Content-Type` | Guessed from the filename extension, else sniffed from the bytes |
| `X-Media-Type` | `image`, `video`, `audio` or `document` |
| `X-Filename` | Recorded filename, URL-escaped (sender-supplied for documents: display only) |

| Status | Meaning |
|---|---|
| 400 | `chat_jid` or `message_id` missing |
| 404 | Unknown message, or not a downloadable media message (links, locations, …) |
| 410 | Gone: expired on WhatsApp's servers and the phone could not re-upload it |
| 504 | The phone did not answer the re-upload request in time (offline); retry later |
| 502 | Other download failure |

---

## Search messages

```
GET /api/search?q=hello&limit=10&days_since=30&chat_jid=...&semantic_weight=0.5&fuzziness=auto
```

| Param | Default | Description |
|---|---|---|
| `q` | required | Search query |
| `limit` | 10 | Max results (max 100) |
| `days_since` | — | Restrict to last N days |
| `chat_jid` | — | Comma-separated JIDs to filter |
| `semantic_weight` | 0.5 | 0 = text only, 1 = semantic only |
| `fuzziness` | `auto` | Typo tolerance: `auto` (edit distance per term by length), `0` (exact), `1`, `2` |

Results are grouped into context windows of up to 16 consecutive messages.

Fuzziness matches against *analyzed* terms — already lowercased, accent-folded
and Portuguese-light-stemmed — so accent and inflection variants (`remedio` /
`remédio`, `comprimido` / `comprimidos`) match at `fuzziness=0` already, and the
edit distance only has to absorb real misspellings. `auto` means edit distance
2 for terms longer than 5 characters, 1 for 3–5, and 0 for 2 or shorter. The
first character of a term must always match. Distance is Damerau, so a
transposition (`aline` / `alien`) counts as one edit, not two.

Fuzzy hits are weighted well below exact ones (0.12 at edit distance 1, 0.04
at 2) and are scaled down further for short words — from 0.10x at three
characters up to 1x at eight or more, measured on the stemmed term. A one-edit
neighbour of a short word is usually a different word (`bolo` / `bola`) rather
than a typo, while for a long word it is almost always a misspelling. Turning
fuzziness on therefore appends near-misses beneath the exact matches instead
of reordering them. This costs nothing in recall: when the spelling you typed
is absent from the index, every candidate is fuzzy and the best true spelling
still ranks first. Both tables are overridable with the
`FUZZY_BOOST=1,0.12,0.04` and
`FUZZY_LENGTH_SCALE=0,0,0,0.1,0.2,0.4,0.7,0.9,1` environment variables.
Values above 2 are clamped.

Scores are normalized so the best hit in a response is always `1.0` and the
rest are relative to it. Raw BM25 scores are not comparable between queries,
and fuzzy matching scales them by the size of the term expansion, so the
absolute number never carried meaning — do not threshold on it across
different queries.

Note: messages within a search result use Go's default (capitalized, no `omitempty`) field names, unlike every other endpoint below — this differs from the `snake_case` used elsewhere in this API.

Response:
```json
{
  "query": "hello",
  "fuzziness": "auto",
  "total": 2,
  "results": [
    {
      "chat_jid": "5511999999999@s.whatsapp.net",
      "chat_name": "John",
      "score": 1.0,
      "messages": [
        {
          "Time": "2026-01-01T12:00:00Z",
          "Sender": "5511999999999",
          "FullName": "John",
          "Content": "Hello there!",
          "IsFromMe": false,
          "MediaType": "",
          "Filename": "",
          "ReplyToID": ""
        }
      ]
    }
  ]
}
```

---

## Message history

```
GET /api/chats/{jid}/messages?limit=50&offset=0&start=...&end=...
```

| Param | Default | Description |
|---|---|---|
| `limit` | 50 | Max results (max 200) |
| `offset` | 0 | Pagination offset |
| `start` | — | RFC3339 timestamp, inclusive |
| `end` | — | RFC3339 timestamp, inclusive |

Results are ordered newest-first.

Example:
```
GET /api/chats/5511999999999@s.whatsapp.net/messages?limit=20&start=2026-01-01T00:00:00Z
```

Response:
```json
{
  "chat_jid": "5511999999999@s.whatsapp.net",
  "count": 2,
  "messages": [
    {
      "id": "ABCDEF123",
      "time": "2026-03-28T20:00:00Z",
      "sender": "5511999999999",
      "full_name": "John",
      "content": "Hello",
      "is_from_me": false,
      "media_type": "image",
      "filename": "photo.jpg",
      "reply_to_id": "XYZ789"
    }
  ]
}
```

`media_type`, `filename`, and `reply_to_id` are omitted when empty.

### Message content and `kind`

`content` is the message's text. For an image, video or document that is its caption. `media_type` is one of `image`, `video`, `audio`, `document` or `sticker`.

Business and structured messages are rendered as readable text in `content` and carry `kind`. `kind` is omitted for plain text and ordinary media.

| `kind` | What it is | `content` | Media |
|---|---|---|---|
| `product` | Catalog item card | `[Produto] <title>`, `Preço: <CUR> <amount>` (sale price first when there is one), description, body, footer, URL | Product image (`image`) |
| `interactive` | Interactive message, including carousels and native-flow buttons | Header, body, footer, `[Botões: a \| b (url)]`, one `— n —` block per carousel card | Header image, video or document |
| `template` | Template message | Title, text, footer, buttons | Header image, video or document |
| `buttons` | Buttons message | Header, text, footer, buttons | Header image, video or document |
| `list` | List message | Title, description, `• row — description` lines; product lists show only section names and item counts, because the message carries no names or prices | none |
| `order` | Order | `[Pedido] <title>`, item count, total | none |
| `reply` | A tapped button or chosen list row | The chosen text | none |
| `location` | Location or live location | `[Localização] <name address>`, `lat,lon`, URL | none |
| `contact` | Contact card(s) | `[Contato] <name>: <phones>` | none |
| `poll` | Poll | `[Enquete] <question>`, `• option` lines | none |
| `event` | Event | `[Evento] <name>`, time, description, location | none |
| `group_invite` | Group invite | `[Convite de grupo] <name>`, caption | none |

When a message has media, `GET /api/media` serves it, product images included. The full message, minus media keys, thumbnails and hashes, is kept in `messages.raw_json` and can be read through `/api/query`. A message of a type the bridge can't render yet is not stored in `messages` and is not pushed. It goes to the `unhandled_messages` table with its `kind` (`unknown:<proto field>`) and `raw_json`.

---

## Profile picture

```
GET /api/contacts/{jid}/profile-picture
```

| Param | Default | Description |
|---|---|---|
| `preview` | false | Return low-res thumbnail instead of full picture |
| `is_community` | false | Required for community group photos (avoids 401) |
| `known_id` | — | Last known picture ID; if unchanged, returns `changed: false` |

Example:
```
GET /api/contacts/5511999999999@s.whatsapp.net/profile-picture
GET /api/contacts/5511999999999@s.whatsapp.net/profile-picture?known_id=abc123&preview=true
```

Response (picture available or changed):
```json
{
  "changed": true,
  "id": "abc123",
  "url": "https://pps.whatsapp.net/v/...",
  "type": "image"
}
```

Response (unchanged, `known_id` matched the current picture):
```json
{ "changed": false }
```

---

## Profile picture (cacheable image)

```
GET /api/contacts/{jid}/avatar
```

Serves the actual image bytes (not JSON) from a small server-side cache, so
it can be used directly as an `<img src>` and rely on standard HTTP caching
instead of re-fetching WhatsApp's short-lived signed CDN URL on every view.
Unlike `/profile-picture`, this URL is stable per `jid` and supports
conditional requests.

Example:
```
GET /api/contacts/5511999999999@s.whatsapp.net/avatar
```

Response headers (picture available):
```
200 OK
ETag: "abc123"
Cache-Control: private, max-age=3600
Content-Type: image/jpeg

<binary image data>
```

Send the `ETag` value back as `If-None-Match` to revalidate without
re-downloading:
```
GET /api/contacts/5511999999999@s.whatsapp.net/avatar
If-None-Match: "abc123"
```
```
304 Not Modified
```

If the contact has no profile picture (or has hidden it), responds `404`
with a `Cache-Control` header too, so repeat requests don't need to ask
WhatsApp again within the cache window.

The server refreshes its cache in the background on access: a cached picture
younger than a few hours is served with no call to WhatsApp at all; older
entries are revalidated cheaply (no image re-download unless the picture
actually changed) rather than re-fetched in full. See this repo's `CLAUDE.md`
for the exact freshness windows and why.

---

## Read-only SQL query

```
POST /api/query
```

```json
{
  "sql": "SELECT jid, name FROM chats WHERE jid = ?",
  "args": ["5511999999999@s.whatsapp.net"],
  "limit": 500
}
```

For trusted local tooling that needs ad-hoc access to `chats`/`messages` beyond
what the fixed endpoints above expose (e.g. cross-chat aggregate prefiltering).
Not intended to be reachable beyond localhost.

`whatsapp.db` is attached read-only as `wdb`, so queries can also join against
`wdb.whatsmeow_contacts` and `wdb.whatsmeow_lid_map` (e.g. to resolve an `@lid`
chat JID to the underlying phone-number JID).

Readable tables are an allowlist: `chats`, `messages`, `client_last_seen`,
`chat_unread`, `chat_read_state`, `unhandled_messages`,
`sqlite_master`, `json_each`/`json_tree`, `wdb.whatsmeow_contacts` and
`wdb.whatsmeow_lid_map`. Every other `whatsapp.db` table (the device keys,
Signal sessions, pre-keys, sender keys, app-state keys and so on) fails with
`access to … is prohibited` / `not authorized`, as do `PRAGMA`s and
`pragma_*` functions. `messages.media_key` always reads as `NULL`.

| Field | Default | Description |
|---|---|---|
| `sql` | required | Must start with `SELECT` or `WITH`. Single statement only |
| `args` | `[]` | Positional `?` parameters, bound (not interpolated) |
| `limit` | 500 | Max rows returned (max 5000) |

Enforcement is layered: the connection itself is opened `mode=ro&_query_only=1`
(SQLite refuses writes at the driver level regardless of the SQL text), an
SQLite authorizer enforces the table allowlist at prepare time, and the
handler additionally rejects anything not starting with `SELECT`/`WITH` and any
multi-statement input. Queries time out after 5s.

Response:
```json
{
  "columns": ["jid", "name"],
  "rows": [["5511999999999@s.whatsapp.net", "John"]],
  "truncated": false
}
```

`truncated: true` means more rows matched than `limit` allowed.

### Unread chats

`chat_unread` has one row per chat (statuses and newsletters excluded), with
your own read state as synced from your other devices:

| Column | Description |
|---|---|
| `chat_jid`, `name` | The chat |
| `unread_count` | Incoming messages newer than `read_up_to` |
| `marked_unread` | You used "mark as unread" on it, even if `unread_count` is 0 |
| `read_up_to` | Timestamp you have read up to. `NULL` if you never read the chat |

```sql
-- unread chats
SELECT * FROM chat_unread WHERE unread_count > 0 OR marked_unread;

-- unread messages
SELECT m.* FROM messages m JOIN chat_unread u ON u.chat_jid = m.chat_jid
WHERE m.is_from_me = 0 AND m.timestamp > COALESCE(u.read_up_to, '');
```

Chats that existed when tracking was first deployed were assumed read at that
moment. Reading a chat through this API does not mark it as read, and neither
does replying through `/api/send`.

---

## Mute chat

```
POST /api/chats/{jid}/mute
```

```json
{ "muted": true }
```

Response:
```json
{
  "success": true,
  "message": "Chat 5511999999999@s.whatsapp.net muted status updated"
}
```

---

## Live messages (WebSocket)

```
GET /ws/messages?client_name=my-app&jids=5511999999999@s.whatsapp.net,123456789@g.us
```

| Param | Default | Description |
|---|---|---|
| `client_name` | required | Unique name for this client (used for catch-up tracking) |
| `jids` | — | Comma-separated JIDs to filter (omit to receive all messages) |
| `typing` | `false` | Set to `true` to also receive typing/paused chat-presence events |
| `groupinfo` | `false` | Set to `true` to also receive group metadata change events (rename, topic, membership, settings) |
| `pushname` | `false` | Set to `true` to also receive contact display-name change events |

Connect with any WebSocket client. Each incoming WhatsApp message is pushed immediately as JSON:

```json
{
  "chat_jid": "5511999999999@s.whatsapp.net",
  "chat_name": "John",
  "message": {
    "id": "ABCDEF123",
    "time": "2026-03-28T20:00:00Z",
    "sender": "5511999999999",
    "full_name": "John",
    "content": "Hello",
    "is_from_me": false,
    "media_type": "image",
    "filename": "photo.jpg",
    "reply_to_id": ""
  }
}
```

A voice note, pushed once its transcript is ready:

```json
{
  "chat_jid": "5511999999999@s.whatsapp.net",
  "chat_name": "John",
  "message": {
    "id": "3A2C376F2F3BA43AB331",
    "time": "2026-09-24T18:18:56-03:00",
    "sender": "5511999999999",
    "full_name": "John",
    "content": "Oi, passa lá em casa amanhã às dez",
    "is_from_me": false,
    "media_type": "audio",
    "filename": "audio_20260924_181856.ogg",
    "transcript_status": "done"
  }
}
```

`media_type`, `filename`, `reply_to_id` and `kind` are omitted when empty.

**Voice notes are delayed until transcribed.** An uncaptioned voice note (`media_type: "audio"`) is not pushed when it arrives. The bridge holds it until its transcription finishes, then pushes it **once**, with the transcript already in `content`. It does not send an empty message first and fill it in later. The hold lasts at most **4 minutes**. After that the message is pushed with whatever it has, and a transcript that finishes later does not trigger a second push (it is still written to the database and search index). Everything else is pushed immediately, as are all messages when transcription is disabled. This applies to your own outbound voice notes (`is_from_me: true`, sent from another device) too.

Voice notes also carry `transcript_status`, so a client can tell "transcribed" from "no text available" without guessing from an empty `content`:

| `transcript_status` | Meaning | `content` |
|---|---|---|
| `done` | Transcribed | the transcript |
| `empty` | Transcribed, but nothing usable (silence, noise) | empty |
| `no_media` | Audio could not be downloaded (expired on WhatsApp's servers) | empty |
| `failed` | ffmpeg/whisper error (retried later; no second push) | empty |
| `pending` / `downloaded` / `retrying` | Still in progress: the 4-minute cap was hit, or transcription is disabled | empty |

The field is omitted for all other messages, and for voice notes that arrived with a caption. Catch-up replays include it too.

*Why:* consumers that react to each incoming message used to analyze the empty audio. They then never saw the transcript, because filling `content` in afterwards sent no event and did not change the message ID.

**Catch-up:** On connect, the server replays all messages missed since this client's last disconnect (tracked by `client_name`). If `jids` is set, only messages matching those JIDs are replayed. This ensures clients never miss messages across restarts. A voice note that is still held is left out of the replay and arrives live once it's released. A voice note released while the client was disconnected is added to the replay, even if later messages have already moved the client's cursor past it. If the bridge restarts while holding voice notes, it re-holds any less than 4 minutes old for the rest of their cap. Older ones are never pushed live and reach clients only through catch-up.

**Typing events (`typing=true`):** When enabled, a `typing` payload is pushed whenever someone starts or stops typing in a chat the connection is subscribed to (or any chat, if `jids` is omitted):

```json
{
  "typing": {
    "chat_jid": "5511999999999@s.whatsapp.net",
    "jid": "5511999999999@s.whatsapp.net",
    "is_from_me": false,
    "state": "composing"
  }
}
```

`state` is `composing` (started typing) or `paused` (stopped typing) — WhatsApp doesn't guarantee a `paused` for every `composing` (e.g. the message may just be sent instead), so don't assume the two always pair up. `is_from_me: true` means `jid` is one of your *own* other linked devices composing/pausing in that chat (WhatsApp's multi-device sync), not another person — the account's own typing indicator isn't shown to itself in the app UI, but the bridge, as a companion device, does receive the underlying protocol event. Typing events are not persisted and are not replayed by catch-up.

For typing events to arrive at all, the bridge sends an "available" presence to WhatsApp on every connect (unconditionally, regardless of whether any client has `typing=true`) — this also makes the account show as online to contacts and enables active read receipts.

**Group info events (`groupinfo=true`):** When enabled, a `groupinfo` payload is pushed whenever a group's metadata changes — rename, topic/description, membership (join/leave/promote/demote), or settings (locked/announce/disappearing-messages/membership-approval/invite-link/deletion) — for a group the connection is subscribed to (or any group, if `jids` is omitted):

```json
{
  "groupinfo": {
    "chat_jid": "123456789@g.us",
    "sender": "5511999999999@s.whatsapp.net",
    "timestamp": "2026-03-28T20:00:00Z",
    "name": {
      "name": "New Group Name",
      "set_by": "5511999999999@s.whatsapp.net"
    }
  }
}
```

Only the field(s) that actually changed in a given event are present; every other field on the payload is omitted. The possible fields are:

| Field | Present when |
|---|---|
| `name` | Group renamed — `{name, set_by}` |
| `topic` | Topic/description changed or cleared — `{topic, deleted, set_by}` |
| `locked` | "Only admins can edit group info" toggled — boolean |
| `announce` | "Only admins can send messages" toggled — boolean |
| `ephemeral` | Disappearing messages toggled/changed — `{enabled, disappearing_timer_seconds}` |
| `membership_approval_required` | Membership approval mode toggled — boolean |
| `deleted` | Group deleted — `{deleted, reason}` |
| `new_invite_link` | Invite link regenerated |
| `join` / `leave` / `promote` / `demote` | JIDs who joined, left, were promoted to admin, or were demoted |
| `suspended` / `unsuspended` | Group suspended/unsuspended |

`sender` is omitted when WhatsApp doesn't report who made the change (e.g. `notify=invite`). Group info events are not persisted and are not replayed by catch-up.

**Push name events (`pushname=true`):** When enabled, a `pushname` payload is pushed whenever a contact's WhatsApp display name changes (detected from an incoming message), regardless of `jids` filtering — a contact's name isn't scoped to one chat:

```json
{
  "pushname": {
    "jid": "5511999999999@s.whatsapp.net",
    "old_push_name": "John",
    "new_push_name": "Johnny"
  }
}
```

Push name events are not persisted and are not replayed by catch-up.

---

## JID formats

- Individual: `5511999999999@s.whatsapp.net`
- Group: `123456789-1234567890@g.us`
- Individual (LID): `77464181153804@lid` — how most DMs arrive today
- Status updates: `status@broadcast`

Broadcast lists (`<digits>@broadcast`) never appear as a chat. A message
someone sends to a list you're on is stored and delivered under the
sender's DM chat, which is where the WhatsApp app shows it.
