# whatsapp-bridge

Go REST/WebSocket bridge over a whatsmeow-backed WhatsApp session, storing
messages in `store/messages.db` and auth/contacts in `store/whatsapp.db`.
API surface is documented in `API.md` — this file is about decisions behind
one addition to it, `POST /api/query`, made while building a companion app
(`../../todo-bruno`) that needed ad-hoc read access this bridge didn't expose.

## `POST /api/query` (`query.go`)

**Why a generic SQL endpoint instead of a narrow one.** The original need was
just "list chats with their last message," but the actual consumer
(`todo-bruno`'s daily scan) needed several different aggregate queries over
`chats`/`messages` as its filtering logic evolved (last-message-not-from-me,
per-group activity windows, reply-cadence stats for context). A narrow
endpoint would mean a Go change + rebuild + service restart per filter tweak;
GraphQL would mean a schema/resolver layer for what is a 3-table SQLite DB.
A read-only SQL endpoint, scoped tightly enough to be safe, covers all of
that with zero further bridge changes.

**Read-only is enforced in layers, not just by string-checking the SQL.**
`initQueryDB` opens a **separate** `*sql.DB` from `MessageStore`'s
read-write one, as `file:store/messages.db?mode=ro&_query_only=1` — SQLite
refuses writes at the driver level on that connection regardless of what the
query text says. `isReadOnlyQuery` (reject anything not starting with
`SELECT`/`WITH`, reject multiple statements) is defense-in-depth on top of
that, not the primary control. This matters because the query text comes
from a trusted-but-not-audited local caller, not from user input filtered
elsewhere.

**`whatsapp.db` is attached a second time, on this connection specifically.**
`MessageStore.newMessageStore` (`store.go`) already does
`ATTACH DATABASE 'file:store/whatsapp.db?mode=ro' AS wdb` — but only on its
*own* connection. `queryDB` is a distinct `*sql.DB`, so it needed its own
`ATTACH` to let `/api/query` callers join against `wdb.whatsmeow_contacts` /
`wdb.whatsmeow_lid_map` (e.g. resolving a `@lid` chat to a real phone number
— needed for `todo-bruno`'s "open in WhatsApp" links). This was added in a
*second* pass after the endpoint already existed and worked for
`chats`/`messages`-only queries — the gap only became visible once a
consumer actually needed `wdb.*`.

**Read-only did not stop it from reading the WhatsApp session, so an
authorizer enforces a table allowlist.** Attaching `whatsapp.db` exposed
`whatsmeow_device` (noise/identity/signed-pre-key private keys, ADV secret),
`whatsmeow_sessions`, `_pre_keys`, `_sender_keys`, `_app_state_sync_keys`,
`_message_secrets` and the rest, which is enough to take over the account.
`messages.media_key` similarly decrypts any media on the CDN. `mode=ro` does
nothing about reads, and parsing SQL text for table names loses to aliases,
CTEs and quoting. So `queryAuthorizer` is installed with
`sqlite3_set_authorizer` on every query connection, and SQLite consults it at
prepare time for every table actually read, whatever the SQL looks like.
It is an allowlist (`queryMainAllowedTables`, `queryWdbAllowedTables`), not
a denylist, so a table whatsmeow adds later stays unreadable until someone
lists it. `media_key` returns `SQLITE_IGNORE`, which reads as `NULL`, so
`SELECT * FROM messages` keeps working. PRAGMA, ATTACH and all other actions
are denied.

One subtlety cost a test failure: for a read that touches no column
(`count(*)`), SQLite passes the schema name *only as written in the SQL*, so
`SELECT count(*) FROM whatsmeow_device` arrives with `dbName == ""`. A rule
that only checks `dbName == "wdb"` lets it through. An empty `dbName` is
checked against the table name alone, which works because the two databases'
table names don't overlap. `pragma_*` and other eponymous virtual tables
show up as reads of `main`, which is why `main` is an allowlist too.
`query_test.go` covers these bypass shapes.

**`ATTACH` and the authorizer live in a driver `ConnectHook`** (custom driver
`sqlite3_query`). `ATTACH` runs first, because the authorizer denies it. The
hook runs on every physical connection the pool opens, so each one gets both
the attach and the authorizer.

**`SetMaxOpenConns(1)` / `SetMaxIdleConns(1)` were load-bearing before the
`ConnectHook`.** `ATTACH` is per-connection SQLite state. If the pool opened a
second physical connection under load, queries against `wdb.*` would
intermittently fail with "no such table" on whichever connection didn't run
the `ATTACH`. `store.go` still does this for that reason. On `queryDB` the `ConnectHook`
now attaches on every connection, so the cap is kept only to stop ad-hoc
queries from competing with `MessageStore`'s writer. Never move the `ATTACH`
or the authorizer back to a one-off `db.Exec`. A second pooled connection
would then have neither, and it would be unrestricted.

## `typing=true` on `/ws/messages` (`broadcaster.go`, `handlers.go`, `main.go`)

**Why `SendPresence(Available)` had to move from "never called" to
"unconditional on every connect."** whatsmeow only emits `events.ChatPresence`
(the typing/paused notification) after the client has sent an "available"
presence at least once — this bridge never did, so chat-presence events
never fired regardless of what the WS layer did with them. Making that call
is a real behavior change, not incidental plumbing: it also makes the
account show as online to contacts and switches on active read-receipt
sending (`sendActiveReceipts` in whatsmeow). Doing it unconditionally at
`*events.Connected` (rather than lazily, only when some client first asks
for `typing=true`) was a deliberate choice confirmed with the user — the
alternative (lazy) would make the account's online/read-receipt behavior
depend on which WS clients happen to be connected, which is a much harder
thing to reason about than "always on once the bridge is running."

**Own-device typing is not a separate feature — it's the same event.**
`events.ChatPresence.IsFromMe` is true when the composing/paused update
came from one of the account's *own* other linked devices (phone/web/desktop)
syncing its typing state in a chat, per whatsmeow's `parseMessageSource`
matching `from.User == clientID.User`. This bridge passes `IsFromMe` straight
through in the `typing` WS payload rather than filtering it out or treating
it specially — a consumer that only cares about "someone typing at me" can
just check `is_from_me == false` client-side.

**Typing events bypass catch-up/persistence entirely.** Unlike
`BroadcastMessage`, `TypingMessage` is never written to SQLite and has no
per-client last-seen cursor in `ClientRegistry` — a missed typing event
while disconnected is meaningless to replay (the state has almost certainly
already changed by the time a reconnecting client would see it), so there
was no reason to pay the same catch-up complexity `messages` needs for
message history.

**Per-subscriber `typingCh` is nil unless requested, not filtered post-hoc.**
`subscriber.typingCh` is left `nil` for connections that didn't pass
`typing=true`. `BroadcastTyping` skips those subscribers outright, and the
WS handler's `select` never fires on a nil channel — so a client that didn't
ask for typing events pays no cost (no allocation, no wasted sends) rather
than receiving-and-discarding.

## Voice notes are held until transcribed (`holdback.go`)

**Why.** Voice notes used to be broadcast on arrival with empty `content`.
The transcript landed in `messages.content` 20–60 s later, and nothing sent
an event for that. On 2026-09-24 WhatsDoing (`../../WhatsDoing`) got voice note
`3A2C376F2F3BA43AB331` (sent 18:18:56). It analyzed the chat at 18:19:08 and
saw only an empty audio. The bridge logged `Transcribed … in 25.1s` at
18:19:23, but the message ID never changed, so WhatsDoing never re-analyzed
the chat, and it created the wrong todo. A consumer that reacts to each
message needs the text in the one event it gets, so the fix is to delay that
event. Sending a second "update" event would instead require every consumer
to handle re-analysis.

**Mechanism.** `dispatchMessage` holds an uncaptioned voice note
(`awaitsTranscript`: status `pending`/`downloaded`/`retrying`, pipeline
enabled) in `MessageBroadcaster.held` instead of broadcasting it. The
pipeline's `onSettled` hook calls `Release` when the note reaches `done`,
`empty`, `no_media` or `failed`. `failed` releases immediately and doesn't
wait 10 minutes for the sweep's retry. `Release` re-reads `content` and
`transcript_status` from SQLite and then calls the unchanged `Broadcast`, so
fan-out stays non-blocking and the `Broadcast:` log lines are unchanged.
`Broadcast held:` / `Broadcast released: … reason=` log each hold and its
release. `transcript_status` is now part of `MessageWithID`, both live and
in catch-up.

**Exactly once comes from the hold map, not from the pipeline.** `Release`
is a no-op for anything not currently held. A transcript that finishes after
the cap, a sweep retry of a `failed` row, and a sweep over a backlog of old
`pending` rows therefore never broadcast. A redelivered event for a held ID
is not held twice. The hold is registered *before* the note is enqueued, so
the pipeline can't settle it before there's a hold to release. Duplicate jobs
(live enqueue plus sweep, now more likely because the pipeline is created
before connect) are skipped in the workers by re-checking the status.

**Cap: 4 minutes (`broadcastHoldCap`).** An average note takes ~30 s on this
Pi, and the longest ones take a few minutes. Whisper's own 20-minute timeout
is far too long to keep a message waiting. After the cap, the message goes
out with its in-progress status and never goes out again.

**Catch-up had to change too, or the hold would leak around it.** A client
that reconnects while a note is held would otherwise get the empty row from
SQLite and then the live release: two deliveries, the first one empty. So
`mergeCatchUp` withholds held notes. A client that disconnects *during* a
hold has a second problem: later messages may already have moved its cursor
past the note's timestamp, so the SQLite replay would miss the note. For this
case, releases are kept in memory for 30 minutes, and each client name's last
disconnect time (`ClientRegistry.disconnectedAt`, also in memory) is tracked.
Releases that happened after that disconnect are added to the replay,
deduplicated by ID.

**Restarts.** Holds are in memory. At startup, `rehold` re-parks voice notes
that are still unsettled and less than one cap old, for the rest of their cap.
Older ones are never broadcast live. They were either released before the
restart or, if the bridge was down for longer than the cap, clients get them
through the SQLite catch-up on reconnect. The pipeline is now created, and
`Prepare`d, before the event handler is attached, so the offline backlog
delivered at connect is held like live traffic. Its workers still start after
connect, as before.

**Outbound voice notes** (`is_from_me`, sent from the phone or another linked
device) arrive as ordinary `events.Message` and take the same path, so they
are held too. WhatsDoing's `on_outbound` needs their text. Messages sent
*through this bridge's* `/api/send` are not echoed back by whatsmeow and were
never broadcast, before or after this change.

## `GET /api/contacts/{jid}/avatar` (`avatar.go`)

**Why a second endpoint instead of changing `/profile-picture`.** The
existing JSON endpoint (`handlers.go::makeGetProfilePictureHandler`) calls
`client.GetProfilePictureInfo` fresh on every request and returns a
short-lived signed WhatsApp CDN `url` — a different URL each time even when
the photo hasn't changed, so a downstream browser can never cache it by URL,
and some JIDs are observed to hang on that full fetch, stalling whoever
called synchronously. A downstream consumer (a Python/FastAPI app rendering
`<img>` tags) needed a URL that is itself stable and standard-HTTP-cacheable.
Changing `/profile-picture`'s response shape would break whatever already
depends on its documented JSON contract (grepped for other callers — none in
this repo, but the contract is public API per `API.md`), so it stays exactly
as-is and the new behavior lives at its own path, serving raw image bytes
instead of JSON.

**Cache table (`store/avatars.db`, its own SQLite file, not a table bolted
onto `messages.db`/`whatsapp.db`).** Everything in it is disposable/derived
— re-fetchable from WhatsApp at any time — so it doesn't belong in either of
the two databases whose loss would actually be a problem. Schema:

```sql
CREATE TABLE avatars (
    jid            TEXT PRIMARY KEY,
    picture_id     TEXT NOT NULL DEFAULT '',  -- whatsmeow's stable id; '' when has_picture is false
    content_type   TEXT NOT NULL DEFAULT '',
    data           BLOB,
    has_picture    BOOLEAN NOT NULL DEFAULT 0,
    fetched_at     TIMESTAMP NOT NULL,        -- when the bytes/absence were last actually established
    revalidated_at TIMESTAMP NOT NULL         -- when we last confirmed that's still current
);
```

A JID with no photo (`ErrProfilePictureNotSet`) — or whose owner has hidden
it from us (`ErrProfilePictureUnauthorized`) — is cached the same way, with
`has_picture = 0` and no bytes, specifically so repeatedly requesting a
contact with no photo doesn't hit WhatsApp on every request. This doesn't
need the `SetMaxOpenConns(1)`/`ATTACH` discipline `store.go`/`query.go` rely
on — there's no cross-database join here — but it's set anyway since the
table is low-traffic and a single writer costs nothing.

**Freshness window: 6 hours before even a cheap revalidation call, 1 hour of
browser-side `Cache-Control`.** Profile pictures change far less often than
messages, so `avatarFreshness` (6h) means at most 4 round-trips to WhatsApp
per contact per day under continuous traffic, while still catching a changed
photo the same day. Past that window the bridge still doesn't re-download
anything by default — it revalidates via whatsmeow's existing
`ExistingID`/`known_id` mechanism (already wired into `/profile-picture` but
previously unused by any caller), which returns "unchanged" without
resending image bytes; a full re-download only happens when whatsmeow
reports the photo actually changed, or there's no cache yet for that JID.
`avatarBrowserMaxAge` (1h) is deliberately shorter than the 6h server-side
window: once a browser's cached copy expires, its next request carries
`If-None-Match`, which lands well inside the 6h window and gets answered
`304` straight from `avatars.db` — the common case never reaches WhatsApp.

**The whatsmeow call and the CDN download both run under a 10s timeout
(`avatarFetchTimeout`), and a timeout falls back to serving stale cache
rather than failing the request.** This was explicitly called out as an
observed failure mode (some JIDs hang on the full profile-picture fetch) —
without a bound, a slow/hung JID would stall the HTTP handler (and whatever
downstream `<img>` load is waiting on it) indefinitely. Since an avatar a few
hours stale is a non-issue for a downstream UI, "serve what we already have"
beats "5xx and make the browser show a broken image" whenever there's
something in the cache to fall back to; only a JID with *no* cache at all and
a failing/timing-out WhatsApp call gets a real error (502).

**ETag / If-None-Match / 304 / Cache-Control, the standard HTTP way.** The
`ETag` is the picture's whatsmeow `id` (the same value the JSON endpoint
calls `id`, and the same thing `known_id`/`ExistingID` round-trips) quoted
per RFC. A matching `If-None-Match` gets a bodyless `304`. `Cache-Control` is
`private` — this is single-consumer image data, not something a shared/CDN
cache should hold — with `max-age` set to `avatarBrowserMaxAge`. The 404
("no photo") response also carries the same `Cache-Control`, so a browser
stops asking for a contact with no photo for the same window rather than
retrying on every page load.

**Route registration mirrors `/profile-picture`** —
`r.Get("/api/contacts/{jid}/avatar", makeGetAvatarHandler(client))` in
`handlers.go`'s `startRESTServer`, using the same `urlParamJID` percent-decode
helper. `initAvatarDB()` is called from `main.go` right after `initQueryDB()`,
logging (not fataling) on failure — consistent with how the query DB's init
failure is handled, since neither endpoint is required for the bridge's core
job of relaying messages.

## `fuzziness` on `/api/search` (`search.go`, `handlers.go`)

**The engine always supported this — it was simply never switched on.** The
bridge built one bleve `MatchQuery` on `context` and never called
`SetFuzziness`/`SetPrefix`, so bleve's default `Fuzziness = 0` applied and
terms had to match the index exactly after analysis. Nothing about the index or the mapping had to change to enable
typo tolerance — it is purely query-time, so turning it on (or off again, or
retuning it) never requires a reindex of `store/messages.bleve`.

**Auto rather than a fixed edit distance.** The distance is picked per term
from the term's length via bleve's own `searcher.GetAutoFuzziness` (>5 chars →
2, 3–5 → 1, ≤2 → 0) — called directly rather than reimplemented, so the
thresholds cannot drift from bleve's. A single fixed
distance is wrong at both ends of that range: distance 1 on a 3-letter stem
matches most of the dictionary, while distance 1 on a long word misses the
two-character slips people actually make. The `fuzziness` param still allows
`0`/`1`/`2` for callers that want to pin it; anything higher is clamped,
because bleve's `MaxFuzziness` is 2 and a larger value is a hard query error
(`fuzziness exceeds max (2)`), not a silently-degraded search.

**Bleve's own MatchQuery fuzziness is not usable for scoring here, so the
terms are expanded by hand.** `MatchQuery` with fuzziness rewrites each token
into a `FuzzyQuery`, whose searcher is a disjunction over *every index term
within edit distance*. The disjunction scorer then multiplies by
`coord = matchedTerms/clauseCount`, and the term scorer multiplies again by
`queryNorm = 1/sqrt(sum of squared clause weights)` — both of which grow with
the size of the expansion. This corpus is WhatsApp messages and is therefore
dense with misspellings, so expansions are huge *and wildly uneven*: measured
on the live index, `aniversario` expands to ~8 terms at edit distance 1 while
`bolo` expands to ~108 (and ~526 at distance 2). Since each token is divided
by its *own* expansion size, a short token is silenced relative to a long one
and multi-word ranking breaks — `q=aniversario bolo` started returning
documents matching only `aniversario`, above documents matching both.

`expandFuzzyTerms` therefore walks the dictionary itself via
`FieldDictFuzzy` (`DictEntry` already carries `EditDistance` and `Count`, so
no `FuzzyAutomaton` is needed) and `buildFuzzyTextQuery` puts every variant of
every token into **one flat disjunction**. The denominator is then a single
constant shared by all tokens, so the per-token distortion cancels. If the
index reader does not implement `IndexReaderFuzzy`, or the walk fails, the
code falls back to `MatchQuery` fuzziness and logs a warning — skewed scoring
beats no search.

**Near-misses are weighted by edit distance *and* by the length of the token
they came from** — `fuzzyDistanceBoost` (1.0 / 0.12 / 0.04) scaled by
`fuzzyLengthScale`, which ramps from 0.10 at three characters to 1.0 at eight
or more. Fuzzy matching is a fallback for when the spelling the user typed is
absent from the index, not a competitor to the spelling that is there.

The length rule exists because **an edit-distance-1 neighbour of a short word
is usually a different word, not a typo**. At four characters the
neighbourhood is ordinary vocabulary — `bolo`/`bola`/`polo`/`bobo` — so a
neighbour says almost nothing; at nine or ten characters practically nothing
but misspellings lands within one edit. This is a separate axis from bleve's
auto-fuzziness, which uses length to decide how far to search; this decides
how much to trust what it finds. Lengths are of the *stemmed* token, since
that is what gets expanded — `stemmer_pt_light` strips a trailing vowel above
four characters, so `obrigado` → `obrigad` (7, nearly full weight) while
`aline` → `alin` (4, heavily discounted).

A flat decay was wrong in both directions. `1/(editDistance+1)` was far too
generous: `coord` is `matchedTerms/clauseCount`, so a document is *rewarded*
for holding several different misspellings of the query word — and `coord` is
per-document, so no boost can cancel it. Searching `predisin` put a document
holding `predsim` and `predsin` at rank 1, above the nine documents that
actually contain `predisin`. A flat 0.03/0.01 fixed that but then under-served
long words, where a near-miss really is a typo.

**Recall does not depend on any of these weights, which is what makes the
tuning one-sided.** When the query's spelling is absent from the index every
candidate is fuzzy, so the shared weight cancels out of the ranking and the
best true spelling lands at rank 1 regardless. Swept from 1/0.5/0.25 down to
1/0.01/0.003, the recall probes (`predisim`, `anivrsario`, `alien`,
`obrigadu`, `bolu`) returned rank 1 at *every* setting. So the weights only
trade against displacement of exact matches, and 0.12/0.04 is where that
flattens: at 0.25 a fuzzy hit pushes a real `predisin` match out of the top
ten.

At the chosen values every guard case sits at its `fuzziness=0` floor —
`predisin`, `bolo`, `aline`, `obrigado` and `aniversario` all show no
non-matching document in the top ten that was not already there without
fuzziness. `predisin` gains one at rank 10 simply because it has only nine
exact matches to fill the page.

A caution on metrics: measure "is this an exact match" against the *stem*, not
the literal word. Counting `obrigado` alone made `obrigada` documents look
like fuzzy intrusions and sent an earlier tuning round chasing a problem that
did not exist.

**`FUZZY_BOOST` and `FUZZY_LENGTH_SCALE` override both tables at runtime**
(`FUZZY_BOOST=1,0.12,0.04`, `FUZZY_LENGTH_SCALE=0,0,0,0.1,0.2,0.4,0.7,0.9,1`;
the last length entry covers everything longer). Parsed in
`loadFuzzyBoostOverride` / `loadFuzzyLengthScaleOverride`, called from
`main.go`. `systemctl --user set-environment` plus a restart is enough — no
rebuild, which is how the sweeps above were run. Note also that scorch builds
its Levenshtein automaton with `transposition=true`, so it is Damerau
distance: `aline`→`alien` is one edit, not two.

**Boosts cannot restore the lost magnitude; normalization does.** The obvious
fix for the collapse — boosting every clause by the clause count so `coord`
cancels — does not work, and it is worth recording why so nobody tries it
again: `TermQueryScorer.Weight()` is `(boost·idf)²` and `queryNorm` is
`1/sqrt(Σ Weight)`, so scaling every boost by the same factor scales
`queryNorm` down by exactly that factor. A uniform boost inside a disjunction
always cancels itself out. Boost only ever expresses *relative* weight, which
is why `fuzzyDistanceBoost` still does its job. Absolute magnitude is instead
restored in `normalizeHitScores`, which divides through by the top score after
the final sort: `coord` and `queryNorm` are constants for a given query, so
they never affected ordering, only scale. This also makes the text-only path
consistent with hybrid search, where bleve's RSF already min-max normalizes
the text leg before fusing it.

**`prefix_length = 1` is a cost guard, not a correctness one.** Fuzzy
expansion walks the term FST; with no prefix constraint, every query term at
distance 2 scans the whole term dictionary of a multi-hundred-MB index. This
build also has bleve's `DisjunctionMaxClauseCount` at its default `0`
(unlimited), so a pathological expansion degrades latency rather than
erroring. `maxFuzzyExpansion` is the second bound, capping each token's
variant list and keeping the closest edits (then the most frequent) when it
has to cut. The tradeoff of the prefix is that a typo in the *first*
character isn't caught; raise it to 2 only if latency demands it, since that
rejects noticeably more real typos.

**Fuzziness applies to stemmed terms, which is why the analyzer matters
here.** `pt_ascii` (`to_lower` → `ascii_folding_custom` → `stop_pt` →
`stemmer_pt_light`) runs on both the index and the query side, so accent
variants (`remedio`/`remédio`) and inflections (`comprimido`/`comprimidos`)
already matched before this change — the edit distance only has to absorb
genuine misspellings. The flip side is that auto's length thresholds are
measured on *stems*, not on what the user typed, so a stem of 6 characters
gets distance 2. If recall ever turns out noisy in practice, `fuzziness=1` is
the dial.

**Side effect on `semantic_weight=1`.** At weight 1 the text leg's fusion
weight is zeroed but the text query is still the base of the search request,
so it acts as a hard filter on which docs the KNN leg can score at all.
Fuzziness widens that
filter, which makes "pure semantic" searches less term-dependent than they
were — an improvement, but a real behavior change for callers that had tuned
around the old narrowness.

**`semantic_weight` has to be set on the top-level query, not the text
query.** Bleve's RSF rescorer reads the text leg's fusion weight from
`req.Query.Boost()` (`rescorer.go`: `origBoosts[0] = bQuery.Boost()`) and
forces the live boost to 1.0 for the search itself. The original code set
`SetBoost(1 - semanticWeight)` on the inner `MatchQuery`, which is the
top-level query *only* when no filter is applied — pass `chat_jid` or
`days_since` and the top level becomes a `BooleanQuery` whose boost defaults
to 1.0 (a nil `*Boost` reads as 1.0), silently pinning the text weight to 1.0
and taking `semantic_weight` out of the loop for every filtered hybrid
search. The boost is now applied to whatever `searchQuery` ends up being,
immediately before the request is built. This is safe because `BooleanQuery`
and `DisjunctionQuery` both ignore their own `BoostVal` when constructing
searchers — on a container query the boost is fusion weight and nothing else.

## Broadcast-list messages go to the sender's DM chat (`events.go`, `migrate_broadcast.go`)

**Why.** WhatsDoing showed a todo whose contact was a raw number
(`77464181153804`) instead of "Andrea Cereijo". Her party invite had been sent
to a *broadcast list*, and the bridge stored it under the list's JID
(`1571572178@broadcast`). That made a phantom chat named after her LID, with
no avatar, no `wa.me` link, and a reply target that isn't a DM.
whatsmeow's `MessageSource.IsIncomingBroadcast()` documents the right
semantics: such a message "shows up in the direct chat with the Sender".
That is what the WhatsApp app does, so it is what the bridge does now.

**`directChatJID`** returns `Sender.ToNonAD()` when
`IsIncomingBroadcast() && !IsFromMe`, and `Chat` otherwise. Everything
downstream (chats/messages rows, WS broadcast, holdback, media dir, index)
follows from that one JID. The explicit `!IsFromMe` keeps our *own* sends to
our own lists in the list chat. `IsIncomingBroadcast`'s second clause (about
`BroadcastListOwner` on our own sends) is about read receipts and is not
relied on. `status@broadcast` isn't a broadcast list (`IsBroadcastList`
excludes it), so statuses are unaffected. History sync still stores
list conversations under the list JID. It only runs at pairing, so that
was left alone.

**Names resolve LID → PN (`contactDisplayName`).** The address-book name lives
on the *phone-number* contact. The `@lid` contact usually only carries a push
name. The order is: FullName of the JID → FullName of its PN (for a `@lid`,
via `Store.LIDs.GetPNForLID`) → push name of the JID → push name of the PN.
It is used both for the chat name and for each message's sender name. This is a visible
change for existing LID chats too. They take the address-book name on their
next message ("Jeferson Veloso" → "Jeferson Veloso Gerente Santander"), the
same as the WhatsApp app shows. That was chosen deliberately over "only fill raw numbers".

**`--migrate-broadcast-chats`** fixes the rows stored before this change. Run
it with the service stopped (bleve's exclusive lock) and after a backup of
`store/messages.db*`, `whatsapp.db` and `messages.bleve`. It is idempotent: a
second run logs all zeros. For each non-status list chat with a single sender,
the target is that sender's DM chat in the form live DMs use (`<sender>@lid`
when lid_map knows the LID, else a known PN). Lists with our own messages, or
with more than one sender, are skipped, never guessed at. Things to know:

- **Dedupe is against both forms of the DM chat.** The same message ID can
  already sit in the sender's *other-form* chat. Andrea's 15/03 message was in
  her PN chat and in a list, and 4 of Pipoca's were too. A check against the
  LID target alone would have made a third copy. So a list row is dropped when
  its ID exists in the target *or* its PN↔LID twin.
- The target `chats` row is created *before* the `UPDATE`, because
  `messages.chat_jid` has a FK to `chats(jid)`. When nothing is left to move,
  no target row is created at all.
- Search docs for lists are deleted by a `RegexpQuery` on `chat_jid`
  (`[0-9]+@broadcast`, so status is excluded) against the *index*, not the
  migrated rows. A crash between the SQL commit and the bleve step therefore
  still cleans up on rerun. Targets are then partially reindexed. A full
  reindex is not needed and would mean hours of re-embedding on the Pi.
- It also renames DM chats still named after their own number wherever the
  same name chain now resolves something.

**Partial reindex now really deletes first.** `reIndexAllMessages`'s doc
comment always said a chat-filtered run deletes the chat's existing docs
first, but nothing did. It only overwrote `chatJID:group` keys. That was fine
until messages could be added out of timestamp order (which shifts group
boundaries) or a chat could vanish. `deleteChatDocs` / `deleteDocsMatching`
(`search.go`) now make it true.

## Historical voice-note transcripts and reindexing on lnx (2026-10-09)

**Where the old transcripts came from.** About 9k voice notes from before the
pipeline existed had empty `content`. Their media had expired, so the bridge
could not transcribe them. The ASR dataset on lnx
(`/data/datasets/audio-whatsapp`) already had Whisper large-v3 text for most
of them, extracted from an iPhone backup. 7,543 rows were imported, with
`transcript_status` `done`, or `empty` when the human-reviewed corrections
left nothing. The join is the media UUID: the dataset's `wav_path` stem equals
`messages.filename` minus the extension. The dataset's own `id` is a path hash,
not a message id. The dataset's chunk-level `exclude_ids` were applied only
for human "both_bad" verdicts and hallucinations, not for its `filterD:*`
training-quality filters. Text that is bad for training is still better than
nothing for search. The script and list are in `/data/whatsapp-bridge-work`
on lnx (`build_import.py`, `import.jsonl`).

**A full reindex runs on lnx, not the Pi.** `--reindex all` works on
`store/` relative to the working directory, so a separate cwd with copied DBs
builds a separate index and leaves the live one untouched. No index-path flag
is needed. Never run that binary without `--reindex` (or another exit-early
flag): it would log in as this WhatsApp device. Two knobs exist for it.
`ortTarball()` picks the x64 ONNX Runtime on amd64. `EMBED_THREADS` raises
ORT's intra-op threads (default 1, which is right for the Pi). With 24
threads, 659k messages took about 80 min, against hours on the Pi. FAISS for
the x86 build is the blevesearch fork built into `~/opt/faiss` on lnx. Build
with `CGO_LDFLAGS="-L$HOME/opt/faiss/lib -Wl,-rpath,$HOME/opt/faiss/lib"`,
since `libfaiss_c.so` has no rpath for `libfaiss.so`.

**x86 vectors are compatible enough.** The same `model_qint8_arm64.onnx`
embeds at 0.998–0.9998 cosine against the Pi's output (`TestEmbedderMemory`
with `EMB_VEC_OUT`/`EMB_VEC_REF`). That is above the ~0.997 the Pi itself
already has between a single-text query embedding and a padded-batch document
embedding.

**The GPU (RTX 3090 on lnx) was tried and is not worth it.** With the GPU
build of ONNX Runtime and the CUDA provider, the qint8 model ran *slower*
than the CPU: 30k rows took 256–518 s against 153 s, at ~0% GPU utilization.
Its quantized ops fall back to the CPU, with copies in between. The fp32
`onnx/model.onnx` does run on the GPU (80 s per 30k rows, where bleve becomes
the bottleneck). But its document vectors are only 0.986–0.998 cosine to the
Pi's qint8 query vectors, and the Pi keeps indexing live messages with qint8.
That was declined in favour of compatibility. Bigger batches don't help
either: padding rows don't move the vectors, but the reindex embeds one chat
at a time, so most calls are short anyway. CUDA 12 and cuDNN 9 for any future
attempt are user-space on lnx: `/usr/local/cuda/targets/x86_64-linux/lib`, and
cuDNN in a conda env's `site-packages/nvidia/cudnn/lib`. The GPU ORT is in
`~/opt/ort-gpu`.

**Cutover** stops the service, partially reindexes on lnx (`--reindex <jid>`)
every chat with rows newer than the snapshot, and swaps the directory. The
previous index is kept as `store/messages.bleve.pre-import`.

## Business and structured messages (`extract.go`)

**Why.** On 2026-12-14 a hotel's business account sent a catalog card ("DIA DE
SPA": image, title, prices, long description, a "Ver" button). The bridge
dropped it without logging anything. The old extractors only knew text and
image/video/audio/document, and anything else came back empty and was
skipped. While checking, a bigger gap showed up: **captions had never been
stored**. Since 2026-11-01, 0 of ~1700 images, videos and documents had any
`content`.

**One extractor, one function per type.** `extractMessage` unwraps the
containers (ephemeral, view-once, document-with-caption, …) and then tries an
ordered slice of `extractor` funcs. Each returns the message as readable text
for `content` and at most one `mediaRef`. Supporting a new type means adding
one func. Structured types render with a short Portuguese tag (`[Produto]`,
`[Localização]`, `[Botões: …]`) so search hits and WhatsDoing's prompts can
tell what the message was. Product prices come from `PriceAmount1000` with
the currency code. Product, header and template images go into the ordinary
media columns, so `MediaFetcher` serves them unchanged. History sync and live
messages both go through it. Live messages are already unwrapped by whatsmeow,
and unwrapping twice is harmless.

**`kind` and `raw_json` are only set for the rich types.** For text and
ordinary media they stay NULL, because `media_type` already says what those
are and 659k rows of JSON would be waste. `raw_json` is there so a renderer
can be fixed against what actually arrived. A known gap is that a product
snapshot's `Description` may come truncated or empty, because the app fetches
the full item from the catalog, and whatsmeow has no call for that.

**`raw_json` has every bytes field stripped** (`clearBytes`, on a clone),
not just `mediaKey`. `media_key` is the one column `/api/query`'s authorizer
hides, because it decrypts the file on the CDN. A JSON copy of it would undo
that, and stripping all bytes also covers key fields a future proto adds.
`TestRichJSONHasNoBytes` guards it.

**Unknown types go to `unhandled_messages`, not `messages`.** The first plan
was to store them as empty rows in `messages`. But the WS catch-up queries
and `/api/query` callers (todo-bruno's "last message" aggregates) read
`messages` without a `content != '' OR media_type != ''` filter, so empty rows
would leak into all of them. A separate table, readable through `/api/query`,
keeps `kind = unknown:<proto field>` and `raw_json`. `Unhandled message type …`
in the log says which type to add next. A known type that renders to nothing
counts as unknown too (e.g. `unknown:interactive`). Reactions, protocol
messages, key distribution and other metadata are in `ignoredFields` and are
neither. History sync skips unknowns, since it only runs at pairing.

**Reply IDs come from any sub-message.** `quotedMessageID` looks for a
`contextInfo` field on every populated top-level field, so a reply sent as an
image or a product card keeps its `reply_to_id`. The old code only checked
extended text.

## Indexing query and "database is locked" (2026-12-24)

After an internet outage the main bridge caught up at 20-30 s per message and
lost 10 of them ("failed to save identity: database is locked"). The query that
reads a context group for indexing joined `wdb.whatsmeow_contacts` through a
plain CTE. SQLite inlined it and scanned all ~3k contacts for each of the
chat's ~18k messages, holding a read lock on `whatsapp.db` (rollback journal)
well past whatsmeow's 5 s busy timeout. `contact_names AS MATERIALIZED`
(`namesCTE` in `search.go`) brings it to ~0.5 s, most of it the `sender_names`
scan of `messages`. `TestNamesQueryReadsContactsOnce` checks the plan. Any
query that touches `wdb` blocks key writes while it runs, so keep them short.

## Listening addresses (`listen.go`)

The API has no authentication, so it listens on `127.0.0.1` and `::1` only
(it used to bind every interface, open to the LAN). The main account's unit
adds `--also-listen 172.17.0.1/16`: NanoClaw's agents run in Docker and call
`host.docker.internal:8080`. That listener only answers peers in that network.
The renata unit doesn't have the flag, so containers can't reach that account.

## Internet outages (2026-12-24)

The link was down 06:30–15:39 and 20:20–01:35, and flaky in between. No hour
lost messages: WhatsApp holds them while the bridge is offline. A start that
can't connect exits and systemd retries, about once a minute. That is noisy
but harmless. Two things were not harmless, and are fixed.

**Group names: no network call on the message path (`events.go`).**
`GetChatName` called `GetGroupInfo` for *every* live group message, inside
whatsmeow's node handler, with whatsmeow's 75 s request timeout. On the flaky
link renata's handler stalled 2m30s, and every message waited behind it.
When a stall ended in a disconnect or restart, the message had been decrypted
(its ratchet saved) but not stored or acked. The redelivery then failed as
"old counter" and was dropped, which lost 2 of renata's messages. A failed
lookup also *replaced* the stored name with the `Group <id>` placeholder,
which hit 18 of renata's groups. Now the stored name is used. Renames come
from `events.GroupInfo` (`applyGroupRename`). `syncGroupNames` refreshes every
name with one `GetJoinedGroups` on each connect, which is also what repaired
the 18. Only a group never seen before is looked up, with a 10 s timeout, and
a placeholder never overwrites a real name.

**Embedder offline start (`embedding.go`).** go-huggingface re-fetches the
repo info (`/api/models/<id>/revision/main`) on every start, even when every
file is cached. If that fails it *deletes* the cached `info/main`. So a start
during an outage ran text-only for the life of the process. Renata did, from
15:39 to 20:20, and was reindexed for it. `readCachedHubInfo` reads the info
before the online attempt. On failure, `offlineHubRepo` serves it from a
loopback server set as the repo's endpoint, so everything else comes from the
cache. `TestEmbedderOffline` (opt-in, `EMB_OFFLINE_TEST=1`) sets `HF_ENDPOINT`
to a closed port to check it. Don't run it without a cached `info/main`. The
library's delete is also why this has to read first and not retry.

## Own read/unread state (`readstate.go`, 2026-12-26)

Consumers read the `chat_unread` view through `/api/query` (see `API.md`).
The state is `chat_read_state`: `read_up_to` per chat, plus the manual
"mark as unread" flag. It isn't columns on `chats` because `StoreChat` and
`GetChatName` use `INSERT OR REPLACE`, which would wipe them.

- **Three sources:** our own read receipts (`read-self`, or `read` with
  `IsFromMe`, depending on the read-receipts privacy setting),
  `events.MarkChatAsRead`, and our own messages from another device.
  `/api/send` doesn't count: an automated reply isn't us reading the chat.
- **A receipt's chat is found by message ID**, not by its JID, because the
  chat may be stored under its LID, its PN or (broadcast lists) the sender's DM.
- **Marks made while offline** only come with the full app-state sync on
  connect, which emits no events by default. `EmitAppStateEventsOnFullSync` is
  on for `regular_low` only. On the contacts patch it would replace whatsmeow's
  bulk contact insert with one insert per contact. Every connect replays old
  marks, so `updated_at` decides which action is newer.
- **Baseline:** when the table is created, existing chats are taken as read.
  After a new pairing, history sync's `UnreadCount` seeds the state.
- **Edits** replace the row with a newer timestamp. In a chat with nothing
  unread, `read_up_to` moves along with it. In a chat that also has unread
  messages, an edited older message does count as unread.

## Not done, on purpose

Row-level or query-level auth/audit beyond "not intended to be reachable
beyond localhost" (per `API.md`) — this bridge has no auth model at all for
any endpoint, so `/api/query` isn't a new category of exposure, just a wider
one on an already-trusted local surface.

## Memory-freeze incident (2026-10-07/08) and the embedder

The host (8 GB Pi 5) froze for ~20h on 2026-10-07/08: RAM and both swapfiles were fully
consumed until the kernel OOM-killed this service (≈1.2 GiB anon RSS + ≈1.26 GiB swap at
~35h uptime, the largest consumer on the box). A restarted instance reached the same size
in ~3h on 2026-10-09. `/proc/PID/smaps` showed ~90 MB of Go heap and ~2.1 GB of C heap.

**Root cause: one ONNX Runtime session per sequence-length bucket (`embedding.go`).**
The `Embedder` used to cache a fixed-shape `ort.AdvancedSession` for each of the 12
`seqLenBuckets`, created the first time a batch of that padded length appeared. Every ORT
session loads and optimizes its *own* copy of the 113 MB qint8 model, so each new bucket
added ~130–200 MB of **C heap**. Measured: 12 buckets ≈ +1.8 GB. That is why the growth was
step-shaped (a step per first-seen bucket; long texts are rare, so the last steps came
hours or days in) rather than a steady leak, and why the Go heap stayed at ~90 MB while
the process sat at 2.5 GB. Go pprof would not have shown it.

It is now **one `ort.DynamicAdvancedSession`**, with ORT's CPU arena and memory-pattern
cache off so per-shape activation buffers are freed after each run. Input tensors are
built per call. Bucketing and the padding to `embBatch` rows are kept on purpose: the
qint8 model quantizes activations per tensor, so padding moves outputs slightly (~0.997
cosine). Keeping the same shapes keeps new vectors identical (≥0.9999) to the ones already
in `messages.bleve`, so no reindex was needed. Do not reintroduce per-shape sessions.

**glibc malloc is pinned in `memstats.go`'s `init`** (`M_MMAP_THRESHOLD=128K`,
`M_ARENA_MAX=2`). With the arena off, ORT frees and reallocates multi-MB buffers on
whichever OS thread the cgo call lands on. glibc's *dynamic* mmap threshold then climbs to
32 MB, and those buffers fragment across up to 8×cores per-thread arenas. Over 300 mixed
batches the default swung between 550 and 935 MB, while the pinned threshold stayed flat
at ~260 MB at the same speed. It is set in code, not in the unit's environment, so it
can't be lost in a unit edit.

`TestEmbedderMemory` (`embedding_mem_test.go`, opt-in with `EMB_MEM_TEST=1`; it loads
the real model) is the regression guard. It logs anonymous memory per bucket and over
mixed batches, and `EMB_VEC_OUT`/`EMB_VEC_REF` compare vectors across a refactor. At
runtime the bridge logs `Embedding: first batch at seqLen=… mem=…` once per bucket, and
every 10 min `Memory: anon=… go_sys=… go_heap=… c≈…`. Here anon is RssAnon+VmSwap, and
file-mapped cache such as bleve segments is excluded. If `c≈` grows the leak is native;
if `go_sys` grows, set `PPROF_ADDR=127.0.0.1:6060` in the unit and diff
`go tool pprof -base` heap snapshots. pprof has its own localhost listener.

Guardrails kept after the incident: the service is capped via user drop-in
`~/.config/systemd/user/whatsapp-bridge.service.d/memory.conf` (`MemoryHigh=1.5G`,
`MemoryMax=2G`, `MemorySwapMax=1G`), so a leak kills and restarts only this service, and
earlyoom runs host-wide. Note that sitting at `MemoryHigh` throttles the bridge into
multi-second `Node handling took …` stalls long before `MemoryMax` kills it, so treat
those warnings as a memory signal too.

## Media download (`media.go`)

**One code path.** `/api/download`, `/api/media` and the voice-note pipeline
all go through `MediaFetcher.Fetch`. Don't add another downloader.

**File layout: `store/<chat_jid>/<message_id>_<name>`.** A document's name is
chosen by its sender, so `mediaFilePath` reduces it to one path element (no
`/`, `\`, `..`, control characters) and checks that the result stays inside
`store/`. The message id keeps two `invoice.pdf` files, or two images received
in the same second, from sharing one file. Files downloaded before this change
(`store/<chat>/<name>`) are not used, except that `localMediaPath` still reads
the old path for voice notes, whose names the bridge generated. Downloads go
to a temp file and are renamed into place, one per message at a time
(singleflight).

**Expired media is requested from the phone, transparently.** On a CDN
403/404/410, `Fetch(askPhone=true)` sends a media-retry receipt
(`MediaRetrier`), waits up to 30 s for `*events.MediaRetry`, downloads from the
fresh path and saves it to `messages.url`. Concurrent requests for one message
share one receipt. All `*events.MediaRetry` go to `MediaRetrier.HandleEvent`.
The voice-note pipeline calls `Fetch(askPhone=false)` in its retry loop (a 403
right after arrival is often CDN propagation) and only then asks the phone,
off the download worker, with the row in `retrying`.
