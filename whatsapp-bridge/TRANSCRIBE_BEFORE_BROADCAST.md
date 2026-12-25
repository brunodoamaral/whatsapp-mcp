# Hold audio broadcasts until transcription finishes

Voice notes are currently broadcast to WebSocket subscribers with empty `content`, before they've been transcribed. I want the bridge to hold back an audio message's broadcast until its transcription finishes, then send it once with the transcript already in `content`. Subscribers should never get an empty audio message that later gets filled in.

## Why

WhatsDoing (`../../WhatsDoing`) runs an LLM scan as soon as the watcher receives an inbound message. Today (2026-09-24) Gisele sent voice note `3A2C376F2F3BA43AB331` (chat `146321046536211@lid`) at 18:18:56. WhatsDoing analyzed the chat at 18:19:08 and saw only an empty audio. The bridge logged `Transcribed … in 25.1s` at 18:19:23 and updated `messages.content`. But no event was sent, and the message ID didn't change, so WhatsDoing never re-analyzed the chat. The todo it created was wrong.

## Requirements

1. **Inbound audio is broadcast only after transcription reaches a terminal state**, as one broadcast with the transcript in `message.content`. That covers `done`, `empty`, `no_media` and `failed` (don't wait for the 10-minute sweep retry after `failed`). Messages that aren't audio are broadcast immediately, as now.
2. **Add `transcript_status` to the broadcast payload** (`MessageWithID` or `BroadcastMessage`), so a client can tell "transcribed" from "transcription failed or unavailable" without guessing from empty text.
3. **Cap how long a broadcast can be held.** Whisper's timeout is 20 min, and a slow queue or a media retry (`retrying`, 30 s) shouldn't hold a message indefinitely. Propose a cap (I'm thinking ~3–5 min). After it, broadcast with whatever status the message has, and make sure the later transcription doesn't produce a second broadcast.
4. **Transcription disabled** (`transcribeConfig.enabled == false`): broadcast immediately, as today.
5. **Outbound voice notes** (`is_from_me`): check whether they go through the same pipeline and broadcast path. If they do, hold them too. WhatsDoing mines Bruno's outbound messages for facts (`on_outbound`), so it needs their text as well.
6. **Restarts:** decide what happens to held broadcasts when the bridge restarts. At minimum, don't broadcast a flood of old messages when the `sweep()` resumes. Only broadcast recent ones (e.g. those within the cap), if any.
7. **Delivery must stay exactly once** per message. Keep the current non-blocking fan-out and the `Broadcast:` log lines, and add a log line when a broadcast is held and when it's released, with the reason.

## Also

- Update `API.md` and `CLAUDE.md` to explain the new delay and the reason for it (the incident above).
- Rebuild with `./build.sh` and run `systemctl --user restart whatsapp-bridge.service`. It's `--user`, not plain `systemctl`.
- Verify with a real voice note. Watch `journalctl --user -u whatsapp-bridge.service -f` and a WebSocket subscriber, and confirm the message shows up once, after the `Transcribed …` line, with `content` filled.
- Don't touch the WhatsDoing repo. Once this lands, I'll handle anything needed there (reading `transcript_status`) in that repo.
