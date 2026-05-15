# ircdb — Plan

A modern data model and toolchain for capturing IRC activity, persisting it
to a database, and exposing it over a stable API so new IRC clients can be
built without speaking the IRC protocol directly.

This document is the long-form plan. It is intentionally implementation
focused; numbers, names, and column choices below are starting points to
argue against, not final decisions.

---

## 1. Goals and non-goals

### Goals

- A **canonical, normalized schema** for IRC activity (messages, events,
  channels, networks, identities) that is friendly to relational storage
  and easy to query.
- A **PostgreSQL implementation** as the first concrete backend, with the
  schema designed so it could be ported to SQLite or another RDBMS later.
- A **logger** in the form of an Irssi (Perl) script that streams activity
  from a running Irssi session into the database via the API.
- An **HTTP + WebSocket API** that exposes both historical data
  (paginated, searchable) and a live feed of new events.
- A **Next.js web client** that consumes the API and offers a usable
  read-first IRC experience (browse networks → channels → messages,
  search, follow live).
- An architecture that lets future clients (mobile, terminal, bots,
  exporters) be written against the API alone, without ever opening a
  TCP socket to an IRC server.

### Non-goals (for the first iteration)

- **Being an IRC bouncer.** ircdb does not need to keep an IRC
  connection open on the user's behalf; Irssi already does that. A
  bouncer mode can be layered on later.
- **Sending messages from the web client.** Write-back (sending a
  PRIVMSG from the Next.js UI through Irssi) is a stretch goal, gated
  behind the read path being solid first.
- **Federation / multi-tenant SaaS.** The first deployment target is a
  single user (or a small trusted group) running their own instance.
- **Full IRCv3 client compliance.** We adopt IRCv3 *concepts*
  (message-ids, server-time, account tags, message tags) in the data
  model, but the Irssi script is the only thing that talks IRC, and it
  can degrade gracefully when the network doesn't support a capability.

---

## 2. High-level architecture

```
                +-------------------+
                |   IRC networks    |
                +---------+---------+
                          |
                       IRC/TLS
                          |
                +---------v---------+
                |      Irssi        |
                |  (user session)   |
                |                   |
                |  +-------------+  |
                |  | ircdb.pl    |  |   Perl script, ships events
                |  | (logger)    |  |   over HTTPS to the API.
                |  +------+------+  |
                +---------|---------+
                          | HTTPS (ingest endpoint, bearer token)
                          v
                +-------------------+         +------------------+
                |     ircdb API     +<------->+   PostgreSQL     |
                |  (Node/TS or Go)  |   SQL   |                  |
                |                   |         +------------------+
                |  REST + WS/SSE    |
                +---------+---------+
                          ^
                          | HTTPS / WS
                          |
                +---------+---------+
                |  Next.js client   |
                |  (App Router)     |
                +-------------------+
```

Three deployable units:

1. `ircdb-api` — the database owner. Owns migrations, auth, and all
   reads/writes.
2. `ircdb-irssi` — the Perl script loaded inside the user's Irssi.
3. `ircdb-web` — the Next.js front-end.

Everything except the Irssi process can run together in Docker Compose
for development; the Irssi process runs wherever the user already runs
it (typically a personal server / `tmux` session).

---

## 3. Data model

The model is built around five core ideas:

1. **Network** — a logical IRC network (Libera.Chat, OFTC, a private
   network). Networks have human names and a stable slug.
2. **Server** — a specific host within a network. Useful for debugging
   but most data is keyed off network, not server.
3. **Channel** — a buffer. Either a public `#channel`, a `&local`
   channel, or a synthetic "query buffer" for direct messages with a
   specific nick.
4. **Identity / Nick** — *who* sent a message. IRC nicks are not stable
   identities, so we keep both the raw nick string per message and a
   best-effort `identity` link (using services account name when
   available, else heuristics).
5. **Event** — anything that happened: a message, a join, a part, a
   quit, a kick, a mode change, a topic change, a nick change, a
   self-state change. Messages are modeled as a specialization of
   event so that a channel timeline is a single ordered stream.

### 3.1 Entity overview

| Entity            | Purpose                                                  |
| ----------------- | -------------------------------------------------------- |
| `networks`        | Logical IRC networks                                     |
| `servers`         | Server endpoints belonging to a network                  |
| `channels`        | Channels and query buffers per network                   |
| `identities`      | Stable per-network identity (account or heuristic merge) |
| `nicks`           | Raw nick strings seen on a network, optional FK identity |
| `users`           | Local ircdb users (web/API auth)                         |
| `sessions`        | Auth sessions / API tokens for users and ingesters       |
| `events`          | One row per IRC event on a channel                       |
| `messages`        | Body + flags for events that are PRIVMSG/NOTICE/ACTION   |
| `event_tags`      | IRCv3 message tags (key/value), 0..n per event           |
| `mentions`        | Denormalized list of nicks mentioned in a message        |
| `attachments`     | URLs (and later media) referenced by a message           |
| `channel_members` | Current membership view, maintained by the ingester      |

### 3.2 SQL sketch (PostgreSQL)

Names and types are deliberate but not final. `BIGSERIAL` is used for
event volume; everything else uses `BIGINT`/`TEXT`/`UUID` as fits.

```sql
CREATE TABLE networks (
    id          BIGSERIAL PRIMARY KEY,
    slug        TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE servers (
    id          BIGSERIAL PRIMARY KEY,
    network_id  BIGINT NOT NULL REFERENCES networks(id) ON DELETE CASCADE,
    host        TEXT NOT NULL,
    port        INT  NOT NULL,
    tls         BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (network_id, host, port)
);

CREATE TABLE channels (
    id          BIGSERIAL PRIMARY KEY,
    network_id  BIGINT NOT NULL REFERENCES networks(id) ON DELETE CASCADE,
    name        TEXT NOT NULL,                  -- '#foo' or a query buffer key
    kind        TEXT NOT NULL CHECK (kind IN ('channel','query','status')),
    topic       TEXT,
    topic_set_by TEXT,
    topic_set_at TIMESTAMPTZ,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_event_at TIMESTAMPTZ,
    UNIQUE (network_id, name)
);

CREATE TABLE identities (
    id          BIGSERIAL PRIMARY KEY,
    network_id  BIGINT NOT NULL REFERENCES networks(id) ON DELETE CASCADE,
    account     TEXT,                            -- services account, if known
    display_name TEXT,
    UNIQUE (network_id, account)
);

CREATE TABLE nicks (
    id          BIGSERIAL PRIMARY KEY,
    network_id  BIGINT NOT NULL REFERENCES networks(id) ON DELETE CASCADE,
    nick        TEXT NOT NULL,
    identity_id BIGINT REFERENCES identities(id) ON DELETE SET NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (network_id, nick)
);

CREATE TYPE event_kind AS ENUM (
    'message',      -- PRIVMSG
    'notice',       -- NOTICE
    'action',       -- CTCP ACTION
    'join',
    'part',
    'quit',
    'kick',
    'nick',
    'mode',
    'topic',
    'self_state'    -- our own connect/disconnect, away, etc.
);

CREATE TABLE events (
    id              BIGSERIAL PRIMARY KEY,
    network_id      BIGINT NOT NULL REFERENCES networks(id) ON DELETE CASCADE,
    channel_id      BIGINT REFERENCES channels(id) ON DELETE CASCADE,
    kind            event_kind NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL,        -- server-time when available
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    source_nick_id  BIGINT REFERENCES nicks(id),
    source_nick     TEXT,                        -- denormalized for read speed
    target_nick     TEXT,                        -- e.g. kick target, mode target
    msgid           TEXT,                        -- IRCv3 msgid, if present
    raw             JSONB                        -- normalized payload (mode args, etc.)
);

CREATE UNIQUE INDEX events_msgid_uniq
    ON events (network_id, msgid) WHERE msgid IS NOT NULL;

CREATE INDEX events_channel_time
    ON events (channel_id, occurred_at DESC);

CREATE TABLE messages (
    event_id    BIGINT PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
    body        TEXT NOT NULL,
    body_tsv    TSVECTOR
                  GENERATED ALWAYS AS (to_tsvector('simple', body)) STORED,
    is_action   BOOLEAN NOT NULL DEFAULT FALSE,
    reply_to    BIGINT REFERENCES events(id),    -- IRCv3 +draft/reply
    edited_at   TIMESTAMPTZ
);

CREATE INDEX messages_body_tsv ON messages USING GIN (body_tsv);

CREATE TABLE event_tags (
    event_id    BIGINT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    key         TEXT NOT NULL,
    value       TEXT,
    PRIMARY KEY (event_id, key)
);

CREATE TABLE mentions (
    event_id    BIGINT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    nick        TEXT NOT NULL,
    nick_id     BIGINT REFERENCES nicks(id),
    PRIMARY KEY (event_id, nick)
);

CREATE TABLE attachments (
    id          BIGSERIAL PRIMARY KEY,
    event_id    BIGINT NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    url         TEXT NOT NULL,
    kind        TEXT,                            -- 'link', 'image', 'file', ...
    metadata    JSONB
);

CREATE TABLE channel_members (
    channel_id  BIGINT NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    nick_id     BIGINT NOT NULL REFERENCES nicks(id) ON DELETE CASCADE,
    modes       TEXT NOT NULL DEFAULT '',        -- '+o', '+v', etc.
    joined_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (channel_id, nick_id)
);

CREATE TABLE users (
    id          BIGSERIAL PRIMARY KEY,
    email       TEXT UNIQUE,
    display_name TEXT NOT NULL,
    password_hash TEXT,
    role        TEXT NOT NULL CHECK (role IN ('admin','reader','ingester')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sessions (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id     BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash  TEXT NOT NULL,
    label       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_used_at TIMESTAMPTZ,
    expires_at  TIMESTAMPTZ
);
```

### 3.3 Modeling decisions worth calling out

- **Events table is the spine.** A channel timeline is `SELECT … FROM
  events WHERE channel_id = $1 ORDER BY occurred_at DESC`. Messages
  are a 1:1 specialization joined when needed.
- **`occurred_at` is server-time when the network supports the IRCv3
  `server-time` tag**, otherwise it is the local timestamp at which
  the Irssi script saw the event. The choice is recorded in
  `event_tags` (`source=server-time` vs `source=local`).
- **`msgid` is unique per network** (when present), so retries from
  the Irssi script are idempotent: the same event resent will collide
  on `(network_id, msgid)` and be safely ignored.
- **Mentions are denormalized** at ingest time so the API can answer
  "things that pinged me" without scanning bodies at read time.
- **Channel membership is a *current* view**, not history. Membership
  history can be reconstructed from `events` (joins/parts/quits/kicks)
  when needed.
- **Query buffers (direct messages) are modeled as channels of
  `kind='query'`**, keyed by the *other* party's nick. This keeps a
  single timeline abstraction in the API and UI.

### 3.4 Open questions to revisit

- Do we store per-message colors and formatting (mIRC color codes /
  IRCv3 `+draft/formatting`) verbatim or stripped? Probable answer:
  store the raw body and also a stripped `body_plain` for search.
- Should `events.raw` be `JSONB` or split into per-kind tables? Start
  with `JSONB`; split if a particular kind becomes hot.
- Identity merging policy: account-tag is authoritative; without it,
  do nothing automatic (UI offers a manual "this is the same person"
  action that writes `nicks.identity_id`).

---

## 4. API design

### 4.1 Shape

- Transport: HTTPS, JSON. WebSocket (or SSE) for the live stream.
- Versioning: URL-prefixed (`/v1/...`). Breaking changes bump the prefix.
- Auth: bearer tokens. Tokens have a `role` (`admin`, `reader`,
  `ingester`). The Irssi script uses an `ingester` token.

### 4.2 Read endpoints (sketch)

```
GET  /v1/networks
GET  /v1/networks/:slug
GET  /v1/networks/:slug/channels
GET  /v1/networks/:slug/channels/:name
GET  /v1/networks/:slug/channels/:name/events
        ?before=<event_id>&after=<event_id>&limit=200&kind=message
GET  /v1/networks/:slug/channels/:name/members
GET  /v1/search?q=...&network=...&channel=...&from=...&to=...
GET  /v1/mentions?nick=...&since=...
GET  /v1/events/:id
```

Pagination is cursor-based on `event_id`, not offset, so live appends
don't shift pages.

### 4.3 Ingest endpoints

```
POST /v1/ingest/events            # batch insert, idempotent on msgid
POST /v1/ingest/channels/upsert   # topic / membership snapshots
POST /v1/ingest/identities/link   # account tag observations
```

Ingest endpoints accept a batch (array) so the Irssi script can
buffer during reconnects and flush in one round trip.

### 4.4 Realtime

`GET /v1/stream` upgrades to a WebSocket. The client subscribes to a
set of channels (or `*` for everything they're authorized to see) and
receives newline-delimited JSON events as they're inserted. Server
pushes the same envelope shape as `GET /v1/events/:id` returns, so
the web client can reuse one renderer.

Backpressure: the server keeps a per-connection bounded queue; if a
client falls behind, it gets disconnected with a `since=<event_id>`
hint so it can resync via the REST endpoint and reconnect.

### 4.5 Implementation choice

First implementation target: **Node.js + TypeScript** (Fastify or
Hono) with `pg` and `kysely` (or `drizzle`) for typed queries. This
maximizes code sharing with the Next.js client (shared types,
shared validation via `zod`). Go is a reasonable alternative if the
ingest path becomes the bottleneck; the schema is the same either
way.

---

## 5. Irssi logger script

A single Perl script, loaded into the user's Irssi as
`~/.irssi/scripts/autorun/ircdb.pl`.

### 5.1 Responsibilities

- Subscribe to Irssi signals for every event we care about.
- Translate Irssi's per-signal arguments into the ircdb event
  envelope.
- Buffer events in memory (and optionally on disk) and POST them to
  `/v1/ingest/events` in batches.
- Retry with exponential backoff on network errors; never block the
  Irssi UI.
- Resend on reconnect using `msgid` for dedup so duplicates are
  harmless.

### 5.2 Irssi signals to hook

| Signal                      | Produces event kind   |
| --------------------------- | --------------------- |
| `message public`            | `message`             |
| `message own_public`        | `message` (self)      |
| `message private`           | `message` (in query)  |
| `message own_private`       | `message` (in query)  |
| `message irc action`        | `action`              |
| `message irc notice`        | `notice`              |
| `message join`              | `join`                |
| `message part`              | `part`                |
| `message quit`              | `quit`                |
| `message kick`              | `kick`                |
| `message nick` / `own nick` | `nick`                |
| `message topic`             | `topic`               |
| `event mode`                | `mode`                |
| `server connected/disconn.` | `self_state`          |

For each, we capture: network (from `$server->{tag}` mapped to a
configured slug), channel name, source nick, target (where
applicable), body, IRCv3 tags if available via
`Irssi::signal_get_emitted_args` / `message-tags`, and the local
timestamp as a fallback for `occurred_at`.

### 5.3 Configuration

A small ini/JSON file at `~/.config/ircdb/irssi.conf`:

```json
{
  "api_base":  "https://ircdb.example.com",
  "token":     "…",
  "networks": {
    "libera":   { "irssi_tag": "Libera" },
    "oftc":     { "irssi_tag": "OFTC" }
  },
  "batch": { "max_events": 100, "max_age_ms": 1000 },
  "spool_path": "~/.local/state/ircdb/spool.jsonl"
}
```

The `spool_path` is a JSONL file the script appends to when the API
is unreachable. On reconnect it replays the spool, then truncates.

### 5.4 Out of scope (first iteration)

- Backfilling history from logs already on disk. Will be a separate
  one-shot importer that reads Irssi's text logs and POSTs to the
  same ingest endpoint with `source=backfill` in `event_tags`.

---

## 6. Next.js web client

### 6.1 Stack

- Next.js (App Router) + TypeScript
- Tailwind CSS for styling
- `@tanstack/react-query` for data fetching and cache
- A thin WebSocket client that updates the same query cache on push
- Shared types package imported from the API (single source of
  truth for the event envelope)

### 6.2 Pages / routes

```
/                                  Network picker, recent activity
/n/[network]                       Channel list for a network
/n/[network]/c/[channel]           Channel timeline (paginated + live)
/n/[network]/q/[nick]              Query buffer with a nick
/search?q=...                      Full-text search results
/me/mentions                       My mentions across networks
/settings/tokens                   Manage API tokens
/settings/identities               Manual nick → identity merges
```

### 6.3 Core UX choices

- The channel view is **virtualized** (e.g. `react-virtual`) so it can
  render months of history without choking.
- "Jump to date" and "permalink to event" both work; permalinks use
  `event_id` and the URL pins the view there.
- Live updates animate in at the bottom **only if** the user is
  already scrolled to the bottom; otherwise they accumulate behind a
  "N new messages" pill.
- Read state is per-user, per-channel, stored server-side so it
  follows the user between devices.

### 6.4 Read-only first

The first release is strictly read-only. Send-from-web is a later
addition that will require either:

- a write-back channel from the API to Irssi (a second small Perl
  script that listens for commands), or
- a separate IRC client process owned by ircdb (turns it into a
  bouncer).

We pick one of those *after* the read path is solid.

---

## 7. Security and operations

- All API traffic over TLS. Self-hosted deployments are expected;
  document a reverse proxy (Caddy / nginx) setup.
- Tokens are stored hashed (`argon2id`) in `sessions.token_hash`.
- IRC content can be sensitive (private channels, DMs). The default
  posture is: **the database is private**, and the API requires
  auth for every endpoint. There is no "public" mode in v1.
- The Irssi token is a single-purpose `ingester` token; if leaked it
  can write events but not read other users' data. Rotation is just
  "issue a new token, delete the old row".
- Backups: `pg_dump` is the source of truth; the schema is small
  enough that logical dumps stay tractable for a long time.
- Observability: structured JSON logs, a `/healthz`, basic Prometheus
  counters (`events_ingested_total`, `events_dropped_total`,
  `ws_clients`, `ingest_latency_seconds`).

---

## 8. Repository layout

```
ircdb/
├── PLAN.md                       (this file)
├── README.md
├── api/                          Node/TS API server
│   ├── src/
│   ├── migrations/               SQL migrations (one file per change)
│   └── package.json
├── web/                          Next.js client
│   ├── app/
│   ├── components/
│   └── package.json
├── irssi/                        Perl script + config example
│   ├── ircdb.pl
│   └── ircdb.conf.example
├── shared/                       Shared TS types and zod schemas
│   └── src/
├── docker/                       Compose file, Postgres init, etc.
└── docs/                         Schema diagrams, API examples
```

A single repository (monorepo) is fine at this size. Splitting comes
later if and only if release cadences diverge.

---

## 9. Milestones

Phrased as deliverables, not durations.

### M1 — Schema and migrations

- All tables from §3.2 created via versioned SQL migrations.
- A seed script that loads a few networks and a small fixture of
  events for development.
- `docker-compose up postgres` is enough to get a working DB.

**Done when:** a fresh checkout can `make db.reset && make db.seed`
and end up with a populated Postgres.

### M2 — API skeleton (read path)

- `GET /v1/networks`, `/v1/networks/:slug/channels`,
  `/v1/networks/:slug/channels/:name/events` with cursor pagination.
- Bearer-token auth middleware, tokens managed via a CLI for now.
- Integration tests against a throwaway Postgres in CI.

**Done when:** `curl` against a seeded DB returns paginated events.

### M3 — Ingest path

- `POST /v1/ingest/events` with batch + msgid idempotency.
- Channel/topic upsert and identity-link endpoints.
- Load test: 10k events ingested in one batch without timing out.

**Done when:** a hand-crafted `curl` POST of an event batch shows up
in subsequent reads.

### M4 — Irssi script

- `ircdb.pl` covering the signals in §5.2.
- Batching + retry + disk spool.
- A README in `irssi/` with install instructions and a sample config.

**Done when:** loading the script in a live Irssi session causes
real messages from one channel to appear via the API.

### M5 — Next.js read client

- Pages from §6.2 (minus the settings pages).
- Virtualized channel view with cursor pagination.
- No live updates yet — refresh-to-see-new is acceptable.

**Done when:** a user can browse networks → channels → messages and
search across them.

### M6 — Realtime

- `/v1/stream` WebSocket endpoint.
- Web client subscribes to the channel currently in view and to
  `me/mentions` globally.
- Backpressure / resync semantics from §4.4.

**Done when:** a message typed into Irssi appears in the open web
client within ~1 second without a manual refresh.

### M7 — Polish

- Settings pages: token management, identity merging.
- Read state per user per channel.
- Full-text search UI on top of `messages.body_tsv`.
- Backfill importer that reads existing Irssi text logs.

### Beyond

- Write-back (send messages from the web), media/attachment
  thumbnails, mobile client, alternative DB backend (SQLite),
  multi-user hardening, public-channel sharing.

---

## 10. Risks and mitigations

| Risk                                              | Mitigation                                                                 |
| ------------------------------------------------- | -------------------------------------------------------------------------- |
| Event volume on busy networks blows up the DB     | Partition `events` by month once it matters; keep the hot indexes narrow.  |
| IRCv3 support varies wildly between networks      | Treat every IRCv3 feature as optional; degrade to local timestamps / no msgid. |
| Nick reuse causes identity confusion              | Never auto-merge without an account tag; expose manual merge in the UI.    |
| Irssi script leaks the ingest token in backtraces | Redact the token in the script's own error handler; document `chmod 600`.  |
| WebSocket fan-out becomes a bottleneck            | Per-channel pub/sub via Postgres `LISTEN/NOTIFY` first; Redis if needed.   |
| Schema mistakes are hard to undo with real data   | Every change is a forward-only migration with an explicit data backfill.   |

---

## 11. Glossary

- **Event** — anything that happens on a channel: a message, a join,
  a mode change. The unit of ingestion and the unit of display.
- **Message** — a `PRIVMSG`/`NOTICE`/`ACTION` event with a body.
- **Channel** — any timeline buffer: a public channel, a query
  (direct message), or the synthetic "status" buffer for self-state
  events.
- **Identity** — a stable per-network handle, ideally the user's
  services account name. The thing a UI should group "this person's
  messages" under, instead of grouping by raw nick.
- **Ingester** — a process (today: the Irssi script; tomorrow:
  importers, bridges) that writes events into ircdb via the API.
