# Authenticated SSE and WebSocket examples

This isolated Go1.27.5 module uses existing Hypercube auth/session APIs and shared SQLite/WAL records. Root foundation tests do not import its dependencies. Keep the sibling checkout layout from go.mod; the explicit local replacements are also used in CI. CGO and SQLite build support are required.

Start the workspace test services, then prepare local secrets without committing them:

```sh
export APP_KEY="$(openssl rand -base64 32)"
export MAIL_FROM="demo@example.com"
export MAIL_SMTP_ADDRESS="smtp.example.com:587"
export MAIL_SMTP_USERNAME="demo@example.com"
read -rs MAIL_SMTP_PASSWORD
export MAIL_SMTP_PASSWORD
export NOTIFICATION_QUEUE_ENABLED=true
export APP_PREVIOUS_KEYS='[]'
read -rs BROADCAST_EXAMPLE_PASSWORD
export BROADCAST_EXAMPLE_PASSWORD

go run ./cmd/sse --driver redis --endpoint 127.0.0.1:16379 \
  --namespace demo --db ./demo.sqlite --seed --listen 127.0.0.1:8081
```

Open `/web/cookie.html` or `/web/bearer.html`. Seed creates Alice (`alice@example.test`, channel `orders.42`) and Bob (`bob@example.test`, channel `account.bob`) using the supplied password. Existing accounts are never overwritten. Passwords/tokens are never placed in URLs. Cookie mode uses an opaque server-loaded session; bearer mode keeps its token in memory. Every configured callback reloads session/token grants and current SQL channel membership. There is no anonymous session creation or query identity fallback. This is bounded local teaching tooling; deploy real account provisioning, TLS and secret management for an application.

Run a second gateway on8082 with the same database/key and app namespace. Run a third process to publish once:

```sh
go run ./cmd/worker --driver redis --endpoint 127.0.0.1:16379 \
  --namespace demo --channel orders.42 --data '{"changed":true}'
```

Select `valkey` with endpoint127.0.0.1:16380 or `nats` with endpointnats://127.0.0.1:14222 explicitly. Credentials come from BROADCAST_USERNAME/PASSWORD. There is no implicit memory fallback. Broadcast namespace isolates delivery; `--app-namespace` separately scopes shared sessions and rate limits. The worker starts no HTTP server/database, calls Service.Publish once, emits an acceptance ID or finite failure category, and joins its driver. `submission_uncertain` must be reconciled, never automatically replayed.

`go run ./cmd/plugin` takes the same configuration and uses the optional plugin with a common lifetime passed to both plugin and `web.Server.Run`. The example resolves the validating Publisher binding for finite publish requests. Canceling the lifetime stops streams before framework drain/cleanup. Caller-owned shutdown and honest ErrHandlersRunning behavior are exercised in integration/lifecycle_test.go. Application stores/fanout remain owned until every borrower joins.

Finite `/demo/login`, `/demo/state`, `/demo/publish`, `/demo/revoke` endpoints use server-loaded credentials; POST requires JSON and same-origin. Publication commits a SQL revision before submitting one invalidation event. This deliberately has a database/publication gap: no outbox, persistence, retries or replay. Refetch authoritative state on ready/reset and coalesce invalidations. Applications needing snapshot/event sequencing must design it explicitly.

## Verification

With all three real services listening (missing services fail):

```sh
go mod tidy
make fmt
make lint
make test
go test -mod=readonly -race -count=1 -timeout=5m ./...
cd clients
npm ci
npm test
npx playwright install --with-deps chromium
npm run test:browser
```

Node24.13.1 and Playwright1.64.1 are pinned. Chromium tests use real SQL auth, native EventSource, fetch streams and a real Redis connection through a bounded fault proxy. Traces/screenshots/video are disabled to avoid capturing credentials. Test subprocesses, sockets and temporary records have explicit teardown/join paths. Override BROADCAST_TEST_REDIS_ADDR, BROADCAST_TEST_VALKEY_ADDR, BROADCAST_TEST_NATS_URL and corresponding `_USERNAME`/`_PASSWORD` variables when using dedicated services.

Client interfaces return `close()`, also accept AbortSignal, and own one connection/probe/retry generation. Cookie EventSource CONNECTING uses native retry; CLOSED uses a finite credentialed HEAD and explicit recreation. Bearer uses Authorization, bounded incremental UTF-8 parsing and one joined read attempt. Auth controls401/403 stop recovery; transient failures use capped equal jitter and Retry-After. Retry hints clamp250ms..30s; initial equal jitter is125..250ms, capped30s. Default parser line/frame bound is MaxEventBytes+512 bytes; incomplete final frames are discarded. IDs never request replay. Refetch is serialized/aborted to suppress stale snapshots.

See [transport limits and deployment](../../docs/sse.md) for exact wire, options, proxy/writer and ownership contracts. Workspace `test-all.sh` retains independent Go/client/browser results and logs; CI requires every acceptance job to succeed.


## Independently runnable WebSocket example

Keep APP_KEY and the database/app namespace shared across instances.
Configure a separate explicit32-byte ticket sealing key, also shared by instances:

```sh
export APP_PREVIOUS_KEYS='[]'
go run ./cmd/websocket --driver redis --endpoint 127.0.0.1:16379 \
  --namespace demo --db ./demo.sqlite --seed --listen 127.0.0.1:8081
```

Open `/web/websocket.html`. Select cookie or bearer-ticket login; Alice can watch
and send to room.7, Bob to room.8. Channel membership and chat.send action permission
are separate SQL records. The handler derives sender/channel, rechecks action
permission in the state transaction, commits one chat record/revision, then publishes
one chat.created event. A publication failure after commit means unknown outcome.
No outbox/retry/replay closes that gap. Refresh authoritative state before any
explicit retry. The UI keeps only the latest event and coalesces state refetches.

A native Go bearer client can set Authorization directly. Set the access token from
your explicit demo bearer login in BROADCAST_EXAMPLE_TOKEN, then run:

```sh
go run ./cmd/websocket-bearer-client \
  --url 'ws://127.0.0.1:8081/broadcast/ws?channel=room.7' --room 7 --text Hello
```

The browser constructor cannot supply an Authorization header. The bearer browser
uses finite authenticated POST `/broadcast/ws-ticket`, with current channel
permissions and Origin checks. Tickets are random32-byte base64url values, expire
in30s, and redeem transactionally once across instances. SQL stores a digest lookup
and AES-GCM-sealed original credential under the explicitly configured ticket key,
with subject, Origin, path/audience and canonical channel binding. It never stores
plaintext bearer material. Issuance transactionally expires/admit rows under a1024
live-record limit. No background cleanup worker is needed. HEAD uses ordinary
bearer fetch and consumes no ticket. A failed attempt obtains a new ticket.
Only hypercube.broadcast.v1 is selected; ticket offer headers must never be logged.
Every command/recheck calls the original authoritative AuthenticateToken again.
The exchange is example-owned; the generic gateway has no ticket or auth dependency.

`go run ./cmd/plugin --transport websocket` runs the WebSocket-only plugin;
`--transport both` runs SSE and WebSockets sharing one validating publisher.
The standalone `cmd/websocket --transport both` also mounts both. The existing
`cmd/sse`/default plugin remain SSE-only unless explicitly configured otherwise.
All commands take the backend/database/namespace/listen flags above and handle
SIGTERM with owned socket/HTTP/gateway joins before closing fanout and SQL records.

From the sibling memory module, `go run ./examples/websocket` supplies a separate
single-process opaque-cookie demo with no database/framework application. Set
BROADCAST_DEMO_PASSWORD to at least12 characters and open localhost:8080. It performs
real browser application requests and server broadcasts, with no replay.

Client verification includes unknown sent requests, generation/ID isolation,
32 pending commands, byte/bufferedAmount limits, fresh tickets, HEAD auth decisions,
Retry-After/jitter, and actual Chromium cookie/bearer request/membership flows.
Distributed acceptance additionally runs two gateways and a separate worker for
Redis/Valkey/NATS; actions cross instances and transport types. A controlled Upgrade
proxy loses a committed result, stops A, and a real client reports OutcomeUnknown,
reconnects to B with a fresh ticket, and observes exactly one application state change.
No total-order or durable-delivery promise follows from those tests.

Email authentication requires a mail channel, an explicitly enabled notification
queue, and job payload encryption even though registration is disabled.
The shared `MAIL_*`, `NOTIFICATION_*`, and `JOB_PAYLOAD_*` settings above apply to
all server commands; SMS configuration is unnecessary. SMTP uses verified STARTTLS
by default; set `MAIL_SMTP_IMPLICIT_TLS=true` for implicit TLS. Job encryption uses its own purpose-derived keys from `APP_KEY`; protected notification jobs require encryption
even with `JOB_PAYLOAD_REQUIRE_ALL=false`.

`Open` initializes queue tables and registers encrypted notification jobs without
starting consumers. `RunNotifications(ctx)` runs one worker per distinct registered
queue and joins workers on cancellation. Each server command owns this runner;
unexpected termination cancels serving, and shutdown joins it before closing the
notification host and SQL pool. A failed join retains borrowed resources. Queued
recovery mail survives process restarts. The publisher-only `cmd/worker` remains
independent of authentication, mail, and the notification queue.

Tests inject recording mail channels through typed options. Subprocess and browser
tests use local TLS SMTP with trusted test CAs and separate test job keys. Producers
and workers must deploy snapshot version 2 together; old development jobs are not
migrated or replayed automatically.

Application secrets use APP_KEY and APP_PREVIOUS_KEYS (a JSON array of retained Base64 master keys). Auth encryption, challenge proofs, job payloads and 30-second WebSocket tickets use separate derived purposes. Prepare a future key on all readers before promotion; keep old masters until jobs, tickets and retained auth ciphertext no longer need them.
