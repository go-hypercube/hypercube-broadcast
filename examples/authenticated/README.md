# Authenticated native SSE examples

This isolated Go1.27.5 module uses existing Hypercube auth/session APIs and shared SQLite/WAL records. Root foundation tests do not import its dependencies. Keep the sibling checkout layout from go.mod; the explicit local replacements are also used in CI. CGO and SQLite build support are required.

Start the workspace test services, then prepare local secrets without committing them:

```sh
export BROADCAST_EXAMPLE_KEY="$(openssl rand -base64 32)"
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
