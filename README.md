# Broadcasting foundation

Standalone event publication, test recording and exact-channel fanout, with shared
policy/lifecycle code for optional transports. Publishing and direct subscriptions
need no framework application, gateway, authentication module or browser adapter.
The foundation does not start a server or choose a backend.

```go
recorder := broadcasttest.NewRecorder()
service, err := broadcast.NewService(broadcast.Options{Publisher: recorder})
if err != nil {
    return err
}
err = service.Publish(ctx, broadcast.Event{
    Channel: "orders:1",
    Name:    "changed",
    Data:    json.RawMessage(`{"status":"ready"}`),
})
if err != nil {
    return err
}
events := recorder.Events() // independent snapshots with completed ID/time
```

Run the complete example with `go run ./examples/recorder`. Recorder is a test
helper, not production history. Applications can implement Publisher or PublisherFunc
without a driver, or inject one of the independent Fanout modules:

| Module | Scope |
|---|---|
| hypercube-broadcast-memory | Isolated single-process instance; no shared delivery |
| hypercube-broadcast-redis | Ordinary exact Redis Pub/Sub |
| hypercube-broadcast-valkey | Ordinary exact Valkey Pub/Sub on owned dedicated connections |
| hypercube-broadcast-nats | Core NATS exact subjects, without queue groups or JetStream |

Each driver exposes New and implements Publisher, Open and Close. Open receives
the complete subscription lifetime; Subscribe/Unsubscribe wait for acknowledgments.
Receive has one consumer and returns independently owned Data. A Receive call's
cancellation leaves its session usable; lifetime cancellation or a failed/ambiguous
change terminates it. Cancel consumers, join subscriptions, then close the injected
Fanout using a finite context. A timed-out Close retains ownership; repeated Close
continues joining. The shared gateway always borrows its Fanout.

## Event and submission contract

One Event addresses one exact channel. Completed events have a nonempty ID, valid
name/channel, JSON-encodable nonzero Time and valid UTF-8 JSON Data; null is valid.
Service copies caller Data, completes missing ID/time, validates and measures the
full encoding, then calls its injected Publisher once. Caller-supplied IDs/times
are preserved. Callers must not mutate Data concurrently with Publish, and may
reuse it after return.

EncodeEvent uses compact standard encoding/json output with its default HTML
escaping. MaxEventBytes includes the full envelope. Equal-to-limit encodings fit;
oversize encodings fail. DecodeEvent bounds input before parsing, rejects malformed,
trailing JSON and duplicate fields (including case/escaped aliases), validates the event and owns
the returned Data. Unknown fields are ignored when unique; duplicate unknown
fields are rejected deliberately.

Channels use `[A-Za-z0-9][A-Za-z0-9._:-]*`, up to200 bytes; event names use the same
grammar up to128 bytes. IDs contain1–128 ASCII letters, digits, underscores or
hyphens. Fanout namespaces use the channel grammar up to64 bytes and are required.
ChannelTopic encodes namespace/channel with unpadded base64url under the versioned
`hypercube.broadcast.v1.` prefix. Namespaces isolate deployments and do not grant
permissions; Redis DB numbers do not isolate ordinary Pub/Sub.

Submission success acknowledges backend processing, never persistence, browser
receipt, application execution or delivery to every subscriber. No driver retries
an uncertain publication, drains buffered publications on shutdown, restores a
failed subscription transparently, or supplies durable replay/deduplication. A
later independent Publish can create a fresh connection after failure.

Root sentinels distinguish invalid options/events, excessive size, closure,
unavailability, definitive rejection, slow consumers and uncertain submission.
Use errors.Is/As. Printable error text is sanitized; unwrapped native/callback
causes can contain private diagnostics. Observed successful publication responses
win cancellation races; cancellation before submission is not uncertain.

## Defaults and explicit configuration

| Typed option | Default |
|---|---|
| Options.Timeout |10s|
| FanoutOptions.MaxEventBytes |65536|
| FanoutOptions.Namespace |required|
| FanoutOptions.Timeout |10s|
| FanoutOptions.BufferEvents |256|
| FanoutOptions.BufferBytes |4194304|

Typed numeric zero selects defaults; negatives fail. BufferBytes must hold at
least one maximum-sized event. Publishers and fanout clients are supplied
explicitly; their owners control shutdown. No configuration store is read.
Driver READMEs describe typed endpoints, credentials, and native SDK fields.

## Shared runtime and verification

Public package stream contains trusted Identity, policy/health types and shared
sentinels. The transport-neutral engine remains private in internal/gateway.
It provides finite origin/request checks, trusted authentication, per-channel
authorization, bounded clients, shared references, generation fencing, revocation,
retry health and joined cleanup. The optional [native SSE](docs/sse.md) and [bidirectional WebSocket](docs/websocket.md) adapters share it. See [transport/plugin selection](docs/transports.md). See [backend semantics](docs/backend-contract.md),
[policy](docs/gateway-policy.md) and [lifecycle](docs/gateway-lifecycle.md).

For each of the five sibling modules, use installed Go1.27.5 and run:

```sh
GOTOOLCHAIN=local go mod tidy
make fmt
make lint
make test
GOTOOLCHAIN=local go test -mod=readonly -race -count=1 -timeout=5m ./...
```

Workspace `./start-test-services.sh` reuses/starts eight loopback services, refusing
unexpected container images or port bindings. Then `./test-all.sh` preserves all
existing module checks and runs all five broadcasting modules with explicit
test-only Redis/Valkey/NATS endpoints. Service tests fail when a configured service
is unavailable; absent endpoints only skip those dedicated integration cases.
Protocol/TLS/lifecycle fixtures still run. CI includes unit/fixture, race/service,
lint and readonly dependency jobs; its aggregate job requires every result success.

This development checkout uses sibling replacements and unreleased placeholder
requirements. Consumers use normal published module versions after coordinated
release, without copying those replacements. See [release prerequisites](docs/release.md).

Shared application cache and queue are optional. Injected resources remain caller-owned. Synchronous operations need no shared application cache or queue.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.

## SQL row identities during development

Framework and bundled example tables use a database-generated signed 64-bit `id`
primary key. PostgreSQL uses `BIGINT GENERATED ALWAYS AS IDENTITY`, MySQL uses
`BIGINT AUTO_INCREMENT`, and SQLite uses `INTEGER PRIMARY KEY AUTOINCREMENT`.
Public UUIDs and opaque record identifiers remain unique secondary identifiers
(`public_id`); derived hashes use named lookup columns. Internal relationships
use numeric foreign keys. Standalone authorization subjects and notification
recipients remain external strings. Public Go fields, routes, and JSON IDs keep
their existing meaning. Notification pagination still orders by public delivery ID.

These initial schemas replace the development schemas; no backfill is provided.
Before using them with an existing development database, deliberately reset or
recreate that disposable database and reapply migrations and seeders. Back up any
needed data first. Startup does not automatically erase or convert existing data.
Generated IDs increase for successful sequential inserts, but need not be gapless
or reflect transaction commit order. Upserts retain the existing numeric identity.
