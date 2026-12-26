# Native SSE

The `sse` package streams exact, authorized channels from a borrowed `broadcast.Fanout`. It starts no network work in `New`. Construct a validating Service separately for publication; neither the gateway nor the optional plugin closes an injected fanout.

```go
options := sse.DefaultOptions()
options.Authenticate = authenticate // reload authoritative credentials on every call
options.Authorize = authorize       // check current exact-channel membership
stream, err := sse.New(fanout, options)
if err != nil { return err }
if err = stream.Start(lifetime); err != nil { return err }
mux.Handle("/broadcast/events", stream)
```

Use a common application lifetime. On shutdown cancel it first, drain/join HTTP handlers and publishers, close/join the gateway, then close the fanout and application stores. `Close` is bounded by the earlier caller deadline or ShutdownTimeout; after a timeout, retain resources and call Close again to finish joining. Callbacks must honor cancellation; an uncooperative callback cannot be safely detached.

For Hypercube, `broadcastplugin.New` accepts `Service`, optional `SSE`, explicit `Lifetime`, optional `Path`, and typed `Middleware`. Pass the same Lifetime to `web.Server.Run`. The plugin binds the same validating Service as `*broadcast.Service` and `broadcast.Publisher`; its stateless API route matches GET and finite HEAD. Use a nested Path (the default `/broadcast/events`) to scope API error rendering; an explicit root-level path such as `/events` selects core’s root API prefix. Core drains HTTP before plugin shutdown, so the explicit lifetime must end streams during that drain. Caller-owned servers cancel the lifetime, shut down/join HTTP, then call application.Shutdown. Preserve `web.ErrHandlersRunning` and retain stores used by unfinished handlers.

## Admission and wire protocol

GET `/broadcast/events?channel=orders.42&channel=account.7` fixes the channel set for that connection. All channels require a trusted nonempty subject and explicit authorization before subscriptions or response commitment. Query subjects/tokens grant no authority. GET/HEAD request bodies are rejected before admission; HTTP1 body rejection closes the connection and expires its read deadline to bound server drain. Default origin policy allows absent Origin or canonical same-origin only; forwarded headers are untrusted. Configure cross-origin policy and credentialed CORS explicitly when needed.

HEAD checks identity, every channel, readiness and capacity, returns 204 on success, and opens no subscription. It is a snapshot, not a reservation. Invalid credentials return401; denial403; malformed query400; oversized URI414; other methods405; operational/readiness/capacity failure503 with integer-seconds Retry-After. Error bodies are fixed safe text.

Successful streams are UTF-8 `text/event-stream`, `Cache-Control: no-store`, `X-Accel-Buffering: no`. Initial retry and `stream.ready` precede all `broadcast` frames. Broadcast data is the shared JSON Event envelope; names remain inside JSON. Comments carry idle heartbeats. Controls have no ID. `stream.reset` means possible loss (`backend_unavailable`, `subscription_failed`, `invalid_backend_event`, `slow_consumer`), closes the connection and requires state refetch. `stream.end` identifies `unauthenticated`, `forbidden`, `identity_changed`, or transient `recheck_failed`.

There is no durable history, replay, automatic publication retry, or delivery acknowledgment. Last-Event-ID is ignored. Event IDs are correlation only. Reconnect establishes fresh authentication and subscriptions; refetch authoritative state on ready/reset. A lost publication response can mean submission uncertainty: reconcile state instead of automatically resending a command.

## Defaults and deployment

`OptionsFromConfig` reads data-only `BROADCAST_SSE_` settings; inject callbacks before New. Defaults: every_event authorization,30s recheck,5s callback batch timeout,15s heartbeat,5s write timeout,30m connection lifetime,10s shutdown,250ms..30s reconnect delay,3s retry;65536 event bytes,64 queued events,1048576 queued bytes,256 connections,8 per subject,32 channels per connection,1024 active channels,8192 URL bytes. Key suffixes are uppercase snake case matching option names (for example `MAX_EVENT_BYTES`, `RECHECK_INTERVAL`, `REAUTHORIZATION`). Explicit zero/negative values fail positive settings; unknown modes and inverted reconnect bounds fail.

Align Service, fanout and SSE maximum event sizes explicitly. An event exceeding a lower gateway limit resets the affected session. Each connection has independent bounded queues; a slow peer cannot hold fast peers. Policy checks run before each event in every_event mode and at idle/continuous-event recheck deadlines. Fresh checks cannot make database policy changes atomic with socket writes.

Exclude SSE from buffering/compression and short request-timeout middleware. Wrappers must expose ResponseController Flush/deadline support directly or via Unwrap. Clear request-wide write deadlines while idle; the adapter bounds every write+flush and joins cancellation callbacks before returning. Configure reverse-proxy buffering off and idle timeout above heartbeat plus scheduling margin. HTTP1.1 and HTTP2 are supported without forced Connection headers.

The [isolated authenticated example](../examples/authenticated/README.md) demonstrates authoritative SQL cookie/bearer validation, two gateways plus a separate publisher, native EventSource recovery and bounded streaming fetch. The foundation production graph imports neither auth nor concrete drivers. The standalone memory SSE example lives in `hypercube-broadcast-memory/examples/sse` and needs no database or Hypercube application.
