# Native WebSockets, protocol version 1

Package `github.com/go-hypercube/hypercube-broadcast/websocket` adds optional native
WebSockets to the standalone Publisher/Fanout foundation. It is not Socket.IO or
Engine.IO. It provides no polling fallback, replay, command persistence, presence,
publication retry, delivery receipt or cross-reconnect deduplication.

Construct a gateway with an explicitly selected Fanout and authoritative callbacks:

```go
options := websocket.DefaultOptions()
options.Authenticate = authenticate // reload the original session/token each time
options.Authorize = authorizeChannel
options.AuthorizeMessage = authorizeAction
options.Handler = websocket.MessageHandlerFunc(handleAction)
gateway, err := websocket.New(fanout, options)
if err != nil { return err }
if err := gateway.Start(lifetime); err != nil { return err }
mux.Handle("/broadcast/ws", gateway)
```

`New` performs validation without I/O. `Start` starts asynchronous backend admission;
check `Health` or use authenticated finite HEAD until it reports ready. `Close(ctx)`
stops admission, interrupts sockets and joins handlers/workers under its smaller
caller/configured budget. A timeout retains ownership; call Close again to finish.
The injected fanout and callback dependencies remain caller-owned until successful
Close and HTTP handler drain. SSE is not required to run this gateway.

Authenticate and Authorize are mandatory even when initial channels are empty.
Handler and AuthorizeMessage are either both present or both absent; typed nil is
rejected. Broadcast-only connections are supported, but application requests then
return a correlated `unknown_action` rejection. Action permission is independent
of channel membership. The handler must enforce transactional business invariants
again during mutation because pre-handler permission can race application state.

## HTTP admission and deployment

Use HTTP/1.1 GET with Upgrade/Connection, version13, a valid WebSocket key, and
`hypercube.broadcast.v1` offered as subprotocol. Repeat the exact `channel` query
parameter for initial memberships; an empty initial set is allowed. The adapter
checks Origin, fresh identity, all channel permissions, capacity and acknowledged
backend subscriptions before upgrading. Ready is always the first application
message. A failed upgrade releases references and reservations.

HEAD on the same URL authenticates/authorizes/readiness-checks finitely and returns
204 without a socket or persistent subscriptions. It is advisory, not a lease.
Errors:400 malformed input,401 credential,403 permission/Origin,405 method,414 URL,
426 missing valid upgrade/version protocol,500 unsupported writer,503 operational
failure/capacity with Retry-After. HEAD works with HTTP/2; extended CONNECT is not
implemented. Route upgrades over HTTP/1.1 through an Upgrade-aware proxy.

Default Origin policy accepts absent Origin or canonical same-origin HTTP(S).
CORS middleware does not grant WebSocket origin permission. Applications may inject
CheckOrigin for a trusted reverse-proxy/cross-origin policy. The SDK duplicate check
is bypassed only after the shared policy has approved the actual request.

ResponseController/Unwrap preserve Hypercube middleware writer compatibility. The
adapter captures the hijacked connection and clears inherited HTTP deadlines before
SDK workers use it. Socket operations have their own budgets. Exclude the route
from buffering, response compression and short HTTP timeout middleware; configure
proxy upgrade forwarding and idle/read timeouts longer than heartbeat/pong budgets.
HTTP Shutdown ignores hijacked sockets: pass the SAME explicit lifetime to gateways,
plugin and `web.Server.Run`. Cancel it before draining handlers or releasing stores.
Caller-owned servers cancel lifetime, close/join gateways, join HTTP handlers, then
shut down the app and close fanout/stores. Uncooperative callbacks preserve
ErrHandlersRunning/resource-retention behavior; Go cannot forcibly terminate them.

## Wire messages and outcomes

One UTF-8 JSON object per text message. Compression is disabled. Binary messages,
duplicate fields (including escaped aliases), unknown envelope fields, malformed
JSON, noncanonical IDs and oversized messages are rejected. Incoming command JSON nesting is capped
at128. Application data in server broadcasts/results preserves the foundation
valid-JSON contract; transport metadata scanning does not impose that depth or
duplicate-key restriction on opaque application data. Client command IDs are decimal strings starting at1, incrementing exactly
by1 per connection, with maximum9007199254740991. A new connection starts at1;
these IDs provide no cross-connection idempotency. Structurally valid rejections
consume their command ID.

```json
{"type":"stream.ready","version":1,"replay":false,"retryMs":3000,"channels":["room.7"]}
{"type":"request","id":"1","action":"chat.send","data":{"roomId":"7","text":"Hello"}}
{"type":"result","id":"1","data":{"messageId":"application-id"}}
{"type":"subscribe","id":"2","channels":["room.8"]}
{"type":"subscribed","id":"2","channels":["room.7","room.8"]}
{"type":"unsubscribe","id":"3","channels":["room.7"]}
{"type":"unsubscribed","id":"3","channels":["room.8"]}
{"type":"error","id":"4","error":{"code":"request_failed","message":"Request outcome is unknown","outcome":"unknown"}}
{"type":"stream.reset","reason":"backend_unavailable"}
```

Broadcasts are `{"type":"broadcast","event":<the foundation Event>}`. Event IDs
are application correlation values, never replay offsets. Data/result may be null.
Action names use the event-name grammar and128-byte bound. Raw subscription lists
contain1..MaxChannelsPerConnection channel names before deduplication; changes are
all-or-nothing, acknowledged, freshly authorized and reference counted. Replies
contain sorted complete membership. Newly added events follow the subscribe ACK;
no removed-channel event follows the unsubscribe ACK. Uncertain remote mutation
fences the shared session and all its connections.

A result says the handler returned valid JSON and its reply was written. It proves
neither durable execution nor receipt by subscribers. Handler ordinary errors,
invalid/oversized output and timeouts may follow committed work: outcome UNKNOWN.
Only explicit ClientError (valid code/message) and ErrUnknownAction promise no-effect
rejection. Action-authorizer ErrForbidden is a safe correlated rejection. Other
authorization failures terminate the connection. Errors/panics never expose raw
causes to clients. ClientError code: `[a-z][a-z0-9_]*`, max64 bytes; message UTF-8,
max256 bytes. Applications returning ClientError must uphold its no-commit promise.

An action runs once on the accepting instance, serially with its policy callbacks.
Different connections run concurrently. No handler is retried after a failed reply.
The application must implement shared transactional idempotency if it wants safe
explicit retries across connections. A database commit followed by Publish has a
failure gap; this release supplies no outbox or atomic state/fanout transaction.

## Limits and cancellation

Typed zero selects defaults; negative values fail. Config uses only the supplied
config.Config, with `BROADCAST_WS_` plus uppercase snake-case field names. Missing
keys select defaults; explicit empty/zero/malformed values fail. Durations parse
with time.ParseDuration. Callbacks, handler, TLS trust and Origin policy are typed.

| Settings | Defaults |
|---|---|
| Reauthorization / recheck / callback batch | every_event /30s /5s |
| Heartbeat / pong |15s /5s |
| Write / handshake / message / close |5s /10s /10s /1s |
| Connection lifetime / shutdown |30m /10s |
| Reconnect min / max / retry hint |250ms /30s /3s |
| Event / incoming message / result envelope bytes |65536 each |
| Outbound event count / bytes |64 /1048576 |
| Inbound queued messages / bytes |32 /1048576 |
| Inbound messages per second / burst |20 /40 |
| Connections / per identity |256 /8 |
| Channels per connection / active channels / URL bytes |32 /1024 /8192 |

PongTimeout must not exceed HeartbeatInterval. Inbound bytes must hold a maximum
incoming message; outbound bytes must hold a maximum event. CallbackTimeout bounds
a whole policy batch. MaxResultBytes includes the complete encoded result/error.
A broadcast is bounded by MaxEventBytes+64. Control messages are bounded by
`max(8192,256+203*MaxChannelsPerConnection)`, with overflow validation. One coordinator
constructs at most one control at a time. Count/byte queue overflow terminates the
connection; no incoming commands are silently dropped. One in-flight command sits
outside the bounded inbound queue. Data and peer Ping/unsolicited Pong work use a
token bucket, while one expected liveness pong and protocol close remain possible.

Terminal state and due revocation precede work; commands and broadcasts alternate
fairly. Revocation delay during a handler depends on honoring MessageTimeout.
Reader, coordinator, heartbeat, SDK workers, cancellation hooks and force-close
timers are owned and joined before handler return. An uncooperative callback can
outlive a Close budget; dependencies remain retained until it actually finishes.
Limits bound each gateway process, not an entire fleet.

## Recovery and clients

Backend gaps discard queued broadcasts and fence the generation. Admission returns
503 while recovery establishes and reconciles a new acknowledged session. Reset/end
controls and close frames are best effort. A forced write interruption can prevent
the final control/close from reaching a peer. Clients refetch authoritative state
on ready/reset, reconnect with capped equal jitter, and never replay publications
or actions.

| Condition | Close code |
|---|---:|
| Credential loss / subject change |4401 |
| Terminal channel revocation |4403 |
| Backend gap / lifetime rotation |1012 |
| Slow consumer / transient policy failure |1013 |
| Shutdown |1001 |
| Invalid protocol/sequence / rate abuse |1008 |
| Binary |1003 |
| Invalid UTF-8/JSON |1007 |
| Oversized incoming message |1009 |
| Handler panic / internal failure |1011 |

4401/4403 are private application codes.1006 may be observed after network loss,
but is never sent. The raw socket enforces CloseTimeout because the SDK has longer
internal close-handshake timeouts.

The isolated browser wrappers expose ready/subscribe/unsubscribe/request/close and
channels(). The latter returns only acknowledged membership for the current ready
connection: it clears on reset/disconnect/close, then repopulates after fresh
stream.ready. Desired reconnect intent is retained separately. Commands submitted
reentrantly from request data serialization are rejected locally. They bound pending
commands to32, messages to65536 bytes and outbound
bufferedAmount to1048576 bytes. A sent request defaults to a30s deadline; timeout
closes the connection and returns OutcomeUnknown. Offline/before-ready requests
are rejected locally. Desired membership is separate from acknowledged membership;
unknown changes reconcile through a fresh authenticated connection. Old-generation
callbacks/results cannot settle a new request. Each retry gets a fresh bearer ticket.
Native browser internal receive buffering is outside library control; return event
callbacks promptly and use coalesced state invalidation rather than retained history.

See [the runnable authenticated examples](../examples/authenticated/README.md),
[transport selection](transports.md), and [release prerequisites](release.md).
