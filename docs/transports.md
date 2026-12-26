# Choosing and owning broadcasting transports

| Application need | Use |
|---|---|
| Publish from a worker, record tests, directly subscribe | Foundation plus selected Publisher/Fanout |
| Server-to-browser invalidation with ordinary HTTP app actions | Optional SSE |
| Bidirectional actions/results and changing subscriptions | Optional native WebSockets |
| Different client capabilities in one application | SSE and WebSockets sharing one Publisher/Fanout |

Neither adapter automatically falls back to another transport or memory. Memory
is single-process; Redis, Valkey and Core NATS provide shared exact-topic delivery.
All adapters/workers use the same validated Event and namespace. No second event
bus translates or republishes between SSE and WebSockets. Backend acceptance is
not browser receipt, durable execution, or exactly-once processing.

The optional plugin accepts Service, Lifetime, SSE, WebSocket, Path/Middleware
(for SSE) and WebSocketPath/WebSocketMiddleware. Defaults are `/broadcast/events`
and `/broadcast/ws`; enabling both with conflicting paths fails. It binds one
validating Service/Publisher plus distinct `*sse.Gateway` / `*websocket.Gateway`
instances. A service-only plugin needs no transport; either or both require a
Fanout and explicit lifetime. A failed second startup closes/joins the first;
shutdown signals both before joining under one total budget. Fanout remains borrowed.

```go
options := broadcastplugin.Options{
    Service: broadcast.Options{Publisher: fanout},
    Lifetime: lifetime,
    SSE: &sseOptions,             // omit for WebSocket-only
    WebSocket: &socketOptions,   // omit for SSE-only
}
```

Pass that same lifetime to web.Server.Run. For caller-owned servers cancel lifetime,
close/join gateways, drain tracked handlers/callbacks, then release application and
backend stores. A timed-out callback is still running and still owns dependencies.
HTTP Shutdown alone cannot stop hijacked WebSockets.

Shared authoritative credentials, action/channel ACLs, application records and
browser ticket redemption allow a load balancer to route each new connection to
any instance without affinity. Existing sockets stay on their accepting instance;
in-flight actions do not migrate on failure. Refetch state on reconnect and report
unknown outcomes. Fleet-wide quotas and cross-connection idempotency are application
responsibilities, beyond per-process connection/queue/rate limits.

Independent commands are in the [authenticated examples](../examples/authenticated/README.md)
and standalone memory [SSE](../../hypercube-broadcast-memory/examples/sse) /
[WebSocket](../../hypercube-broadcast-memory/examples/websocket) demos.
