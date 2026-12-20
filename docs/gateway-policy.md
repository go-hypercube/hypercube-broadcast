# Shared gateway policy

Optional transports share the trusted types in public package `stream` and the
private runtime in `internal/gateway`. The runtime owns identity, exact membership,
bounded queues and session generations. Adapters own their wire protocol, framing
and network writes. Foundation publication and direct Fanout use need neither.

Every channel requires explicit authentication and authorization. `Identity.Subject`
comes from the application Authenticate callback and must be nonempty. Query fields,
channel names, namespaces and client commands cannot replace it. `Identity.Value`
is an immutable application snapshot; it is never serialized by the runtime.
Authentication callbacks must reload authoritative session/token and account state,
and authorization callbacks must load current grants when called. A copied
principal does not prove that a session or permission is still valid.

Admission checks origin, authenticates and authorizes the entire initial set before
the registry can subscribe. Global capacity includes pending callback work;
per-subject capacity includes authenticated pending admissions. Shared subscriptions
reduce physical backend work and confer no authorization. Every dynamic addition
is authorized against fresh application state, including a topic another client
already shares. Denial/capacity before mutation preserves membership. A failed or
ambiguous remote mutation invalidates the shared session and all affected clients.

Callbacks run outside registry/state locks. Each connection coordinator serializes
policy and application work. Policy methods also enforce a connection-local gate;
different clients run concurrently. One CallbackTimeout budget bounds the complete
policy batch, including gate acquisition, authentication and every channel check.
It is never refreshed for each channel. Context cancellation and callback panics
become sanitized failures with retained error causes. Transport errors/control
frames must use fixed categories instead of printing diagnostic errors.

`on_connect` checks broadcast permissions at admission. `periodic` additionally
reloads identity and authorizes every current channel when RecheckInterval is due,
including idle connections. `every_event` also reloads identity and authorizes the
event's channel immediately before every transport write. A due all-channel batch
still runs when an event arrives, followed by that event's authorization. Queued
events receive individual checks; a previous successful check cannot authorize a
later queued event. A refresh must keep the same Subject and replaces Value with
the fresh snapshot. It does not extend connection lifetime.

`Client.Check(ctx, nil)` handles idle due checks. `AuthenticateCommand` always
reloads identity in every mode; action or channel authorization follows separately.
Adapters must give termination and due policy checks priority over queued data.
The shared receiver never invokes identity/authorization/application callbacks or
performs network writes. It validates complete events and admits immutable encodings
to nonblocking bounded client queues. Each public event receives owned Data.

A broadcast recheck denial, subject change, panic, timeout or operational failure
terminates the connection and clears queued data. Explicit authorization denial
for a dynamic addition preserves existing membership; operational failures in
that command policy terminate the client. Application callbacks execute synchronously in
tracked owners. They must honor their contexts: Go cannot safely kill arbitrary
application code. A callback that ignores cancellation keeps client and engine
cleanup incomplete. A timed-out Close retains dependencies and repeated Close
continues joining. Release application stores and callback dependencies only after
successful engine cleanup; close the borrowed Fanout after its gateway users join.

The original request context and engine lifetime own admitted clients. An admission
timeout bounds handshake work only. Finite HEAD probes create no persistent client,
subscription or channel reference, and probe success grants no reservation for a
later connection. Proxy origin/CORS policy is an explicit application decision;
the default compares actual Host/TLS and ignores untrusted forwarded headers.

Operational failure takes precedence over retained diagnostic causes. A callback
panic or timeout remains unavailable/HTTP503 even when its cause unwraps to
unauthenticated, forbidden or an input error. Causes remain available through
errors.Is/As; they cannot turn an operational failure into an authoritative denial.
Only a definitive dynamic-addition denial preserves the existing connection.
