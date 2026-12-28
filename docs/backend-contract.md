# Backend contract

The foundation can publish, record, and subscribe without a framework application
or HTTP transport. Service completes and validates an Event, then calls its
injected Publisher once. Drivers also accept completed events directly. No driver
provides durable history, retries an uncertain publication, deduplicates IDs, or
acknowledges application execution or subscriber receipt.

## Common rules

New snapshots typed options without I/O. Namespace is required and becomes part
of the versioned exact physical topic. It isolates deployments; application
authorization remains separate. Application code explicitly supplies typed options. Drivers never select a backend,
infer TLS trust, or read named configuration or environment settings.

Publish checks cancellation before submission and bounds the complete operation,
including the serialized publishing gate. Each call attempts one publication.
After a connection failure a later independent call may establish a fresh owner.
No old publication is resubmitted. A successful observed response/barrier wins
racing publication cancellation. Failed acquisition never means submission began.
Native transport interruption after the write boundary is uncertain unless a
definitive operation rejection was observed. Errors use fixed printable text and
retain diagnostic identity through errors.Is/As; unwrapped causes need redaction.

Open retains its original context as session lifetime. A separate driver budget
bounds establishment; it never limits idle lifetime. Subscribe and Unsubscribe
validate the complete batch before mutation, deduplicate exact names, and wait for
acknowledgments. Empty/idempotent changes need no wire command. A canceled,
failed, or ambiguous change terminates the session, including partially
acknowledged changes. Removal discards that channel's queued events before it is
acknowledged locally. Receive has one consumer; canceling its call leaves the
session usable. Lifetime cancellation, malformed ingress, topic/envelope mismatch,
SDK drops, connection failure and overflow permanently invalidate the session.
Terminal errors take priority over stale queued data.

BufferEvents and BufferBytes apply across all channels of a session. Byte charges
include the complete canonical event envelope. Network guards cap advertised
lengths before native parsing allocates a payload, including when no body follows.
Fixed socket/read-ahead/control metadata buffers are separately bounded. Temporary
decode/canonicalization work is limited by MaxEventBytes. Every delivered event
owns its mutable Data; consumers cannot mutate another consumer's event.

## Driver guarantees

| Driver | Submission acknowledgment | Subscription ownership | Recovery policy |
|---|---|---|---|
| Memory | Local admission to matching bounded queues | One isolated in-process registry per instance | No shared process state or recovery |
| Redis, go-redis/v9 v9.21.0 | PUBLISH integer, including zero subscribers | Independent ordinary PubSub connection with one low-level Receive demultiplexer; exact per-topic ACKs | MaxRetries=-1; one physical connection per owner; replacement dial fails closed |
| Valkey, valkey-go v1.0.77 | PUBLISH integer, including zero subscribers | Independent dedicated client/connection with PubSub message/ack hooks | Single-node mode, retries/cache/topology recovery disabled; prepared transport handoffs only |
| Core NATS, nats.go v1.56.0 | PUB followed by a real flush PONG, with prior errors latched synchronously | Independent connection, exact subjects without queue groups, one shared native channel and receiver | AllowReconnect=false, RetryOnFailedConnect=false, ReconnectBufSize=-1; no drain |

Redis uses ordinary PUBLISH/SUBSCRIBE, without patterns, sharded Pub/Sub or Streams.
Redis database selection does not isolate ordinary Pub/Sub. Valkey uses the same
ordinary semantics and dedicated hooks, without high-level auto-restoring Receive.
Their physical dial/TLS preparation executes under tracked operations before SDK
construction, preventing SDK pool workers from borrowing dial/TLS callbacks after
an apparent join. Native SDK options are deliberately normalized; see each driver
README for every owned field and rejected incompatible option.

NATS's native flusher is independent of the public caller. The driver observes
write failures and protocol errors before a later PONG can conceal them; LastError
or delayed optional error callbacks cannot establish a rejection-safe barrier.
Ingress reserves count and wire-body bytes before the SDK retains MSG/HMSG data.
The receiver transfers that same reservation to canonical queue storage, without
adding a second per-subject or native-layer allowance. Removal uses its flush
barrier and the sole receiver to reclaim SDK-discarded in-flight reservations.
Optional native notifications are bounded/coalesced observers; they cannot delay
mandatory internal failure handling. They may be suppressed during cleanup.

## Ingress and TLS

Redis/Valkey guards operate above verified TLS and support the pinned SDK's bounded
RESP framing. Fixed metadata caps are4096-byte lines/bulks,16KiB aggregate control
bytes,64 elements per container,256 values per frame and eight nested containers.
Redis uses RESP2; Valkey also supports RESP3 maps and push frames. NATS caps protocol
lines at4096 bytes, HMSG metadata at4096 bytes and subjects at512 bytes. Every
payload is bounded by MaxEventBytes before native allocation. INFO discovery
history is bounded per NATS owner. A huge declared frame fails without waiting for
its body.

NATS supports both TLS-first and INFO-then-TLS. Verification finishes before
SkipTLSHandshake is used. Plaintext pre-TLS discovery endpoints are excluded;
subsequent authenticated INFO discovery remains available. Setting TLS options
requires TLS, including callback-provided roots/certificates. InsecureSkipVerify is
rejected by all network drivers. Hostname, custom-root and mTLS failure tests run
against owned fixtures.

Mutable TLS/endpoint/native collections are copied. Parsed certificate Leaf,
opaque private keys, session caches, callbacks and opaque context-capable custom
dialers remain borrowed immutable/concurrency-safe dependencies. Resolver policy
fields are reconstructed without copying internal locks; Dial stays borrowed.
Unsupported opaque mutable local-address implementations are rejected. Callbacks
must cooperate with contexts/lifecycle; drivers cannot forcibly stop arbitrary
application code.

## Close order and honest timeouts

Cancel application admission/lifetime, close and join gateway/consumer sessions,
then close the injected fanout after its users have stopped. Finally release
stores, credentials and callback dependencies. Close stops admission immediately,
interrupts I/O and joins owned operations, receivers, cancellation callbacks and
notification workers. No pending publication is drained on shutdown. A timeout
keeps resources and dependencies retained; repeated Close continues the same join.
New Publish/Open calls fail closed while an earlier timed-out Close is joining.
An application callback that ignores cancellation can keep cleanup incomplete.

## Acceptance matrix

`broadcasttest.RunFanout` runs in all four drivers. Factories use default limits
and isolated namespaces. Real-service test endpoints must fail when unavailable,
never silently skip. Every wait has a finite context; ordering tests use protocol
or channel barriers rather than synchronization sleeps.

| Case | Shared proof / backend-specific proof |
|---|---|
| Cancellation before submission | Shared canceled Open/Publish checks; no canceled event observed by healthy subscriber |
| Cancellation while waiting for gate | TestPublicationGateWaitIsCancellable in all four drivers; network dial count remains zero |
| Interrupted submission and no replay | Redis/Valkey blocked-publication and no-retry fixtures; NATS canceled-PUB/no-reconnect-buffer fixtures |
| Observed successful response races cancellation | Redis/Valkey TestObservedPublishSuccessWinsCancellation; NATS TestNATSObservedPongWinsCancellation |
| Mutable constructor input | Driver snapshot tests cover native endpoint/TLS/local bind/resolver storage; memory retains value options |
| Stalled change/partial ACK | Redis/Valkey TestChangesWaitForEveryAcknowledgment; NATS TestNATSSubscriptionBarrier; shared canceled-change invalidation |
| Close timeout and active admission | Memory stalled-owner test; Redis/Valkey/NATS uncooperative dialer tests and NATS observer/ingress joins |
| Exact count capacity and reuse | Shared count_capacity_and_release and count_overflow_is_terminal |
| Exact byte capacity and reuse | Memory TestMemoryByteBoundary; network TestQueueExactByteBoundaryAndRelease; shared aggregate byte overflow |
| Receive cancellation and data isolation | Shared receive_cancellation_is_local, payload_ownership and lifetime_cancellation_discards_queue |
| Native ingress faults and definitive rejection | Per-driver RESP/NATS/TLS fixtures; permission-before-PONG test and safely preserved native causes |
| Shared backend visibility and isolation | Real-service cross-instance/namespace tests for Redis, Valkey and NATS; memory instance-isolation tests |

Fixture tests deliberately control protocol failure modes; service-backed tests
separately exercise actual pinned servers. These tests prove ephemeral fanout
semantics and local ownership, without claiming durable delivery or browser
acceptance. HTTP adapters have their own later acceptance gates.
