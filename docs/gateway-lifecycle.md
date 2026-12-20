# Shared gateway lifecycle and recovery

The private engine borrows its Fanout. New validates and snapshots options without
I/O, workers or callbacks. Start launches a supervisor and returns before backend
availability; starting/reconnecting engines reject admission after finite policy
checks. A canceled Start acquires nothing. After a successful Start the engine is
single-use. Closing before Start permanently closes it.

One registry owner serializes backend mutations. Its commands capture the session
generation before queueing, and backend waits occur outside locks. A supervisor
opens a real session even with zero channels, restores the still-current desired
references through that registry owner, and checks generation again before
publishing connected health. Desired references are re-read after acknowledgments;
abandoned topics cannot become ready through an obsolete snapshot.

Receive failure, malformed/oversize events, failed mutations, SDK drops and session
interruption invalidate the current generation. Under bounded state locks the
engine rejects admission, advances generation, clears affected queues and sets a
reserved terminal reset category. Cancellation and transport hooks run after locks
are released. A full data queue cannot hide termination. The receiver invokes no
identity/authorization/application callback and performs no network write.

Affected clients are logically detached immediately, so old permissions and queued
events are not restored. Consequently restoration commonly has no desired topics;
it still opens a real acknowledged backend session. Returning clients must make new
authenticated admissions. The engine provides no replay, deduplication or automatic
publication/application-command retry. A later transport may attempt a best-effort
reset control before closing; applications refetch state after gaps.

The supervisor joins the old receiver and session cleanup before replacing it.
Retry attempt n starts at1, caps exponential delay without integer overflow, and
uses equal jitter from half that cap through the cap. Scheduled health includes n
and UTC NextRetry. A successful restoration resets attempt to0 and clears NextRetry;
an Open that has not completed restoration does not reset backoff. Retry timers
have a single owner and are stopped on cancellation. Tests inject a manual clock
and bounded randomness rather than waiting through real backoff delays.

Health returns an immediately readable immutable snapshot. Optional OnHealth
notifications run serially outside state locks, with a lifetime-derived callback
budget and one coalesced pending snapshot. Slow observers can miss intermediate
states; they cannot block state updates or create an unbounded callback queue.
Observer panics are recovered. An observer that ignores cancellation remains owned
and can keep Close incomplete.

Client.SetInterrupt installs at most one nonnil transport interruption hook. The
runtime invokes it once outside locks, including when termination raced installation.
Hooks should interrupt transport I/O promptly; they must not synchronously join their
own client. Existing cleanup joins an in-progress hook. Installation after joined
cleanup invokes the hook synchronously in the installing caller, without starting
background work. Hook panics cannot panic the engine.

Close stops admission, clears clients, cancels retry/session lifetimes, interrupts
transports and joins registry, supervisor, receiver, policy, health and hook owners.
Its budget is the smaller of the caller deadline and ShutdownTimeout. If a borrowed
operation or callback ignores cancellation, Close reports the context timeout and
retains unfinished resources. Repeated Close joins the same work. Channel references
are removed promptly, while global/per-identity work slots remain reserved until
client cleanup finishes; uncooperative callbacks cannot bypass capacity bounds.

Cleanup uses bounded session Close attempts and retains the owner until an actual
join succeeds. There is no detached timeout worker and no forced release of
callback dependencies. Stop application admission/lifetime first, join gateways
and transport handlers, then close the injected Fanout and application stores.

Registry waiting starts its OperationTimeout budget before queueing and observes
both client and captured-session lifetimes. Canceling a queued caller does not
pretend to join an already executing mutation; that actor remains owned. Prior
terminal/backend causes survive the context cancellation used to interrupt waits.
Logical detach also queues one coalesced registry reconciliation immediately,
independent of transport hooks and policy joins. Physical topic capacity is freed
only after its unsubscribe acknowledgment; work-slot capacity stays reserved until
client cleanup actually joins. A failed reconciliation fences that session.
