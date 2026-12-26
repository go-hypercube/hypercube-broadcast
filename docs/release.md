# Coordinated module release prerequisites

The five local repositories are independent Go modules. Their v0.0.0 requirements and relative replacements support this sibling
development workspace. They are not published versions and must not be presented
as consumer installation instructions. Publishing/merging/tagging is a separate
authorized release action; local implementation does none of those actions.

1. Make the existing core configuration dependency available at the project's
   chosen published core version, without changing protected core source.
2. Merge/publish the foundation repository first. Replace its core v0.0.0
   requirement with that real version and remove its local core replacement.
   Run tidy, readonly verification and checks without sibling replacements before
   choosing/tagging its first release version.
3. For memory, Redis, Valkey and NATS, replace the foundation v0.0.0 requirement
   with that released foundation version. Resolve the core dependency through the
   published graph, update any explicit core requirement consistently, and remove
   all local replacements. Run each module's complete checks and service suites
   before publishing/tagging its independent release.
4. Verify consumers in a clean directory with normal module resolution using the
   released foundation/selected driver versions. Consumers must not need workspace
   siblings, development branches, a framework application or an HTTP transport.

No release version is invented here. Foundation/memory retain minimum Go1.27.3;
the three new network modules declare Go1.27.5. Execution and five-module CI use
installed/pinned Go1.27.5 per the user instruction, with GOTOOLCHAIN=local. SDK pins
remain go-redis/v9 v9.21.0, valkey-go v1.0.77 and nats.go v1.56.0; the optional WebSocket adapter adds coder/websocket v1.8.16. CI checks out
core/foundation siblings for development, following existing mail/SMS conventions;
foundation changes must be available to dependent driver CI before coordinated
driver merges. After publication, update CI to validate the intended released graph.

Required local checks in every new module are tidy, fmt, lint, make test and
readonly race tests. The workspace service script starts/reuses PostgreSQL, MySQL,
Redis, Valkey, NATS, RabbitMQ, SQS and S3 without replacing unexpected containers.
The aggregate test script retains existing checks and exports explicit test-only
loopback broadcasting endpoints. A configured endpoint failure must fail tests.
Hosted CI execution becomes possible only after the repositories/workflows are
published; local workflow validation does not claim a hosted run.

Before release, inspect production package imports and module graphs separately:
foundation production code must not import concrete drivers or framework
auth/authorization/mail/SMS modules. Driver production code may import its pinned
SDK and foundation/config types, without unrelated application modules. Validate
the protected core, mail, SMS, auth and authorization repository baselines remain
unchanged by this implementation.

The native SSE and WebSocket adapters have separate and mixed acceptance suites.
WebSocket release work adds authenticated native bidirectional requests/results,
acknowledged membership changes, bounded cookie/bearer-ticket browser clients and
either/both plugin support. It adds coder/websocket v1.8.16 without changing backend
pins, protected module APIs, or plugin namespace/version/dependencies. Browser tests
and three-backend two-gateway/separate-worker tests are mandatory before release.
The foundation remains independently usable without an HTTP adapter. Local tests
and signed commits do not authorize deployment, publishing, tags, merges or pushes.
