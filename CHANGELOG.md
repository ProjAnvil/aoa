# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [v0.3.0] - 2026-12-06

Minor release. It opens the control plane for host agents that embed AOA,
such as a scheduled-task agent in another product.

### Added

- Public packages under `pkg/`: `aoa`, `store`, `runtime`, `agent`, `memory`,
  `permission`, and `telemetry`. A host module can import them directly.
  The HTTP, ingress, RPC, and MCP adapters stay in `internal/`.
- Timer management API in `pkg/store`: `ListTimers`, `GetTimer`,
  `CancelTimer`, and `UpdateTimer`. A host UI or another agent can list,
  reschedule, and cancel durable timers.
- `name`, `created_at`, and `last_fired_at` columns on `timers`. An automatic
  migration upgrades older databases. `DueTimers` skips cancelled rows.
  `MarkTimerFired` records the last fire time. `Prune` removes cancelled rows.
- `store.FromDB(db)` shares one SQLite file with a host database. `Close` on
  such a Store leaves the host connection open.
- `agent.Scope.ExtraSystemPrompt` appends host instructions after the default
  run contract. `agent.Scope.Middleware` replaces the default HITL stack.
  `agent.Scope.AgentOptions` appends native langchain agent options.
- `runtime.DispatcherConfig.Deliver` sends outbox messages to a host-owned
  sink. A failed delivery keeps the row pending for the next tick.
- Embedding guides in both README files. The guides state the lease rule:
  run the inbox, scheduler, and dispatcher loops once per deployment.

### Changed

- Move seven core packages from `internal/` to `pkg/`. All imports and
  documentation references follow the new paths.
- Keep the five primitive tools mandatory. Host tools stay additive through
  `ExtraTools`.

### Verification

- `make check`: tidy, fmt, vet, `-race`, and 93.0% coverage pass.
- `make fuzz`: `FuzzCloudEventsDecoder` pass.
- New unit tests cover timer management, schema migration, `FromDB`,
  host prompt and middleware seams, dispatcher injection, and error paths.

### Upgrade notes

- Import paths change from `github.com/projanvil/aoa/internal/<pkg>` to
  `github.com/projanvil/aoa/pkg/<pkg>` for the seven public packages.
- No environment variable changes. No schema data loss.

## [v0.2.0] - 2026-12-06

### Added

- MCP tool loading through `AOA_MCP_CONFIG` or `AOA_MCP_CONFIG_PATH`.
  Tools pass through the AOA classifier and HITL middleware.
- ConnectRPC `aoa.v1.Control` service with `Enqueue` and `Approve`.
  The service supports Connect, gRPC, and gRPC-Web on the existing HTTP port.
- Optional bearer-token authentication for RPC through `AOA_RPC_TOKEN`.
- Proto generation through `make proto`.

### Changed

- Pin `github.com/projanvil/langchain-golang` to `v0.15.0`.
- Pin `github.com/projanvil/langchain-golang/langgraph/checkpoint/sqlite` to
  `v0.3.9`.
- Remove both local `replace` directives from `go.mod`.
- Remove the `langchain_golang` bind mounts from the compose examples.

### Security

- External MCP tools stay behind the AOA permission classifier.
- Deferred MCP tools use the existing HITL middleware.
- Approval decisions remain restricted to `Approve` and `/approvals`.

### Verification

- `make check`: tidy, fmt, vet, `-race`, and 93.0% coverage pass.
- `make fuzz`: `FuzzCloudEventsDecoder` pass.
- Eight of eight compose files pass `docker compose config`.
- English-only scan passes for code, comments, and test assertions.

## [v0.1.1] - 2026-11-27

Patch release. It fixes the packaging defect in v0.1.0 and raises the test gate.

### Fixed

- Restore `internal/memory/` in the published source. The `.gitignore` rule
  `memory/` matched a directory named `memory` at any depth. It also matched
  `internal/memory/`, so the initial commit skipped the whole package. The
  v0.1.0 tag and its source archives contain no `internal/memory/` files.
  `cmd/aoad` and `internal/agent` import that package, so a build from the
  v0.1.0 tag fails.
- Change the rule to `/memory/`. It now ignores only the runtime memory
  directory at the repository root.

### Changed

- Raise the coverage gate from 65% to 90%.
- Add dense unit test suites across all eleven packages.
- Make `run(ctx)`, `dispatch(...)`, `outboxHandler()`, and the NATS / Kafka
  listeners injectable for tests.
- Add `miniredis/v2` as a test-only dependency.
- Update both README files to report 94.7% coverage.

### Verification

- `make check`: tidy, fmt, vet, `-race`, and coverage gate PASS.
- Total statement coverage: 94.7% (threshold 90%).
- `make fuzz`: PASS.
- All eight compose files pass `docker compose config`.

### Upgrade notes

- v0.1.0 source archives are incomplete. Use v0.1.1.
- No API or configuration changes. Environment variable names are unchanged.
- The v0.1.0 tag stays untouched. This release does not rewrite history.

## [v0.1.0] - 2026-11-27

First minor release. Go implementation of the five always-on agent primitives
from [Building always-on agents](https://claude.com/resources/articles/building-always-on-agents),
built on [ProjAnvil/langchain-golang](https://github.com/ProjAnvil/langchain-golang).

### Added

- Durable event inbox with `(source, id)` dedup tombstones, single-active-worker
  lease, lease fence tokens, and transactional `Claim` / `Ack` / `Fail`.
- Durable timers (follow-up and periodic) with a scheduler loop.
- File-based memory: `instructions.md`, `index.md`, `reported.md`,
  `progress/<task>.md`, with path containment and symlink resolution.
- Permission boundary: rules classifier, human-in-the-loop suspension via
  `Options.Resume`, and `SafeProxy` credential injection with HTTPS and a host
  allowlist.
- Rate-limited outbox dispatcher with idempotency keys and a webhook sink.
- Cloud-native ingress adapters for CloudEvents / Knative Eventing, Dapr
  pub/sub, raw webhooks, Kubernetes AdmissionReview, NATS JetStream, Kafka,
  and Watermill (Redis Streams). Adapter, Strategy, Factory, Chain of
  Responsibility, Decorator, and Responder patterns.
- Structured JSON logging with W3C `traceparent` correlation, payload
  redaction, `/metrics`, `/healthz`, `/readyz`, access logs, and panic recovery.
- HMAC request signatures bound to method, path, timestamp, and body;
  single-transaction approval resolution; reserved approval kind on external
  event sources.
- Eight OrbStack compose groups under `examples/`, including an Ollama
  `hello world` and a `prebuilt.CreateReactAgent` `hello world`.
- Test suite: unit, race, coverage gate (65%), and CloudEvents decoder fuzzing.
- MIT license and bilingual README.

### Security

- Reject external `approval` events and injected resume values.
- Bind signatures to method/path/timestamp and enforce a 300-second window.
- Force HTTPS, reject credentials in URLs, disable redirects, and cap
  response bodies in `SafeProxy`.
- Keep failure text in `last_error` instead of appending it to model prompts.

### Verification

- `make check`: tidy, fmt, vet, `-race`, and coverage gate pass.
- Total statement coverage: 65.7%.
- `make fuzz`: 586,431 executions, PASS.
- All eight compose files pass `docker compose config`.
- Both Ollama and LangGraph hello-world examples print `Hello, world!` on
  OrbStack; seven event examples produce an outbox delivery.

### Known Issues

- The v0.1.0 tag and its source archives omit `internal/memory/`. Builds from
  that tag fail. Use v0.1.1.

[Unreleased]: https://github.com/ProjAnvil/aoa/compare/v0.2.0...HEAD
[v0.2.0]: https://github.com/ProjAnvil/aoa/compare/v0.1.1...v0.2.0
[v0.1.1]: https://github.com/ProjAnvil/aoa/compare/v0.1.0...v0.1.1
[v0.1.0]: https://github.com/ProjAnvil/aoa/releases/tag/v0.1.0
