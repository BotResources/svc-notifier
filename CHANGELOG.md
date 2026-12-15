# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## 1.1.0 - 2026-12-15

Lockstep: image `ghcr.io/botresources/br-svc-notifier:1.1.0` and chart
`oci://ghcr.io/botresources/charts/br-svc-notifier:1.1.0`
(`appVersion: "1.1.0"`). Minor release: a producer can withdraw the
notifications of a source event. `deliver.v1` does not change in any way.

### Upgrade

The withdrawal guarantee holds only when every replica runs 1.1 or later. A
1.0.x replica handles a deliver command without the source-event lock and
without reading `withdrawn_source_events`, so while one runs it can recreate a
withdrawn notification, and nothing withdraws it again.

- **From 1.0.x, use `Recreate`** (the chart default): every 1.0.x replica
  stops before the first 1.1 replica starts. A `RollingUpdate` runs both
  versions side by side.
- **No producer may publish a withdraw before every replica runs 1.1.**
  Upgrade the Notifier first, confirm the rollout, then release the producers
  that withdraw.
- **No rollback to 1.0.x.** 1.1 applies migrations `0005` and `0006`, and a
  1.0.x binary refuses to boot on a database carrying migrations it does not
  know (sqlx checks the applied set at startup). Fix forward with a 1.1.x
  patch.

### Added

- **Withdraw command** on `integration.cmd.notifier.notification.withdraw.v1`
  (stream `INTEGRATION_CMD`, standard `IntegrationCommand` envelope, command
  type `notification.withdraw`, schema version 1, payload
  `WithdrawNotification { source_event_id }`). It deletes every notification
  of that source event, for every recipient, read or unread. Each affected
  recipient's open sessions receive a `NotificationsDeleted` in real time, the
  same event a recipient's own deletion produces; nobody else is told. The
  GraphQL surface is unchanged.
- **A withdrawn source event stays withdrawn.** The withdrawal is recorded in
  the new `withdrawn_source_events` table in the deleting transaction; a
  deliver command for that source event that arrives later (late or replayed)
  creates nothing, announces nothing and is acked. Withdrawing again, or
  withdrawing a source event never delivered, is accepted and announces
  nothing. Any producer may withdraw; there is no ownership check. A
  notification now lives until its recipient deletes it or a producer
  withdraws it; there is no expiry.
- **Deliver and withdraw of one source event are serialized** by a
  transaction-scoped advisory lock keyed on the source event, taken first by
  both paths, so neither order and no number of 1.1 replicas can leave a
  notification behind (`READ COMMITTED` alone cannot: a withdraw does not see
  a concurrent deliver's uncommitted rows). A 1.0.x replica takes no such lock;
  see "Upgrade".
- **A second durable consumer, `svc-notifier-withdraw`**, on the withdraw
  coordinates. The deliver durable `svc-notifier` keeps its name, filter and
  acknowledgement floor, so the upgrade neither loses nor replays a deliver
  command. One intake loop serves both durables without bias and reuses the
  deliver outcome handling for the withdraw command: NAK without a budget on a
  transient storage failure (an outage delays a withdrawal, never loses it),
  dead letter then `term` for a payload the contract does not describe
  (`payload_shape_rejected`), hold for an unreadable envelope. Each durable
  has its own receive-error budget and transient streak, reset only by a
  frame of the same command, so a healthy deliver durable cannot hide a dead
  or failing withdraw durable.
- **A withdraw frame whose envelope is not `notification.withdraw` version 1**
  is recorded in `dead_letters` with the new stable reason
  `envelope_type_rejected`, then terminated, before anything is deleted. The
  deliver command still does not read its envelope's `command_type` or
  `version`, as in 1.0.
- Per-command metrics, labelled `command_type`:
  `notifier_intake_command_transient_failures_total`,
  `notifier_intake_command_consecutive_transient_failures` (initialised to `0`)
  and `notifier_intake_recv_errors_total`.
- **A realtime listener gap ends the open sessions instead of leaving them
  stale.** The listener reads with `try_recv()` instead of `recv()`, which
  reconnected silently and lost the signals sent meanwhile. Every time `LISTEN`
  becomes active (first connect, reconnect), every local session opened before
  that moment ends on the existing `subscription_lagged` verdict, without
  `lost_events`, and its client re-reads. The GraphQL schema is unchanged.
- Migration `0005_withdrawn_source_events`: the table (forced RLS, one
  `svc_notifier_ingest` policy), `SELECT, INSERT` on it and `DELETE` on
  `notifications` for `svc_notifier_ingest`. Nothing else is granted.
- Migration `0006_dead_letter_command_type`: `dead_letters.command_type`
  (`notification.deliver` / `notification.withdraw`), taken from the
  coordinates the frame was consumed on. Existing rows default to
  `notification.deliver`, the only command a 1.0 replica ever recorded.
- Depends on `br-notifier-contract` 0.6.0 and `br-notifier-publisher` 0.5.0.

### Changed

- The intake's dead-letter log lines say "permanently invalid command"
  instead of "permanently invalid deliver command", and every intake log line
  on a failure carries `command_type`. The markers operators grep for
  ("recorded as a dead letter and terminated", "already on the ledger",
  "dead-letter ledger unavailable", "storage write failing, commands held for
  redelivery") are unchanged.
- The HELP text of `notifier_intake_dead_letters_total` and
  `notifier_intake_transient_failures_total` names both commands. No existing
  metric is renamed or gains a label: `notifier_intake_transient_failures_total`
  counts both commands, and `notifier_intake_consecutive_transient_failures`
  now reports the worse of the two commands' streaks instead of one streak
  that either command's completed write reset.
- Chart: `NOTES.txt` names the two current command subjects instead of the
  pre-v1 deliver subject. The `values.yaml` comments on the rollout strategy
  and on the ingest role's grants are corrected. Templates and values are
  otherwise unchanged.

## 1.0.8 - 2026-12-09

Lockstep: image `ghcr.io/botresources/br-svc-notifier:1.0.8` and chart
`oci://ghcr.io/botresources/charts/br-svc-notifier:1.0.8`
(`appVersion: "1.0.8"`). Dependency-only patch, no wire or behaviour change.

### Changed

- The br-rust-common pins move from the unified tag `v1.3.0` to the per-crate
  tags `{crate}/v{version}`: br-core-auth 0.1.0, br-core-events 0.1.0,
  br-core-integration 0.1.0, br-util-axum-auth 0.1.0, br-util-axum-readiness
  0.1.0, br-util-graphql 0.1.0, br-util-nats-fabric 0.1.0,
  br-util-observability 0.1.0, br-util-postgres 0.1.1. `br-test-harness` moves
  from `v1.2.0` to `br-test-harness/v0.2.0`. All pins move together, so Cargo
  resolves one copy of each shared type.
- `br-notifier-contract` 0.5.0 and `br-notifier-publisher` 0.4.0 follow.

### Security

- serde_json 1.0.149 -> **1.0.157** (RUSTSEC-2026-0649, -0650, -0659) and url
  2.5.8 -> **2.5.9** (RUSTSEC-2026-0592). Lockfile only.
- RUSTSEC-2026-0620 (curve25519-dalek 4.1.3, AVX-512 backend) is ignored in
  `deny.toml` and the cargo-audit job: that backend needs a nightly compiler
  on 4.x and the build is stable, so it is never compiled. The fix 5.1.0 is
  out of reach of `ed25519-dalek` 2 (path: async-nats, nkeys).

## 1.0.7 - 2026-09-28

Security release. Lockstep: image `ghcr.io/botresources/br-svc-notifier:1.0.7`
and chart `oci://ghcr.io/botresources/charts/br-svc-notifier:1.0.7`
(`appVersion: "1.0.7"`). Services-registry patch 1.0.7 (security, no contract
change). The image differs from 1.0.6 only by the lockfile. The chart is
republished at 1.0.7 with unchanged templates and values (only `version` and
`appVersion` in `Chart.yaml` move, lockstep).

### Security

- event-listener 5.4.1 → **5.4.2** (RUSTSEC-2026-0221, unsound: `!Send` tags
  can cross thread boundaries via `StackSlot`; path `sqlx-core →
  event-listener`).
- rand 0.8.5 → **0.8.8** (RUSTSEC-2026-0097, unsound with a custom logger;
  paths `async-nats → nkeys / nuid / tokio-websockets`, `sqlx-postgres`). The
  `RUSTSEC-2026-0097` ignore leaves the `cargo audit` job in `ci.yml` and
  `deny.toml`.
- chacha20 0.10.0 → **0.10.2** and spin 0.9.8 → **0.9.9** (both yanked; paths
  `async-nats → rand 0.10 → chacha20`, `async-graphql → multer → spin`).
- anyhow 1.0.102 → **1.0.104** (RUSTSEC-2026-0190, unsound). Lockfile-only: no
  crate of the build graph links it (`cargo tree -i anyhow -e normal` prints
  nothing); bumped for a clean audit.
- Lockfile only (`cargo update -p event-listener -p rand@0.8.5 -p chacha20
  -p spin -p anyhow`): no manifest range change and no source change.
- Not changed, documented in `deny.toml` (checked 2026-09-28):
  - scc 2.4.0 (RUSTSEC-2026-0205, unsound) stays: dev-only through
    `serial_test` 3.4.0 (`cargo tree -i scc -e normal` prints nothing), so it
    is not in the release binary.
  - rsa 0.9.10 (RUSTSEC-2023-0071) stays ignored: lockfile-only through
    `sqlx-macros-core → sqlx-mysql` (the mysql backend is not enabled), and
    no fixed rsa exists. The `deny.toml` entry now names the correct path and
    carries a dated re-check.
- Not in this release (deferred): the SIGTERM / SSE shutdown fix, the
  plain-text 401 body, configuration keys.

## 1.0.6 - 2026-09-28

Lockstep release: image `ghcr.io/botresources/br-svc-notifier:1.0.6` and
chart `oci://ghcr.io/botresources/charts/br-svc-notifier:1.0.6`
(`appVersion: "1.0.6"`). Services-registry patch 1.0.6 (maintenance, no
contract change). The image differs from 1.0.5 only by the lockfile.

### Security

- rustls 0.23.38 → **0.23.45** (RUSTSEC-2026-0285: TLS 1.3 handshake
  messages accepted across encryption-level boundaries; patched `>= 0.23.45`),
  with rustls-webpki 0.103.13 → **0.103.15** (rustls 0.23.45 requires
  `^0.103.14`). Lockfile only (`cargo update -p rustls-webpki -p rustls`): no
  manifest range and no source change.

### Changed

- Chart: `service.labels` defaults to
  `{graphql-federation/component: subgraph}`, the subgraph-discovery label of
  the BR gateway composer (br-graphql-gateway `crates/composer/src/k8s.rs`:
  it lists the Services with this label in its namespace and names each
  subgraph after its Service). The chart's own Service now joins the
  supergraph as the subgraph `<fullname>` (`notifier` with
  `fullnameOverride: notifier`). Until now `dp-botresources.ai` rendered a
  second, labelled Service (`notifier-subgraph`) from a wrapper template —
  topology in the deploy repo. That template is deleted in the same dp commit
  that lets 1.0.6 in (one labelled Service at all times). To drop the label,
  set `service.labels: {graphql-federation/component: null}` (Helm merges
  maps). Default render vs 1.0.5: the Service gains the label; the
  `helm.sh/chart` and `app.kubernetes.io/version` labels read 1.0.6; the pod
  image tag reads 1.0.6.
- CD publishes a chart-only release (workspace principle 31: the chart
  version is free, a topology fix is a chart release, never a service
  release). On a push to `main` that makes no service release, the new
  `detect-chart` job reads `charts/br-svc-notifier/Chart.yaml`; when its
  `version` is absent from `oci://ghcr.io/botresources/charts` and differs
  from the Cargo version, `publish-chart` packages and pushes the chart as
  committed — no image build, no `svc-notifier/v*` tag, no GitHub Release,
  no Services-registry step. It refuses when `CHANGELOG.md` has no
  `## Chart x.y.z` heading, or when `appVersion` names an image that is not
  published. Chart-only headings are `## Chart x.y.z`, never `## x.y.z`, so
  the service release detector and `scripts/lib/validate.sh` never read them
  as a service release. A service release (this one included) skips
  `detect-chart`: `scripts/publish.sh` pushes the chart at the service
  version, once.
- The service release path refuses to push a chart version twice. A new
  first step of the `publish` job (before any registry call, build or push,
  for every trigger) and `scripts/publish.sh` (before the build and again
  just before `helm push`) refuse when the chart at the service version is
  already published (an OCI tag is mutable: a second push would replace a
  chart that environments pin), and the `publish` job refuses a `Chart.yaml`
  version that differs from the service version and is not published (it
  would never ship as written). A re-run for an image that is already
  published stays a no-op, as before. Registry probe:
  `scripts/oci-tag-status.sh` (present / absent; any other answer fails).
- CI: the Postgres wait loop in `ci.yml` no longer names an unused variable
  (shellcheck SC2034 through actionlint).

## 1.0.5 - 2026-09-08

### Changed

- Dependency-only patch, no wire or behaviour change for consumers. The
  br-rust-common workspace pins move `v1.2.0` → **`v1.3.0`** across every
  crate (prod and dev-deps: `br-core-auth`, `br-core-events`,
  `br-core-integration`, `br-util-axum-auth`, `br-util-axum-readiness`,
  `br-util-graphql`, `br-util-nats-fabric`, `br-util-observability`,
  `br-util-postgres`), and the `br-test-harness` dev-dependency moves
  `v1.1.2` → **`v1.2.0`**. Each git pin keeps the matching `version = "…"`
  next to its tag. The bump is compile-compatible: the intake durable keeps
  binding through `ensure_command_consumer` (unaffected by the
  `verify_*_durable` behaviour change in br-rust-common 1.3.0, which the
  service never calls), and its app-side poison budget + `ack_wait` 30s are
  untouched. The e2e suite tracks the br-e2e-harness 1.2.0 SSE handles:
  `expect_silence` now panics on a *closed* stream rather than folding it into
  silence — the notifier holds its SSE sessions open, so every silence window
  reads as a timeout and the oracle stays honest.
- `charts/br-svc-notifier`: chart `version` and `appVersion` realigned
  `1.0.1` → **`1.0.5`** (release lockstep — the chart had drifted behind the
  crate).

## 1.0.4

### Security

- h2 0.4.13 -> 0.4.16 (RUSTSEC-2026-0258: unbounded queuing of empty DATA frames)
- reqwest dev-dependency aligned on the fleet norm (`default-features = false` + `rustls-tls`), removing h2 from the lock entirely — the release binary never linked it (axum stays http1-only)

### Added

- Services-registry release integration: `scripts/registry-gate.sh` (sealed-and-not-implemented gate at PR time, pre-build and pre-push), `scripts/registry-docs.sh` (SDL + DB schema photographed from the built artifacts and posed on the patch before the image push), `scripts/registry-implement.sh` (image record + advisory implemented-flip probe after publish), with `registry.toml` + `scripts/service-meta.sh` carrying the committed service coordinate. Wired into ci.yml (new required check `registry gate (bumped version sealed in the registry)`) and cd.yml
- src/main.rs : the `schema` argument is answered first, before logging init, so `svc-notifier schema` prints the bare SDL under an empty environment (ships with the next release)

## 1.0.3

Two breaches were declared, this patch fixes both, plus everything the reviews found on the way.

### Fixed

- src/intake.rs : the "retry 5 times then throw away" rule is gone. A temporary failure means retry forever, the queue keeps the command until storage comes back. Impossible content means drop, but only after writing a trace in the new dead_letters audit table, and if the trace itself cannot be written we keep retrying. Also carries the 90 days retention purge and the template validation
- src/intake.rs + src/main.rs : during a storage outage the service stays "ready" and reports through metrics instead of leaving the rotation. The outage is shared by every pod, removing them all would make a partial failure total
- migrations/0002 to 0004 (new) : the dead_letters audit table, write-only for the intake role, keyed by command so a trace can never be swallowed
- src/main.rs : the background tasks are supervised, if one dies the service exits loudly instead of looking healthy
- src/graphql.rs : the recipient is resolved in one single place that prefers the real acting human when impersonating, feeding both the API and the database security. A lagging live stream now gets a clear "re-sync" code instead of being silently truncated
- src/notification.rs : every query filters by recipient on top of the database security, mark-as-read only announces real transitions, and the bulk actions no longer break above ~200 notifications
- src/realtime.rs : live channels clean themselves up when nobody listens
- tests/common/mod.rs : the harness learned to forge impersonated passports, read as the restricted role, prove a session alive before asserting silence, and repair its own grants between runs
- tests/scenarios_impersonation.rs + scenarios_refusal.rs (new) : impersonation across list, badge, stream and bulks, and every refusal path with its audit line
- tests/scenarios_outage.rs + scenarios_intake.rs : outage far beyond the old budget with the subscriber warned after recovery, one audit line per abandoned command, audit table unavailable means retry never drop
- tests/scenarios_authn.rs + realtime + surface : newest-first finally asserted, API surface pinned as a closed world, database security proven alone, retention purge covered
- README.md : intake semantics, retention decision, metrics to alert on, known gaps
- Cargo.toml : 1.0.3

## 1.0.2

### Changed

- Dependency-only patch: `br-rust-common` pins v1.1.0 → **v1.2.0** (picks up the
  NoResponders-recoverable consumer recovery and the supervised
  `PublishedLanguageConsumer::run()`; `WatchHealth` now starts `Degraded` and is
  written only by the supervised loop) and `br-test-harness` v1.1.0 → **v1.1.2**.
  No svc-notifier surface change. Part of the v1.2.0 consumer wave unblocking
  be-botresources#242.

## 1.0.1

A dependency patch: bump the shared library and harness to the unified
`v1.1.0`. The service's wire is unchanged — the NATS subjects, the
`IntegrationCommand` envelope, the GraphQL surface and the `LISTEN/NOTIFY`
realtime path are byte-for-byte identical; the pins are internal to the binary.

### Changed
- **Bump `br-rust-common` `v1.0.2` → `v1.1.0`** (and `br-test-harness` →
  `v1.1.0`), with the matching `version = "1.1.0"` next to each tag. The
  `v1.1.0` delta is additive: it hardens the `br-util-nats-fabric` run-loop with
  automatic recovery from transient consumer errors (rebind + capped backoff; a
  missed consumer heartbeat now retries indefinitely instead of surfacing an
  error, and a non-transient run-loop error is budgeted before it fails loud).
  The intake consumer (`intake::consume`, over the Fabric `CommandConsumer`)
  inherits this directly — a transient missed heartbeat no longer surfaces from
  `recv()`, so it no longer counts against the service's consecutive-recv-error
  budget and no longer risks tearing the intake down, which was the known
  abnormal-termination mode. There is no service code change: the poison budget
  (`max_deliver` 5 + `term()`), the `ack_wait` grace and the consecutive-recv-
  error budget are all unchanged.
- Chart `version`/`appVersion` bumped to 1.0.1 in lockstep with the crate (no
  template change).

### Security
- **`crossbeam-epoch` `0.9.18` → `0.9.20`** (`cargo update`) to clear
  RUSTSEC-2026-0204. Transitive dependency; no source or behavior change.

## 1.0.0

**BREAKING — the external NATS envelope changed.** The deliver command is now
consumed from the fixed `INTEGRATION_CMD` stream at the coordinate
`integration.cmd.notifier.notification.deliver.v1`, carried in the standard
`IntegrationCommand` envelope, replacing the previous bespoke subject/stream.
Producers must publish through `br-notifier-publisher` (or the equivalent Fabric
coordinates); the old wire no longer reaches the service. This break to the
service's public contract is the reason for the major version bump.

### Fixed
- **Fail-loud on a missing `INTEGRATION_CMD` stream now gates readiness.** The
  intake consumer is bound in `main` (`intake::bind`) **before** `/readyz` is set
  ready; on bind failure (e.g. the fixed stream is absent) the process exits
  non-zero and never serves readiness, instead of the previous detached
  log-and-die task that left `/readyz` returning 200 over a dead intake
  (Security Invariant #6). Proven service-level by `s15` (a real svc-notifier
  spawned against a broker missing the stream stays not-ready / exits non-zero).
- **Undecodable commands are terminated, not acked.** A frame whose payload fails
  to decode (invalid JSON, or a contract-rejected unsafe `link`) now resolves to
  `term` (poison handling, Security Invariant #6) instead of `ack` — acking a
  poison message falsely signals successful processing and drops the poison
  signal. Unit-tested in `intake::tests`.
- **Abnormal intake termination after boot now fails loud.** If the intake
  `recv()` loop ends unexpectedly while the service is live — the stream/durable
  vanishing (`Ok(None)`), or `recv()` erroring past a consecutive-error budget —
  the loop logs `tracing::error!`, flips `/readyz` to not-ready, and triggers
  process shutdown for a non-zero exit so K8s reschedules. Previously the spawned
  task simply ended while `/readyz` kept returning 200 over a dead intake (the
  runtime counterpart of the boot-time Security Invariant #6 fix). The intentional
  shutdown path (SIGTERM/ctrl-c) stays silent and exits zero as before.

### Changed
- **`IntakeError::Consumer` / `PublishError::Publish` carry the typed
  `FabricError`** (`#[from]`) instead of a stringified message, preserving the
  error kind across the boundary.
- **The deliver `command_type` derives from the contract.**
  `br-notifier-contract` now exposes `deliver_command_type()`
  (`{aggregate}.{verb}`); `br-notifier-publisher` builds the envelope from it
  (and `DELIVER_VERSION`) so the coordinates and the envelope cannot drift.
- **README corrected to match the code.** The RLS paragraph no longer claims a
  removed `br_util_postgres::set_rls_context` helper setting five `app.*` GUCs —
  both the GraphQL `scoped_tx` and the listener set the single
  `app.current_user_id` GUC inline (the lib removed the helper; the GUC shape is a
  per-project seam). The intake-semantics and Fabric sections describe the
  undecodable → `term` contract and the readiness-gated bind. The Tests section
  records that the malformed-frame / invalid-`link` decisions (`s04`/`s05`) are
  proven by unit tests + the contract's deserialization tests; a live-intake e2e
  of a deliberately-corrupt frame is intentionally not added (it would require a
  raw-publish foot-gun the operator ruled out; a compliant `br-notifier-publisher`
  producer cannot emit such a frame by construction).
- **All NATS access now goes through `br-util-nats-fabric` — no direct `async_nats`
  anywhere in the repo (production or tests).** The intake binds a Fabric
  create-or-bind durable consumer on the deliver coordinates (rendered to
  `integration.cmd.notifier.notification.deliver.v1` on the fixed `INTEGRATION_CMD`
  stream), replacing the hand-rolled `async_nats` connect + `create_consumer_strict`
  + `consumer.messages()` loop. The connection is `Fabric::connect` /
  `connect_with`. The deliver command travels as the standard `IntegrationCommand`
  envelope (its `payload` is the unchanged `DeliverNotification`).
- **`br-rust-common` git pins bumped `v0.11.0` → `v1.0.2`** (and `br-test-harness`
  → `v1.0.2`), with the matching `version = "1.0.2"` next to each tag.
- **`scoped_tx` sets the RLS context inline.** `br_util_postgres::set_rls_context`
  was removed in the v1.0.x lib; the GraphQL read path now sets
  `app.current_user_id` transaction-local from the recipient (Service passports
  are rejected from the recipient surface as before). Behavior is unchanged for
  human recipients.
- **Graceful shutdown.** The intake loop runs under a `tokio::select!` over a
  shutdown watch channel and `drain()`s the consumer on SIGTERM/ctrl-c, leaving
  un-acked frames un-acked (at-least-once preserved). `axum::serve` uses
  `with_graceful_shutdown`.
- **An empty `NATS_URL` is treated as unset** (no intake), matching the k8s
  empty-env idiom.
- Repository is now a three-crate workspace; `br-notifier-contract` moved under
  `crates/`, joined by the new `br-notifier-publisher`.

### Added
- **`br-notifier-publisher`** (0.1.0) — the producer kit: a thin `NotifierPublisher`
  over the Fabric that publishes a typed `DeliverNotification`. The e2e harness
  publishes test commands through it (never raw `async_nats`).

### Removed
- The `async-nats` dependency (production and dev). `grep async_nats` over the repo
  returns nothing.

## 0.6.0

### Fixed
- **GraphQL error code `BAD_REQUEST` → `BAD_USER_INPUT`.** A malformed `ID`
  argument (an unparseable notification id) returned the `code` extension
  `BAD_REQUEST`, which is not in the published `ErrorCode` contract the gateway
  and frontend bind to. It now returns `BAD_USER_INPUT`. `FORBIDDEN`,
  `NOT_FOUND` and the internal/database mapping are unchanged, and the error
  *shape* (`extensions: { code }`) is identical — only the one wrong code is
  corrected.

### Changed
- **Adopt `br-util-graphql` for edge errors.** The hand-rolled `coded` /
  `db_error` helpers are replaced by `br_util_graphql::EdgeError`; resolvers
  return `Result<_, EdgeError>` and rely on the crate's
  `From<EdgeError> for async_graphql::Error`. Internal/database failures map to
  `EdgeError::internal` (detail logged, never returned to the client).
- **Missing-context error codes.** Paths where `Passport` or `AppState` is
  absent (server misconfiguration only) now emit `code: INTERNAL` instead of
  async-graphql's code-less default — a strict improvement, surfaced here for
  honesty.
- **Bump `br-rust-common` to `v0.11.0`.** All five prod deps and the
  `br-core-auth` dev-dep move from `tag = "v0.10.0"` to `tag = "v0.11.0"` with
  the matching `version = "0.11.0"`; adds `br-util-graphql` (`graphql` feature)
  at the same pin. The full e2e suite passes against real Postgres + NATS.

### Removed
- **Doc-comments stripped from `br-notifier-contract`.** The `//!` / `///`
  rustdoc on `lib.rs` is removed (house no-comments rule); the surviving intent
  already lives in `br-notifier-contract/README.md`.

## 0.5.2

A dependency-and-metadata patch: bump the shared library and pick up the
Apache-2.0 relicense. No code, contract, or behavior change.

### Changed
- **Bump `br-rust-common` to `v0.10.0`.** All five deps (`br-core-auth`,
  `br-util-axum-auth`, `br-util-axum-readiness`, `br-util-observability`,
  `br-util-postgres`) and the `br-core-auth` dev-dep move from `tag = "v0.8.0"`
  to `tag = "v0.10.0"`, with the matching `version = "0.10.0"` kept next to each
  `tag` (a tag-only pin reads as a wildcard `*` and fails `wildcards = "deny"`).
  The `v0.8.0 → v0.10.0` delta is additive for the consumed crates — the only
  source changes in the range touched `br-core-integration`,
  `br-util-scope-declaration` and `br-util-graphql`, none of which svc-notifier
  consumes — so no API breakage and no runtime change. The full e2e suite passes
  against real Postgres + NATS.
- Relicensed from MIT to Apache-2.0.
- Chart `version`/`appVersion` bumped to 0.5.2 in lockstep with the crate (no
  template change).

## 0.5.1

### Changed
- **Explicit version on every `br-rust-common` pin.** The form is now
  `{ git, package, tag = "v0.8.0", version = "0.8.0" }` on all five deps and the
  `br-core-auth` dev-dep — a bare `{ git, tag }` pin is, to cargo, a wildcard
  (`*`); the version makes the requirement explicit and readable. `[bans]
  wildcards` flips `allow` → `deny`, with `allow-wildcard-paths = true` and
  `publish = false` so the in-workspace `br-notifier-contract` path dep stays
  exempt, so the pin form cannot silently regress to a wildcard. No `Cargo.lock`
  change, no runtime change.

## 0.5.0

A reuse pass on the shared library: bump every `br-rust-common` pin to the unified
`v0.8.0` and adopt the lib's RLS, observability and readiness helpers in place of
hand-rolled code. No change to the GraphQL surface or the `br-notifier-contract`
wire format; the probe-endpoint change is an operational contract for the chart.

### Changed
- **Shared-lib bump → unified `v0.8.0`.** `br-core-auth`, `br-util-axum-auth` and
  `br-util-postgres` (and the `br-core-auth` dev-dep) move from
  `tag = "br-util-postgres-v0.7.0"` to `tag = "v0.8.0"` — one coherent set, one
  tag. Adds `br-util-observability` and `br-util-axum-readiness` at the same tag.
- **GraphQL RLS context via the shared `br_util_postgres::set_rls_context`.** The
  resolver path now threads the real `Passport` from the auth middleware to the
  transaction boundary and calls the shared helper, replacing the hand-rolled
  `SELECT set_config('app.current_user_id', …, true)`. The helper sets five
  transaction-local `app.*` GUCs; the notifications policy reads only
  `app.current_user_id`, so the extra GUCs are inert. The realtime listener has no
  `Passport` (its recipient is synthesized from the `pg_notify` signal) and keeps
  its single manual `set_config` — fabricating a fake identity to reach the helper
  would be a security smell.
- **Observability via `br-util-observability`.** `init_logging("svc-notifier")`
  replaces the hand-rolled `tracing_subscriber` JSON setup (and the
  `tracing-subscriber` dependency is dropped). `init_metrics` + `metrics_route`
  (`/metrics`) + `http_metrics_layer` add a Prometheus exposition with process and
  HTTP collectors and anonymized labels.
- **Probe endpoints `/health` → `/livez` + `/readyz`** (BREAKING for the chart).
  `/health` is removed. `/livez` (always-200 liveness, `br-util-observability`) and
  `/readyz` (`br-util-axum-readiness`, `503` until boot work completes, then `200`)
  replace it. The chart's liveness probe moves from a TCP-port check to
  `httpGet /livez` and the readiness probe to `/readyz` (`values.yaml` gains
  `probes.liveness.path`); chart `version`/`appVersion` bump to 0.5.0 in lockstep.

### Tests
- **The service-passport rejection is now proven on the query/mutation surface.**
  `scenarios_authn::service_passport_queries_and_mutations_are_forbidden` asserts a
  `Passport::Service` gets a `FORBIDDEN` verdict (no result) on both reads and writes,
  backing the README's "rejected before any work" claim. The query/mutation guard is
  extracted as a named `require_human` so its authZ intent is not mistaken for dead code.

### Notes
- **`br_core_integration::DurableConsumer` evaluated and declined for the intake.**
  Its public consume methods force the integration envelope; svc-notifier consumes
  a bare `DeliverNotification` on a contract-owned subject, so the hand-rolled
  `consumer.messages()` loop is kept (see README → Infra debt).

## 0.4.1

A chart-only patch: a generic knob for adding labels to the rendered Service,
so a GitOps consumer no longer has to patch the Service out-of-band. No code,
contract, or behavior change.

### Added
- **Chart: `service.labels`** — a map (default `{}`) merged onto the Service's
  `metadata.labels` on top of the standard chart labels (which are never
  overridden), rendered with a `with`-block guard like `service.annotations`.
  This covers the case where an external controller discovers the Service by
  label — e.g. labels matched by a service-discovery selector such as a
  federation gateway composer that enumerates subgraph Services. The chart
  `version`/`appVersion` are bumped to 0.4.1 in lockstep with the crate.

## 0.4.0

A scoped pre-deployment fix: align the SDL route with the gateway composer's
hard contract and pull in the strict-by-default database-TLS posture from the
shared lib.

### Changed (BREAKING)
- **SDL route renamed `/schema` → `/sdl`.** The GraphQL gateway composer polls
  every subgraph at `GET {base_url}/sdl`; serving the SDL elsewhere gets the
  subgraph rejected at composition. There is no alias — one route, one truth. A
  new e2e scenario (`s05_sdl_route_serves_the_schema_for_the_gateway_composer`)
  pins it: `GET /sdl` returns the SDL and `GET /schema` is now 404.
- **Shared-lib bump `v0.4.0` → br-core-auth 0.6.2 / br-util-axum-auth 0.4.2 /
  br-util-postgres 0.7.0.** Database-TLS validation is now **unconditionally
  strict**: the `Environment` enum and the `allow_insecure` /
  `ALLOW_INSECURE_DATABASE` blanket bypass are gone. A plaintext DSN to any
  remote (non-loopback) host is refused at startup unless the host is declared
  in `TRUSTED_NETWORK_HOSTS` (the deliberate per-host opt-out for an
  intra-namespace, network-isolated CNPG database) or the DSN enforces TLS
  (`sslmode=require`/`verify-ca`/`verify-full`). `svc-notifier` dropped all
  environment-mode logic from `main.rs` accordingly. br-core-auth 0.6.x also
  tightens `Passport` deserialization (strict serde); the valid wire format is
  byte-identical, so no behavior change for well-formed passports.

### Added
- **Chart: `postgres.trustedNetworkHosts`** — a list of DB hosts allowed over
  plaintext, rendered as the `TRUSTED_NETWORK_HOSTS` env var when non-empty
  (default empty = TLS required for any remote host). This is what lets a K3s
  deployment boot against intra-namespace CNPG over plaintext under the 0.7.0
  lib.
- **Chart: `extraEnv`** — a generic escape hatch for extra container env entries
  rendered verbatim.

### Fixed
- **Chart comment corrected to match the code** (doc-must-match-code). The
  `values.yaml` Postgres-roles comment claimed the owner role "backs the
  LISTEN/NOTIFY listener, which re-reads committed rows across recipients" —
  the pre-review behavior. In reality the listener runs on the
  `svc_notifier_app` pool and re-reads each signalled row under the recipient's
  own RLS scope; the owner role is used for migrations + grants at boot only and
  never at runtime.

## 0.3.0

The from-scratch rebuild: the service is reimplemented against the README
contract and the e2e scenario suite, which now passes green against real
Postgres and real NATS JetStream. Built as a single crate — capability files
(`notification`, `intake`, `graphql`, `realtime`) with types, SQL, resolvers
and IO inline.

### Fixed (code review)
- **Realtime listener now reads under RLS, never via a privileged role.** The
  listener's row re-reads ran on the migrations owner pool, which under `FORCE`
  row-level security has no applicable policy — it returned zero rows on any
  non-superuser owner (i.e. CNPG production), silently dropping every `Added`
  push. The listener now runs on the `svc_notifier_app` pool and scopes each
  re-read to the signal's recipient, obeying the same policy as a user-facing
  read; it works on an instance running without NATS (no ingest role available).
- **`Read` signal carries `read_at`.** The read fact now ships the exact
  `read_at` the write committed, eliminating a second listener re-read and the
  fabricated `Utc::now()` fallback that could push a wrong timestamp.
- **Durable consumer creation is reconciled fail-loud.** Intake switched from
  `get_or_create_consumer` (which silently tolerates a divergent delivery config)
  to `create_consumer_strict`: the consumer is created with the exact config or
  startup aborts if one exists with a different config. The remaining
  deployment-vs-service ownership gap is recorded under README "Infra debt".
- **GraphQL errors speak codes, not language, and never leak sqlx.** Error
  messages are now the stable code itself (the `code` extension is unchanged);
  the database-error path logs server-side and returns only `INTERNAL`, no longer
  interpolating the raw sqlx message (column/constraint names) into the response.
- **RLS context bound to the resolved caller.** `scoped_tx` sets
  `app.current_user_id` from the typed `Recipient` resolved at the entry point
  rather than re-reading the Passport, making "the row touched belongs to the
  authenticated caller" a fact carried by the type.
- Removed the SDL-rendering placeholder pool (the `schema` subcommand builds the
  schema without runtime data) and all source doc-comments (intent lives in
  names, types and this README). Migration drops `IF NOT EXISTS`
  on the objects it owns (table + indexes), keeping `DROP POLICY IF EXISTS`.

### Added
- `br-notifier-contract` 0.1.0 — the service's published language, as a sibling
  workspace crate with its own version, changelog and tag line. Producers
  depend on it instead of hand-rolling the deliver payload. The service now
  consumes it: intake deserializes `DeliverNotification` straight from the
  contract type. See `br-notifier-contract/CHANGELOG.md`.
- **Intake** — a durable JetStream pull consumer (`consumer.messages()`, no
  polling) bound to the deployment-provisioned `NOTIFY` stream, filtering the
  contract subject `notifier.cmd.notification.deliver.v1` only. One command
  fans out one row per recipient in a single transaction; dedup is
  first-wins on `(source_event_id, recipient_id)` via `ON CONFLICT DO NOTHING`.
  A malformed message — including a command whose `link` the contract rejects
  fail-closed — is acked with an error log and never persisted. A database
  failure NAKs for redelivery (`max_deliver` 5); the budget's final slot is
  terminated without a write attempt, so an exhausted command is cleanly
  dropped and no late write lands after recovery.
- **GraphQL surface** — `notifier`-prefixed root fields: `notifierNotifications`
  (newest-first pagination), `notifierUnreadCount`, ack-only mutations
  (`notifierMarkAsRead`, `notifierMarkAllAsRead`, `notifierDeleteNotification`,
  `notifierDeleteNotifications`), and the `notifierNotificationEvents`
  subscription (the `NotifierNotificationEvent` union: `NotificationAdded`,
  `NotificationsRead`, `NotificationsDeleted`). Mutations return verdicts, never
  state; `NOT_FOUND`/`FORBIDDEN`/`BAD_REQUEST` carry a stable `code` extension.
  Served over SSE on `POST /graphql` with `Accept: text/event-stream`.
- **Realtime via PG `LISTEN/NOTIFY`** — every write emits `pg_notify` in the
  same transaction as the state it announces; a per-instance listener re-reads
  committed rows and routes typed events to that recipient's in-process
  subscriptions. Correctness is replica-count-independent (proven by the
  two-instance scenario).
- **Authorization** — Passport middleware (401 on missing/malformed header);
  resolvers open a transaction-local RLS context (`br_util_postgres`) so a
  recipient only ever sees or touches their own rows; `FORCE`d RLS with two
  least-privilege roles (`svc_notifier_app` user-scoped, `svc_notifier_ingest`
  insert + RETURNING). Service passports are refused (never a recipient).
- **Migrations** run at startup under the owner role, which then closes; the
  migration grants the two runtime roles their least-privilege access.
- `deny.toml` + cargo-deny, cargo-machete, cargo-semver-checks (contract
  crate), per-crate changelog check, shellcheck and trufflehog jobs in CI,
  aligned with the platform CI standard.
- `scripts/setup-branch-protection.sh` — declarative required-checks
  management for `main`; the e2e job is a required check.
- The e2e suite is rewritten as named behavior scenarios
  (`tests/scenarios_*.rs`), each pinning the three external envelopes (NATS
  ack/NAK/redelivery + consumer state, exact PG rows via a dedicated assertion
  connection, the GraphQL view of a forged Passport). Coverage: dedup
  first-wins as contract, fail-closed link rejection, legacy-subject
  retirement, DB-outage NAK/recovery/exhaustion, partial-redelivery
  idempotence, cross-session read/delete propagation, single bulk event for
  `markAllAsRead`, bulk delete RLS semantics, reconnect
  (subscribe-then-snapshot), and a two-instance scenario proving pushes derive
  from committed PG state.

### Changed
- Repository converted to a two-crate Cargo workspace (`svc-notifier` +
  `br-notifier-contract`); root-level cargo commands cover both via
  `default-members`.
- sqlx uses the `tls-rustls` backend, dropping the `rsa`/`native-tls` chain.
- Chart `br-svc-notifier`: declares `strategy.type: Recreate`, ships default
  `node.kubernetes.io/unreachable` and `node.kubernetes.io/not-ready`
  tolerations (NoExecute, 30s) for a fast reschedule, and keeps `replicaCount`
  a knob defaulting to 1. `appVersion`/`version` bumped to 0.3.0.
- README rewritten as the service's contract, with every `[target]` marker and
  the spec-status banner removed now that the implementation matches: SSE on
  `POST /graphql` (no WebSocket route), `DATABASE_URL_INGEST` documented, fixed
  role names, the `link` field, the subscription event union, bulk delete and
  `LISTEN/NOTIFY` realtime are all live.
- CI triggers on `pull_request` only (plus `workflow_dispatch`), with a
  `cargo fmt` auto-fix gate fronting every Rust job.
- CD is restructured image-first/tag-after: `detect-bump` (per crate) →
  publish image + chart → create `{crate}/v{version}` tag + GitHub Release.
  The contract crate is released as a tag only.
- Direct-SQL test seeding is removed: every scenario seeds through the real
  NATS intake.
- `scripts/lib/*.sh` pass shellcheck (`cd` failure guards, exported
  `CRATE_NAME`).

### Removed
- `docs/domain.md` — its staged refactor plan is superseded; the notification
  lifecycle and behavior inventory it carried are absorbed into the README (its
  open questions on delete semantics and template allow-listing survive there).

## 0.2.0

### Added
- GitHub Actions CI: `check` (fmt, clippy, unit tests, helm lint),
  `integration` (Postgres 17 + NATS JetStream, full P1-P4 harness),
  `audit`, `auto-tag` on version bump.
- GitHub Actions CD: multi-arch image (linux/amd64 + linux/arm64) and
  Helm OCI chart published on `v*` tag push.
- Helm chart `br-svc-notifier` (autonomous plugin model): Deployment,
  Service, ServiceAccount, Postgres DSNs via existing Secret, optional
  NATS credentials Secret.
- Runtime-only `Dockerfile` (debian:bookworm-slim, ~80 MB). The binary is
  compiled outside Docker via `cross` and copied in — no more
  `--mount=type=ssh` required for image builds.
- `scripts/publish.sh` + `scripts/lib/*.sh` — local/CI publish pipeline.
  Supports `--dry-run`, `--local-image`, `--check-only`, `--skip-checks`.
- `.dockerignore` and `CHANGELOG.md`.

### Changed
- Bumped version 0.1.0 → 0.2.0. This release marks the arrival of the CI
  gate and the plugin-autonomous packaging; the service itself has no
  behavioral changes relative to 0.1.0.
- `tests/common/mod.rs` declared `#![allow(dead_code)]` at module level
  (shared helpers are not used by every test binary, triggering clippy
  false positives under `--all-targets -D warnings`).
- Collapsed nested `if` blocks in `tests/common/mod.rs` and
  `tests/p4_subscriptions.rs` using let-chains to satisfy
  `clippy::collapsible_if`.

## 0.1.0

- Initial internal release. See git history for details.
