# svc-notifier

> [!IMPORTANT]
> **This repository is maintained for BotResources and its authorized clients.**
> It is published under Apache-2.0 and made available read-only for visibility and
> reuse. The Apache-2.0 license governs your rights to use, modify, and fork the code;
> the rest of this notice describes our operational stance, not a legal
> restriction.
>
> **We do not accept external pull requests, issues, or support requests.**
> Issues and Discussions are disabled. PRs from accounts that are not on the
> internal contributor allowlist will be closed without review. Forks are
> permitted by Apache-2.0 and we do not (and cannot) prevent them; we simply do not
> monitor, support, or accept contributions from forks outside the BR
> commercial relationship.
>
> - Clients with a commercial relationship: contact your BR account manager.
> - Security reports: see [SECURITY.md](SECURITY.md) (private email channel).
> - This is not a community-supported project. No support is provided through
>   GitHub.

Standalone notification service. Producers publish a typed deliver command on NATS
JetStream; svc-notifier persists one notification per recipient in PostgreSQL under
row-level security and serves recipients through a GraphQL subgraph — list and unread
count, ack-only mutations, and a real-time subscription stream. A producer withdraws
the notifications of a source event, for every recipient, with a typed withdraw
command on the same stream.

## Architecture

```
producers ──integration.cmd.notifier.notification.deliver.v1───▶ NATS JetStream
   (br-notifier-publisher / Fabric)                     │ (INTEGRATION_CMD)
          ──integration.cmd.notifier.notification.withdraw.v1──▶│
                                                        │ two Fabric durable consumers
                                                        ▼
                                                  PostgreSQL (RLS)  ◀── the single
                                                        │               source of truth
                                                   pg_notify on commit
                                                        ▼
recipients ◀──GraphQL: queries / mutations / subscription stream──┘
```

- **Intake (NATS, via the Project NATS Fabric)** — all NATS access goes through
  `br-util-nats-fabric`; the service holds no `async_nats` handle. A Fabric
  create-or-bind durable consumer (no polling — it parks at zero CPU) fans each
  deliver command out to one row per recipient. It binds the deliver coordinates
  (receiver `notifier`, aggregate `notification`, verb `deliver`, v1), which the
  Fabric renders to `integration.cmd.notifier.notification.deliver.v1` on the
  fixed `INTEGRATION_CMD` stream; nothing listens on the legacy `notify.deliver`
  subject. A second durable binds the withdraw coordinates (verb `withdraw`, v1,
  `integration.cmd.notifier.notification.withdraw.v1`) and deletes every
  notification of the named source event (see "Withdrawal"). The fixed stream
  is deployment-provisioned infrastructure — the
  service binds to it and **fails loud** if it is absent, never creating it. The
  **durable consumer is created-or-bound by the Fabric at boot** on the
  Fabric-owned config (explicit ack, `deliver_policy = All`, the rendered
  coordinate filter); two replicas naming the same durable converge.
- **Truth (PostgreSQL)** — notifications live in one table, deduplicated by
  `(source_event_id, recipient_id)`, protected by forced row-level security.
  Withdrawn source events live in a second one, `withdrawn_source_events`.
- **Surface (GraphQL subgraph)** — recipient-facing, composed behind a gateway.
  Root fields are prefixed `notifier*`. The chart key `service.labels` (a map
  merged onto the Service's `metadata.labels`) defaults to
  `graphql-federation/component: subgraph`, the label the BR gateway composer
  discovers subgraphs by (it names the subgraph after the Service). Add keys
  for another discovery selector; set the default key to `null` to drop it.
- **Realtime** — every push derives from committed PostgreSQL state via
  `LISTEN/NOTIFY` (see "Realtime architecture"); no in-process broadcast from the
  writer.

## The published language — `br-notifier-contract` + `br-notifier-publisher`

This repository is a workspace: the `svc-notifier` service plus two crates under
[`crates/`](crates/) — [`br-notifier-contract`](crates/br-notifier-contract/), the
service's published language, and [`br-notifier-publisher`](crates/br-notifier-publisher/),
the producer kit. The contract crate is owned by the receiver (this service),
versioned and tagged independently, and is what producers depend on — never on the
service crate.

- Coordinates: `deliver_coords()` — receiver `notifier`, aggregate `notification`,
  verb `deliver`, v1. The Fabric renders them to
  `integration.cmd.notifier.notification.deliver.v1` on the `INTEGRATION_CMD`
  stream. `withdraw_coords()` — same receiver and aggregate, verb `withdraw`, v1 —
  renders to `integration.cmd.notifier.notification.withdraw.v1`. The contract
  crate is transport-agnostic: it owns the coordinates, not a raw subject string,
  and pulls in no NATS client.
- Command: `DeliverNotification { source_event_id, recipient_ids, template, payload,
  link: Option<RelativeLink> }`. Producers build the typed command and publish it
  via `br-notifier-publisher`'s `NotifierPublisher` over the Fabric (wrapped in the
  standard `IntegrationCommand` envelope, command type `notification.deliver`) —
  no hand-built subject, no `async_nats`.
- Command: `WithdrawNotification { source_event_id }`, published by
  `NotifierPublisher::withdraw` in the same envelope with command type
  `notification.withdraw`, schema version 1.
- `RelativeLink` is a fail-closed newtype: a same-domain relative URL, i.e. a path
  rooted at `/` (query and fragment allowed). It rejects absolute URLs and schemes
  (`https:`, `javascript:`, …), scheme-relative `//host`, backslashes, whitespace,
  control characters, and empty input — at construction *and* on deserialization.
  Its unit tests are the authoritative accept/reject vectors.

`DeliverNotification` payload wire format (pinned by a round-trip test in the
contract crate; on the bus it travels as the `payload` of the standard
`IntegrationCommand` envelope):

```json
{
  "source_event_id": "0196a000-0000-7000-8000-000000000001",
  "recipient_ids": ["0196a000-0000-7000-8000-000000000002"],
  "template": "meeting_scheduled",
  "payload": { "meeting_id": "m-1" },
  "link": "/meetings/m-1"
}
```

`link` is optional and omitted from the wire when absent.

`WithdrawNotification` payload wire format (pinned the same way):

```json
{ "source_event_id": "0196a000-0000-7000-8000-000000000001" }
```

### Intake semantics (the receiver's promises)

- **Fan-out**: one command produces one notification per entry in `recipient_ids`,
  written by a **single set-based `INSERT`** — the minted ids and the recipient ids
  are zipped by one `FROM unnest($1::uuid[], $3::uuid[]) AS fan_out(id,
  recipient_id)`, so the pairing is guaranteed lockstep and a length mismatch fails
  the statement instead of NULL-padding a row — not one
  statement per recipient. A thousand-recipient command is one round trip, so a
  large fan-out cannot spend the consumer's `ack_wait` inside its own transaction
  and provoke a redelivery mid-write. The `Added` announcements ride batched
  `pg_notify` statements in that same transaction.
- **Dedup, first wins** (contractual): `(source_event_id, recipient_id)` is unique.
  A redelivered or duplicated command — even with a different payload — never creates
  a second row and never updates the first one.
- **Permissive decode, strict validation.** The consumer deserializes the
  `IntegrationCommand` envelope with a **raw JSON payload**, then validates that
  payload strictly in the service (field shape, `RelativeLink::parse`, at least one
  recipient). The order is deliberate: the command's ids, its issuing actor and the
  payload's JSON value are
  recovered **before** the service judges it, so nothing it refuses can be refused
  untraceably. The contract crate is unchanged — `br-notifier-publisher` producers
  still cannot construct an unsafe `link` — only the receiving side is
  decode-tolerant, and only so that it can record what it rejects.
- **Refused payload** — an unsafe `link` (the contract's first-class business
  refusal), a payload the contract does not describe, or a command naming **no
  recipient** (a producer bug, never a silent no-op): recorded in `dead_letters`
  with a stable `reason` (`relative_link_rejected`, `payload_shape_rejected`,
  `no_recipients`, `template_rejected`; a withdraw frame adds
  `envelope_type_rejected`, see "Withdrawal") and **then** terminated. Zero rows
  persisted, no partial fan-out, nothing reaches any recipient — but the
  abandonment is on the ledger.
- **Refused `template`** — a template is a rendering key, so the intake refuses up
  front what no renderer could key on: an **empty or whitespace-only** template,
  and any template carrying a **control character**. The NUL is the one PostgreSQL
  itself refuses (SQLSTATE class `22`): such a template used to reach the `INSERT`
  and be abandoned as a `storage_rejected` accident. The rest of the control range
  is refused with it — PostgreSQL would store a newline happily, and a rendering
  key containing one is a producer bug that deserves the same named reason rather
  than a silently stored, unrenderable notification. Both are now a clean
  `template_rejected` refusal decided before any write. The rule is deliberately
  narrow: it is **not** a naming policy. Any non-empty, control-free string is
  accepted — dots, accents, CJK, even surrounding whitespace — because the allowed
  template *list* is per-project configuration and must never be hard-coded here
  (see "Open questions").
- **Undecodable envelope** (not valid JSON at the envelope level — a typed
  publisher cannot emit one): **NAKed and held forever, never terminated.** There
  is no id to key a ledger row on, and the service never destroys a frame it
  cannot account for. The error log carries the subject and the delivery count,
  and the `notifier_intake_undecodable_deliveries_total` counter makes the
  condition alertable rather than silent. That counter is **per delivery**, not per
  frame: one stuck envelope increments it on every redelivery, so a flat-but-rising
  curve is exactly the signal — a single frame nobody can read, held forever.
  **Known gap, unresolved — and its real shape.** A held frame is never removed,
  so undecodable envelopes accumulate on the stream until an operator drains them.
  What that costs is **intake throughput, not a hard stall**: the loop settles
  every delivery (`ack` / `nak` / `term`) before its next `recv()`, and a `nak` is
  an explicit settlement — it releases the delivery and schedules redelivery after
  a delay of its own, `UNDECODABLE_NAK_DELAY` (30s), thirty times the `NAK_DELAY`
  (1s) a *held* command is retried with. Nothing about an unreadable frame changes
  between two attempts, so its redelivery is pure loop and log cost; the short
  delay exists for the retry that can actually succeed, a storage outage clearing.
  So this consumer never holds more than one unsettled delivery,
  and the Fabric's `max_ack_pending` of 256 is **not** the ceiling here: it bounds
  delivered-but-unsettled messages, which a NAKed frame is not. (Stated explicitly
  because the opposite — "256 held frames fill `max_ack_pending` and freeze the
  intake" — is a plausible reading of the same configuration, and acting on it
  would send an operator after the wrong thing.) The actual bound is arithmetic: N
  stuck envelopes cost N redeliveries every 30 seconds of loop turns and log
  volume, interleaved with real work, so a large N delays legitimate commands and
  can swamp the logs long before anything breaks. `notifier_intake_undecodable_deliveries_total`
  rising with a flat `..._dead_letters_total` is that condition, and it is the
  alert to wire. Reaching a painful N takes a producer emitting non-JSON at scale,
  which a typed publisher cannot do. Closing it properly needs an operator drain
  path (or a raw-frame ledger row — see the harness gap below); neither ships
  today, and the trade against destroying frames we cannot account for is
  deliberate.
- **Dead-letter ledger**: no command is ever terminated without a **committed**
  ledger row — that is the invariant the whole poison path exists to keep. A
  command that is refused, or that decodes but can never be written, is recorded
  in `dead_letters` — the `reason` code, `source_event_id`, the **full**
  `recipient_ids` list (an abandonment drops every recipient at once, so every one
  of them is named), the command payload, the SQLSTATE when the database
  supplied one, the producer's `correlation_id` / `causation_id`, the envelope's
  `actor_kind` / `actor_id` (who issued it), the `command_type` it was consumed
  as (`notification.deliver` or `notification.withdraw`, from the coordinates
  the frame arrived on, not from the producer's envelope) and a timestamp —
  **before** the frame is terminated. A refused payload may carry no readable
  `source_event_id`; the column is nullable for exactly that case, and the stored
  payload keeps the trace faithful regardless. The ledger
  is deduplicated on the envelope's **`command_id`** (unique index + `ON CONFLICT
  DO NOTHING`): one audit line per abandoned **command**, not per frame, so a
  `term()` the broker never registered cannot inflate the audit, and the first
  trace wins. Deduplicating on `source_event_id` would be **wrong and lossy**: the
  business dedup key is `(source_event_id, recipient_id)`, so one source event may
  legitimately arrive as several deliver commands (recipients sent in chunks, a
  recipient added late — the shape `s14` exercises). Keyed on the source event,
  the first poison chunk would be recorded and every later one terminated with no
  trace at all. `source_event_id` keeps a plain (non-unique) index for ops
  lookups. If the ledger write itself fails, the command is NAKed
  instead of terminated: the intake never drops a request it cannot account for,
  even at the cost of an infinite hold (which the dead-letter, ledger-failure and
  transient-failure metrics below make loud). What the `command` column holds is
  the payload's **JSON value, re-serialized faithfully** — the same data, with
  object keys in serde's order and numbers normalized — not the producer's original
  byte sequence, which the decode already consumed. The column is `BYTEA` as a
  **defensive** choice, not a necessity: `serde_json` output is valid UTF-8 without
  NUL, so `TEXT`/`JSONB` would accept it today; `BYTEA` keeps the ledger writable
  whatever a future encoding change produces, and costs nothing since no query
  looks inside the stored command.
- **Dead-letter retention — 90 days, purged by the service.** The ledger is a
  **diagnostic** surface, not an archive: it exists so an operator can see what was
  refused, re-emit it, and close the incident. A row stores the producer's command
  in full, and `payload` is arbitrary producer data that may well be personal, so
  keeping it forever is a data-protection liability, not merely a disk cost. A
  daily task (`purge_dead_letters`, interval `PURGE_INTERVAL`, first pass on
  startup) deletes every row whose `recorded_at` is older than
  `DEAD_LETTER_RETENTION_DAYS` (90) and logs how many it removed. It runs through
  the **ingest** role — the same least-privilege runtime role that writes the
  ledger, never the owner — which is why migration `0002` grants it `DELETE`.
  A failed pass (a missing grant, a database that will not answer) is logged as an
  error and retried at the next tick; it does **not** take `/readyz` DOWN, for the
  same reason a storage outage does not: pulling the pod out of the Service
  endpoints over housekeeping would cut the healthy read and subscription surface
  with it. The task is watched like the live ones, so its death is loud rather than
  silent — only its consequences differ.

  **Alert on the pass, not on the ledger.** Retention has three failure modes — the
  task is dead, the `DELETE` grant is gone, the database will not answer — and none
  of them is visible from the ledger: a table that stops shrinking looks exactly
  like a table with nothing to remove. Each mode has its own series:

  | Metric | Type | Meaning |
  |---|---|---|
  | `notifier_intake_dead_letter_purge_passes_total` | counter | passes that completed. Initialised to `0` when the consumer binds, so the series exists before the first pass — **`rate(...[26h]) == 0` is the dead-task alert**, and it must fire even when no pass has ever succeeded |
  | `notifier_intake_dead_letters_purged_total` | counter | rows the pass deleted |
  | `notifier_intake_dead_letter_purge_failures_total` | counter | passes that failed — **rising means rows are being kept past their retention**; read the error log for which of the three modes it is |

  `notifier_intake_dead_letters_total` is **not** the retention alert: it counts
  committed ledger rows (a replayed frame hitting the `ON CONFLICT DO NOTHING`
  no-op never increments it), so it measures *new abandonments arriving*, and it
  rises and falls with producer behaviour whatever the purge is doing.

  Retention is deliberately **not** a deployment knob today: 90 days is one
  operator decision recorded in one constant, and a second knob would only let a
  cluster drift from it silently.
- **Database failure mid-batch**: the message is NAKed and redelivered — **without
  any budget**. A transient storage failure (unreachable database, pool timeout,
  connection loss, any SQLSTATE that a retry could clear) is NAKed for as long as
  the outage lasts, so an accepted delivery command is never dropped: JetStream
  holds the frame and redelivers it when storage returns. Redelivery completes the
  remaining recipients; already-inserted recipients are not duplicated (the dedup
  constraint makes the fan-out idempotent). Only a **permanently invalid** write —
  SQLSTATE class `22` (data exception) or `23` (integrity constraint violation),
  which no retry can clear — is terminated as poison, and never before its
  abandonment has been recorded in the **dead-letter ledger** (below).
- **The never-lose guarantee is bounded by the stream's retention**, which is a
  deployment-side declaration, not a service-side one: `INTEGRATION_CMD` is
  `retention: limits` with `maxAge` 168h (7 days) and `maxBytes` 512 MiB in
  production today. A storage outage lasting days — or a stream saturating its
  byte limit and discarding old frames — would evict a held command despite the
  service holding it correctly. That is an **operator incident**, not a normal
  mode: the `notifier_intake_consecutive_transient_failures` gauge below raises it
  hours to days before the retention edge is anywhere near — alert on it.
- **Outage visibility = metrics and operator alerting, never readiness.** A
  storage outage does **not** take `/readyz` DOWN. Readiness DOWN pulls the pod out
  of the Service endpoints, which cuts the queries and subscriptions that are still
  perfectly healthy — and since every replica shares the same PostgreSQL, they all
  drop together, turning a write-side outage into a total one. The intake instead
  publishes its condition on `/metrics` (`br-util-observability`), where alerting
  belongs:

  | Metric | Type | Meaning |
  |---|---|---|
  | `notifier_intake_consecutive_transient_failures` | gauge | commands currently being held; non-zero and rising = storage outage. The worse of the two commands' streaks, each reset only by a completed write of the same command, so a deliver landing cannot hide withdrawals still held. Initialised to `0` when the consumer binds, so the series exists before the first failure |
  | `notifier_intake_transient_failures_total` | counter | every held redelivery, both commands |
  | `notifier_intake_command_consecutive_transient_failures{command_type}` | gauge | the same streak per command (`notification.deliver`, `notification.withdraw`). Initialised to `0` for both |
  | `notifier_intake_command_transient_failures_total{command_type}` | counter | held redeliveries per command |
  | `notifier_intake_recv_errors_total{command_type}` | counter | errors pulling the next frame from a durable. Each durable has its own budget of 10 consecutive errors, reset only by a frame of the same durable; past it the intake fails loud (readiness DOWN, non-zero exit) |
  | `notifier_intake_dead_letters_total{reason}` | counter | abandonments, by stable reason code. Counts **committed ledger rows**: a replayed frame deduplicated by `command_id` adds nothing, so the rate is one of new abandonments, not of redeliveries |
  | `notifier_intake_undecodable_deliveries_total` | counter | **deliveries** of an envelope that cannot be read at all, held on the stream — the same stuck frame counts on every redelivery |
  | `notifier_intake_ledger_failures_total` | counter | dead-letter writes that failed, degrading an abandonment to a hold. A revoked grant or a broken ledger, **not** a storage outage — it would otherwise hide in the transient counter |
  | `notifier_intake_dead_letter_purge_passes_total` / `..._dead_letters_purged_total` / `..._dead_letter_purge_failures_total` | counters | the retention pass — see "Dead-letter retention" for the alerts to build on them |

  Every series carries a HELP description (`describe_counter!` /
  `describe_gauge!`), so `/metrics` documents itself.

  Readiness stays reserved for what it means: the process cannot serve. It goes
  DOWN (with a non-zero exit, so K8s reschedules) when the intake is structurally
  dead — the stream or durable is gone, or the intake task panicked or was
  cancelled — and it never comes up at boot until the consumer is bound.

### Withdrawal (the receiver's promises)

- **Everywhere.** A withdraw command deletes every notification of its
  `source_event_id`, for every recipient, read or unread — one set-based
  `DELETE … WHERE source_event_id = $1` — and nothing of them is left in storage.
  Each affected recipient's open sessions receive one `NotificationsDeleted`
  event carrying the deleted id, in real time, through the same `pg_notify` path
  as a recipient's own deletion (see "Realtime architecture"). Nobody else is
  told anything. The GraphQL surface is unchanged.
- **Final.** The withdrawal is recorded in `withdrawn_source_events` in the same
  transaction. A deliver command for that source event that arrives later — late,
  redelivered or replayed — creates nothing and announces nothing; it is acked,
  not dead-lettered, since it is a valid command about a fact that was withdrawn.
  Rows of that table are never purged.
- **Idempotent.** Withdrawing a source event again, or one that was never
  delivered, is accepted (acked) and announces nothing to anyone. The table keeps
  the first withdrawal's `command_id`, `correlation_id` and issuing actor; it
  holds no recipient and no producer payload.
- **No ownership check.** Any producer may withdraw any source event.
- **Deliver and withdraw of one source event never leave a notification
  behind, in either order, on one replica or several — once every replica
  runs 1.1 or later.** A 1.0 replica handles a deliver without the lock below
  and without reading `withdrawn_source_events`, so while one is still running
  it can recreate a withdrawn notification, and nothing will withdraw it again.
  The upgrade from 1.0.x is therefore a `Recreate`, and no producer may publish
  a withdraw before every replica runs 1.1 (see the 1.1.0 entry of
  `CHANGELOG.md`, "Upgrade"). Under `READ COMMITTED`
  neither the dedup constraint nor a `NOT EXISTS` check closes the race: a
  withdraw whose `DELETE` runs while a deliver's `INSERT` is still uncommitted
  does not see those rows, and that deliver checked for a withdrawal before the
  withdrawal committed, so both would commit and the notification would survive.
  Both paths therefore take a transaction-scoped advisory lock keyed on the
  source event (`pg_advisory_xact_lock`) as their first statement; the second
  one waits for the first to end, then sees what it committed. The lock is
  released by the commit or rollback itself, and each transaction takes exactly
  one, so it cannot deadlock. A wait longer than the ingest pool's
  `statement_timeout` (3s) fails the statement as transient: the command is
  NAKed and retried.
- **Failures are handled like the deliver command's.** A storage failure NAKs the
  withdraw for redelivery without a budget, so an outage delays a withdrawal and
  never loses it. A frame consumed on the withdraw coordinates whose envelope
  does not name `command_type` `notification.withdraw` at `version` 1 is
  recorded in `dead_letters` as `envelope_type_rejected`, then terminated,
  before anything is deleted: a destructive command is applied only when the
  producer says what it is. A payload the contract does not describe (no
  readable `source_event_id`) is recorded as `payload_shape_rejected`, then
  terminated. Both rows carry an empty `recipient_ids`. An unreadable envelope
  is held. The deliver command does not read the envelope's `command_type` or
  `version`, as in 1.0. The unlabelled intake metrics count both commands, the
  `command_type`-labelled ones each separately (see the table above); the
  ledger's `command_type` column (`notification.deliver` /
  `notification.withdraw`) says which one was refused.

`template` is a routing/rendering key and `payload` is producer data. The service
validates neither against an allowed list or schema today (see "Open questions");
consumers must treat both as untrusted data (see "Security notes").

## GraphQL surface

Every root field is prefixed `notifier`. Queries and mutations require an
authenticated `Passport` (injected by the gateway); all resolver work runs in a
transaction carrying the caller's row-level-security context, so a recipient can
only ever see or touch their own notifications.

### Queries

- `notifierNotifications(first: Int = 20, after: ID): NotificationConnection` —
  newest-first pagination (`nodes`, `hasNextPage`). `first` is clamped to 1..=100.
  **A cursor that no longer resolves is a `NOT_FOUND` error, not an empty page**:
  `after` names a notification, and that notification may have been deleted (by
  another session, or by this one on a page it has already left) between two
  requests. Answering zero nodes would read as "you have reached the end" and
  silently hide everything past the deleted anchor. The documented recovery is the
  one the stream already prescribes: restart from the first page.
- `notifierUnreadCount: Int!`

The notification type carries `id`, `template`, `payload`, `link`, `readAt`,
`createdAt`.

### Mutations — ack-only

Mutations return `Boolean` acknowledgments (or a structured error), never state.
State reaches clients through the subscription stream; the frontend folds events
into its snapshot instead of refetching.

- `notifierMarkAsRead(notificationId: ID!): Boolean!` — idempotent: marking an
  already-read notification acks `true`. An id that does not exist *for the caller*
  (foreign or unknown — RLS makes them indistinguishable) is a `NOT_FOUND` error.
- `notifierMarkAllAsRead: Boolean!`
- `notifierDeleteNotification(notificationId: ID!): Boolean!` — hard delete today
  (hard vs soft is an open question — see "Open questions"; the bulk variant below
  inherits whatever is decided); `NOT_FOUND` under the same rule as above.
- `notifierDeleteNotifications(ids: [ID!]!): Boolean!` — bulk delete.
  Ids not owned by the caller are invisible to it, hence untouched — contractually:
  they are silently skipped, the mutation acks, and they are absent from the emitted
  event. Foreign ids can never be probed through this mutation.

### Subscription

- `notifierNotificationEvents: NotifierNotificationEvent!` — the full notification
  event union, bulk-shaped:

  ```graphql
  union NotifierNotificationEvent =
      NotificationAdded        # { notification: Notification! }
    | NotificationsRead        # { ids: [ID!]!, readAt: DateTime! }
    | NotificationsDeleted     # { ids: [ID!]! }
  ```

  Every state change reaches the stream of every session of the affected recipient:
  a single mark-as-read is a `NotificationsRead` with one id; `markAllAsRead` emits
  exactly one bulk event carrying all affected ids; deletes likewise. A
  producer's withdrawal reaches each affected recipient as a
  `NotificationsDeleted`, exactly like that recipient's own deletion. The
  subscription payload exposes the same data as the underlying event — a field
  dropped between the event and the subscription is a bug.

Subscriptions are served over SSE: the gateway POSTs the subscription operation to
`/graphql` with `Accept: text/event-stream`. There is no WebSocket endpoint.
Service passports are rejected with the same `FORBIDDEN` verdict the queries and
mutations return — notifications are recipient-scoped and a service is never a
recipient, and a refusal must be legible rather than an empty stream.

**A lagging subscriber is disconnected on a verdict it can read, never silently
truncated.** Each session
has a bounded broadcast buffer; a client that cannot keep up overflows it. Rather
than skip the facts it missed — which would leave the client folding a stream that
has lost state, diverging silently and forever — the service emits a **terminal
error** and ends the stream on the first lag:

```json
{"errors":[{"message":"INVALID_STATE","extensions":{
  "code":"INVALID_STATE","reason":"subscription_lagged","params":{"lost_events":"37"}}}]}
```

`lost_events` is the number of facts the buffer dropped. The same verdict, without
`lost_events` (the count is unknown), ends every open session when the realtime
listener may have missed signals (see "Realtime architecture"). The client contract is:
**on `subscription_lagged`, reconnect and re-run the snapshot protocol below** —
the same repair path a deploy already exercises. Ending the stream without a
verdict would not do: a completed SSE stream and a truncated one look identical to
an Apollo client, which would keep serving a cache it can no longer trust.

`INVALID_STATE` / `subscription_lagged` is a deliberate mapping onto the closed
`br-util-graphql` `ErrorCode` set (no service-local code exists, by doctrine): the
lag is neither a bad request (`BAD_USER_INPUT`) nor a service fault (`INTERNAL`) —
the *session's state* is no longer usable, which is what `INVALID_STATE` means. The
stable string clients key on is the **reason code**, `subscription_lagged`; the
`ErrorCode` only says which family it belongs to.

### Reconnect protocol (contract)

The stream has no cursor or replay. To lose nothing across a disconnect:

1. open the subscription **first**,
2. then query the snapshot (`notifierNotifications`, `notifierUnreadCount`),
3. fold events into the snapshot, deduplicating by notification id — an event may
   describe a change the snapshot already contains; applying it twice must be a no-op.

This is not an edge case: every deploy restarts the single service instance
(`Recreate` strategy), so every live subscription drops and reconnects on every
release. Frontends must implement this protocol, not treat reconnection as an error.

## Realtime architecture

PostgreSQL is the single source of truth; the subscription stream is **fed by PG
`LISTEN/NOTIFY`**, never by an in-process broadcast from the writer:

- Every write path (NATS intake — deliver and withdraw — and mutations) emits
  `pg_notify` **in the same transaction** as the write. The signal therefore
  fires on commit only — uncommitted
  or rolled-back state can never be pushed — and carries event type, recipient,
  ids, and the `read_at` timestamp on a read fact (small, far under the NOTIFY
  payload limit). The read fact carries `read_at` directly so the listener never
  re-reads to learn it.
- **Bulk facts are chunked to stay under the NOTIFY payload limit.** PostgreSQL
  caps a `pg_notify` payload at 8000 bytes and raises an error above it — inside
  the write transaction, that error would **abort the whole mutation**. A bulk
  `Read` / `Deleted` fact covering more ids than `SIGNAL_ID_CHUNK` (150) is
  therefore emitted as several signals **within the same transaction**: still
  atomic with the write, still one announcement per chunk rather than one per row.
  A client folding by id is unaffected; a client asserting "exactly one event per
  bulk mutation" is only correct below the chunk size. The bound is pinned by a
  unit test on the serialized payload, not by arithmetic in a comment.
- **Many small facts travel in one statement.** A fan-out announces one `Added`
  per written row, and issuing one `pg_notify` statement per row would put the
  per-recipient round trip straight back into the write transaction. Signals are
  therefore emitted `SIGNALS_PER_STATEMENT` (150) at a time by a single
  `SELECT pg_notify($1, payload) FROM unnest($2::text[])`. Two distinct bounds,
  two constants: `SIGNAL_ID_CHUNK` caps how many ids fit in **one payload** (the
  8000-byte limit), `SIGNALS_PER_STATEMENT` caps how many payloads ride **one
  statement** (round trips). Each notification is still delivered individually to
  listeners.
- **A signal emitted while the listener is not listening is lost, so the
  sessions that may have missed it are ended.** `LISTEN/NOTIFY` has no replay:
  a commit that lands while the listener's connection is down or reconnecting
  announces nothing, and an open session would keep, say, a withdrawn
  notification until a reload. The listener therefore reads with `try_recv()`,
  which reports a lost connection, instead of `recv()`, which reconnects
  silently. Every time `LISTEN` becomes active — the first connect at boot, the
  reconnect after an error, and the reconnect `try_recv()` performs before it
  reports the loss — every local session registered before that moment is
  ended on the `subscription_lagged` verdict, without `lost_events`, after the
  facts it had already buffered. That includes a session opened while the
  listener was down, whose snapshot may predate a lost signal, and one opened
  at boot before the first `LISTEN`. Each client then re-runs the "Reconnect
  protocol" and its snapshot holds what the lost signals announced. A session
  opened after that moment is not ended: it receives every later signal, and
  its snapshot, read after it subscribed, holds everything committed before. A
  gap therefore costs open sessions one reconnect, never a stale list. What
  stays open: while the listener cannot reconnect at all, its sessions stay
  open and silent until it can; and an `Added` whose re-read fails (below) is
  logged and not pushed, without ending the session. `s07c` proves the
  announcement survives a storage outage that freezes the connection without
  killing it; no scenario kills the listener's socket yet.
- **Both live tasks are supervised, and the maintenance one is watched.** The intake and the realtime listener are the
  two halves of "everything is live", and both run on their own tokio task, where a
  panic or a cancellation dies **silently** — the process would keep answering
  `/readyz` 200 with no one feeding the subscribers. The listener holds reachable
  panics of its own (four mutex `expect`s on the subscriber registry, which a
  panicking sibling would poison), so the boot-time stream gate is not enough on
  its own. One `supervise` awaits each task handle and, on a panic or a
  cancellation, takes readiness DOWN and triggers the non-zero exit — the same
  fail-loud shape for both, so neither half can outlive the other unnoticed. The
  dead-letter retention pass is watched by the same shape minus the escalation
  (`watch_maintenance`): its death is logged loudly, but it never touches readiness
  — housekeeping stopping is not the process failing to serve.
- Each service instance runs a PG listener under the `svc_notifier_app` role
  (the always-present application connection — an instance without NATS still
  feeds its subscribers from PostgreSQL). For an `Added` fact it re-reads the new
  row from PostgreSQL to build the client event (what is pushed is what the truth
  says); the re-read runs in a transaction scoped to the signal's recipient, so it
  obeys the same row-level-security policy as every user-facing read — the listener
  has no privileged, RLS-bypassing read path. The event is then routed to that
  recipient's local subscription connections. **The re-read only happens when
  somebody is listening**: the dispatch first asks the local subscriber registry
  whether the signal's recipient has an open stream, and skips the whole
  transaction otherwise. The listener loop is single and serial, so re-reading for
  an offline recipient would move a large fan-out's per-recipient round trips
  straight from the write path onto the realtime path — for events that are then
  dropped for lack of a channel. The same check **evicts** a recipient's broadcast
  channel once its last stream closes, so the registry tracks live sessions rather
  than every recipient the process has ever served. This re-read is the only builder of an
  `Added` push, so its recipient-isolation is proven at the envelope by
  `scenarios_intake::s02_multi_recipient_fans_out_one_row_each_and_isolates_subscribers`
  (each recipient's `Added` carries only its own row) and
  `scenarios_surface::s06_rls_isolates_recipients_on_query_count_and_stream`
  (a foreign recipient gets no `Added` push at all).
- The only in-process state is the strictly per-connection registry of open
  subscriptions. Correctness is therefore replica-count-independent: a write handled
  by one instance reaches subscribers connected to any instance.
- The deployment default remains **one replica** (`Recreate` strategy — see the
  chart); scaling out is a measured-need decision, not a correctness requirement.

## Authorization model

- The service does **authorization only, never authentication**. The gateway
  validates credentials, strips any client-supplied `X-Passport`, and injects the
  resolved one; network policy blocks direct external access to the service. The
  passport middleware decodes that header — it is trustworthy *only* behind such a
  gateway, never on an exposed port.
- **A service passport is rejected before any work.** Every query and mutation guards
  on the passport kind first: a `Passport::Service` is a `FORBIDDEN` error returned
  *before* a transaction is opened (notifications are recipient-scoped, and a service
  is never a recipient). Proven by
  `scenarios_authn::service_passport_queries_and_mutations_are_forbidden`.
- **The recipient is the acting human, never the impersonated one.** A notification
  belongs to the human who is really acting: on an impersonated passport the
  recipient resolves to `impersonator_id()`, not to `user_id`. An administrator
  impersonating a user keeps seeing and acting on their *own* notifications —
  list, unread count, live stream, mark-as-read and delete alike. Recipient
  resolution happens in **one** place (`graphql::resolve_recipient`), and both the
  application-layer scoping and the RLS context (`app.current_user_id`) are fed
  from it, so the two layers can never disagree. Proven by
  `scenarios_impersonation` (s17–s19) and by unit tests on `resolve_recipient`.
- **Defence in depth: the application also filters by recipient.** Every statement
  that knows the caller's identity carries an explicit `recipient_id = $caller`
  predicate in its `WHERE`, on top of the RLS policy — the two reads
  (`list_notifications`, including its pagination-cursor lookup, and
  `unread_count`), the three writes (`mark_as_read`, `mark_all_as_read`,
  `delete_notifications`) and the listener's row re-read. RLS is the backstop, not
  the only barrier: a future migration that loosens a policy, or a query issued
  outside a scoped transaction, must not silently become a cross-recipient read or
  write — the two reads are precisely where the 1.0 isolation breach surfaced.
- **Row-level security as the authorization backstop**: resolvers open a transaction,
  inject the caller's transaction-local RLS context, and the policies restrict every
  select/update/delete to `recipient_id = current user`. RLS is `FORCE`d — even the
  table owner cannot bypass it. Both write/read paths set a **single** transaction-local
  GUC, `app.current_user_id`, and the notifications policy reads only that GUC. The
  GraphQL path (`scoped_tx`) sets it inline with
  `set_config('app.current_user_id', $recipient, true)` — the shared
  `br_util_postgres::set_rls_context` helper was removed in the v1.0.x lib, and the
  GUC *shape* is a per-project seam, so the service owns this one line. The realtime
  listener has **no** `Passport` — its recipient is synthesized from the `pg_notify`
  signal — and sets the same single GUC the same inline way.
- **Two runtime PostgreSQL roles, least privilege**:
  - `svc_notifier_app` — GraphQL resolvers *and* the realtime listener's row
    re-reads; user-scoped by the RLS policies above. The listener scopes its
    re-read to the signal's recipient, so it reads exactly the rows that recipient
    could read — no role bypasses RLS at runtime.
  - `svc_notifier_ingest` — the NATS consumer (a system component, not a user);
    INSERT plus the SELECT needed for `RETURNING`, no user-scoped read path; and,
    since 1.1, DELETE on `notifications` (a withdrawal removes the source event's
    rows for every recipient) and SELECT, INSERT on `withdrawn_source_events`
    (migration `0005`) — no UPDATE anywhere, and no DELETE on the withdrawals. It is
    also the only runtime role that may write `dead_letters` — and, since the
    retention pass runs in the service, the only one that may `DELETE` from it
    (migration `0002`); the owner role is never handed a runtime path. That table
    carries no grant to `svc_notifier_app` at all — an abandoned command is operator data, not
    user data, and is read with the owner role.
    **Runbook — read `dead_letters` as the owner role.** The table is `FORCE` RLS
    with a single `svc_notifier_ingest` policy and no grant at all to
    `svc_notifier_app`. Verified behaviour, per role: `svc_notifier_app` →
    `ERROR: permission denied for table dead_letters` (loud, no grant);
    `svc_notifier_owner` (`BYPASSRLS`) → reads every row — **this is the ops
    path**; `svc_notifier_ingest` → reads every row too (its policy is
    `USING (true)`), but it is the service's own runtime role, not an operator
    seat. The trap to know about is the *third* case, which no role hits today but
    the next one might: a role granted `SELECT` **without** a matching policy gets
    **zero rows, silently** under `FORCE` RLS — no error. So never read this table
    through a freshly-granted role and conclude "nothing was abandoned"; an empty
    result under anything but the owner means "not allowed to see", not "empty".
    Decode the payload with `convert_from(command, 'UTF8')` (it is `serde_json`
    output — valid UTF-8, and the same JSON value the producer sent, re-serialized),
    and triage by
    `reason` (`storage_rejected`, `relative_link_rejected`,
    `payload_shape_rejected`, `no_recipients`, `template_rejected`,
    `envelope_type_rejected` — the same codes the
    `notifier_intake_dead_letters_total` counter is labelled with). `actor_kind` /
    `actor_id` name the issuer of the refused command, and `correlation_id` joins it
    back to the trace that caused it.
  - Migrations run at startup under a separate owner role, then that pool closes;
    the owner role is never used for a runtime read.

## Security notes

- **`template` and `payload` are untrusted producer data.** Render them as data —
  never HTML-interpolate them, never treat `template` as a path or a format string.
- **`link` is the only navigable field** and is constrained by `RelativeLink` to a
  same-domain relative URL, validated fail-closed at intake and at the
  type level in the contract crate. Frontends should still bind it to router
  navigation, not to raw `href` interpolation.
- **One-shot secrets do not exist here**: notifications must never carry secrets;
  anything published on the deliver subject ends up readable by its recipients.

## Notification lifecycle

```
deliver command ──▶ Unread ──▶ Read        (idempotent, irreversible — no unread)
                      │          │
                      └──────────┴──▶ Deleted   (hard delete, row removed:
                                                 by the recipient, or by a
                                                 producer's withdraw command)
```

Notifications are created by the intake only — no GraphQL mutation creates one.
`Unread → Read` is recipient-driven and idempotent; there is no read→unread
transition. Delete is hard today (see "Open questions"). A notification lives until
its recipient deletes it or a producer withdraws its source event; there is no
expiry.

**No affordances, by design.** The lifecycle above has no interesting preconditions:
every action is always available on a notification the caller can see. The service
ships no per-action availability metadata, and none should be added — there is
nothing for it to say.

## Running locally

```sh
cp .env.test .env      # matches the docker-compose harness; or export the variables below
docker compose -f docker-compose.test.yml up -d   # Postgres 17 + NATS JetStream
cargo run                                          # the service
cargo run -- schema                                # print the GraphQL SDL and exit
```

| Variable              | Required                  | Description                                            |
|-----------------------|---------------------------|--------------------------------------------------------|
| `PORT`                | yes                       | HTTP listen port                                       |
| `DATABASE_URL`        | yes                       | DSN for the `svc_notifier_app` role (RLS-scoped)       |
| `DATABASE_URL_OWNER`  | no (falls back to `DATABASE_URL`) | DSN for migrations + grants (owner role)       |
| `DATABASE_URL_INGEST` | when `NATS_URL` is set    | DSN for the `svc_notifier_ingest` role (NATS consumer) |
| `NATS_URL`            | no                        | NATS server URL; omit or leave empty to run without intake |
| `NATS_USER`           | no                        | NATS username                                          |
| `NATS_PASSWORD`       | no                        | NATS password                                          |
| `RUST_LOG`            | no (default `info`)       | Tracing filter (structured JSON logs)                  |
| `TRUSTED_NETWORK_HOSTS` | per remote plaintext DB host | Comma-separated DB hosts reachable over plaintext (see below) |

**Database TLS.** The shared `br-util-postgres` lib is strict by default: a
plaintext DSN to any remote (non-loopback) host is **refused at startup** unless
that host is declared in `TRUSTED_NETWORK_HOSTS`, or the DSN itself enforces TLS
(`sslmode=require` / `verify-ca` / `verify-full`). The platform runs
CloudNativePG intra-namespace over plaintext behind a default-deny
`NetworkPolicy`, so a K3s/Kubernetes deployment lists the CNPG service host in
`TRUSTED_NETWORK_HOSTS` (chart key `postgres.trustedNetworkHosts`) — a
deliberate per-host opt-out that trusts the network segment, not transport TLS.
Loopback hosts always pass with no declaration. (There is no `ALLOW_INSECURE_DATABASE`
blanket bypass and no environment mode — strictness is unconditional.)

The roles must exist before first startup;
[`scripts/init-db.sql`](scripts/init-db.sql) is the reference bootstrap (the test
compose mounts it automatically). Migrations run at service startup. The role
model mirrors production: the migration owner role (`DATABASE_URL_OWNER`) is
**migration-only** — RLS-exempt (`BYPASSRLS`) so migrations and future data
backfills always work, and never used by any runtime path; runtime access goes
through the `svc_notifier_app` / `svc_notifier_ingest` roles only. In the test
harness the service under test runs with exactly these roles
(`DATABASE_URL_SERVICE_OWNER` in `.env.test`); the compose superuser is
harness-only and is never handed to the service.

| Path                  | Method | Description                                          |
|-----------------------|--------|------------------------------------------------------|
| `/graphql`            | POST   | GraphQL endpoint; SSE subscriptions via `Accept: text/event-stream` |
| `/graphql/playground` | GET    | GraphiQL UI                                          |
| `/livez`              | GET    | Liveness — always `200` (`br-util-observability`); the chart points the liveness probe here |
| `/readyz`             | GET    | Readiness (`br-util-axum-readiness`) — `200` once boot work succeeds, `503` while starting; the chart points the readiness probe here |
| `/metrics`            | GET    | Prometheus exposition (`br-util-observability`) — process + HTTP collectors (anonymized labels) and the intake counters/gauge alerting relies on |
| `/sdl`                | GET    | GraphQL SDL (the gateway composer polls this path)   |

## Tests

- **Unit tests** live next to the code; the contract crate's tests are its spec
  (`cargo test -p br-notifier-contract`).
- **End-to-end tests are the specification.** Named behavior scenarios
  (`tests/scenarios_*.rs`), each pinning the external envelopes — what
  happens in PostgreSQL (exact rows, asserted through a dedicated assertion
  connection, never through the app) and on the GraphQL surface (what a
  recipient's session observes: query, unread count, subscription push). They
  cover cross-session event propagation, reconnect, redelivery idempotence,
  DB-outage NAK/recovery (including an outage longer than the retired redelivery
  budget), impersonation isolation, a two-instance scenario proving pushes
  derive from committed PG state, and **service-level fail-loud** when the fixed
  `INTEGRATION_CMD` stream is absent (`s15`: a real svc-notifier spawned against a
  broker missing the stream exits non-zero and never serves `/readyz`). All
  seeding goes through the real intake (the `NotifierPublisher`) — there is no
  direct-SQL seeding path.
- **Refused-payload handling at the intake.** The validation decisions live in
  `intake::validate` and are unit-tested directly: an unsafe `link`, a payload the
  contract does not describe and a recipient-less command each map to their stable
  ledger `reason`, and an unreadable envelope maps to NAK-and-hold rather than
  `term`. `br-notifier-contract`'s own tests pin the producer side (an unsafe
  `link` cannot be constructed). Live-intake proof is `tests/scenarios_refusal.rs`,
  which publishes deliberately-refused frames through the Fabric (`publish_command<T:
  Serialize>` is generic over the payload, so the suite ships its own permissive
  payload struct and needs no harness affordance): `s22` an out-of-domain `link`,
  `s23` a shape the contract does not describe, `s24` a command naming nobody, and
  `s21b` a refused payload held — never terminated — while the ledger is
  unwritable. The ledger row each produces is the assertion.
- **Withdrawal, unit level.** The pure parts of the withdrawal are tested where
  they live: the per-recipient `NotificationsDeleted` signals and their chunking
  (`notification::tests`), the advisory-lock key (`withdrawal::tests`), and the
  withdraw payload validation and ledger `command_type` (`intake::tests`). The
  concurrency protocol itself needs real PostgreSQL and two concurrent
  transactions; no unit test covers it, `s41` does.
- **Withdrawal, end to end** (`tests/scenarios_withdrawal.rs`). `s33` to `s36` are
  the four registry scenarios of 1.1. Around them: `s37` a delivery and its
  withdrawal back to back, `s38` an undecodable frame, `s39` recipients not
  concerned, `s40` a delivered source event stays withdrawn, `s41` the two forced
  to overlap across two replicas, `s42` many recipients, `s43` a withdrawal
  published before the first start, `s44` and `s46` what is refused and its ledger
  row, `s45` a withdrawal while the listener is away.
- The suite runs against real Postgres and real NATS JetStream — no infra
  mocks. The outage scenarios additionally need the `docker` CLI (they pause
  the Postgres container). Bring the harness up first:

```sh
docker compose -f docker-compose.test.yml up -d
cargo test --tests --no-fail-fast
```

The scenario suite is the service's definition of done: it passes green
against the real harness.

## Versioning & release

Three independently versioned crates:

- `svc-notifier` — the service. Released as an image + chart:
  `ghcr.io/botresources/br-svc-notifier:{version}` and
  `oci://ghcr.io/botresources/charts/br-svc-notifier:{version}`.
- `charts/br-svc-notifier` — the chart also has its own releases. Its version
  is free (a topology fix is a chart release, never a service release): a
  chart-only release bumps `Chart.yaml` `version` only (`appVersion` names a
  published image), adds a `## Chart {version}` heading to `CHANGELOG.md`,
  and on merge CD (`detect-chart` → `publish-chart`) pushes only the chart —
  no image, no tag, no Services-registry step. A published chart version is
  never pushed again, on either path.
- `br-notifier-contract` — the published language, consumed by producers as a git
  dependency. A change here is a contract change and follows semver strictly.
  Released as the `br-notifier-contract/v{version}` tag.
- `br-notifier-publisher` — the producer-side kit (`crates/br-notifier-publisher`)
  that wraps a typed `DeliverNotification` or `WithdrawNotification` in the
  integration-command envelope and publishes it over the Fabric. Consumed by
  producers as a git dependency.
  Released as the `br-notifier-publisher/v{version}` tag.

Release flow — image-first, tag-after, per crate:

1. Bump the crate's version in its `Cargo.toml` and add the matching heading
   to its `CHANGELOG.md` (Keep a Changelog) in the same PR.
2. CI gates the PR (`pull_request` is the only CI trigger): fmt auto-fix gate,
   clippy + unit tests, the e2e scenario suite, the Services-registry gate on a
   bumped service version, cargo-audit, cargo-deny, cargo-machete,
   semver-checks on the contract crate, per-crate changelog presence,
   shellcheck, secret scan. All of them are required checks on `main`, managed
   declaratively by
   [`scripts/setup-branch-protection.sh`](scripts/setup-branch-protection.sh).
3. On merge, CD detects the version bump per crate, publishes the service
   image + chart **first**, then creates the tag `{crate}/v{version}` and the
   GitHub Release — a tag is a receipt that the version shipped, never a
   promise. The contract and publisher crates have no artifact: their release
   *is* the `br-notifier-contract/v{version}` / `br-notifier-publisher/v{version}`
   tag, created when the crate's version bumps on `main`.

No manual tagging, no manual image/chart push.

### Services-registry integration

A service release must exist in the BotResources Services registry
(`https://botresources.ai/graphql`) as a **sealed, not-yet-implemented**
PatchVersion before it can ship. Three scripts enforce and record that, all
addressing the patch by the coordinate quadruple (`service-id` from
[`registry.toml`](registry.toml), cross-checked against
[`scripts/service-meta.sh`](scripts/service-meta.sh), plus the three version
numbers):

- [`scripts/registry-gate.sh`](scripts/registry-gate.sh) — refuses to
  build/publish a version the registry has not sealed. Runs at PR time on a
  bumped version (where an already-implemented version is version reuse and
  fails), before the CD build, and again immediately before the push (where
  the image-ref argument marks the caller as the CD run for that version, so
  an already-implemented verdict becomes an idempotent re-run instead of a
  refusal).
- [`scripts/registry-docs.sh`](scripts/registry-docs.sh) — photographs the
  realization between build and push: the SDL from the freshly built binary
  (`svc-notifier schema`), the DB schema recomposed from this commit's
  migrations on an ephemeral Postgres 17, both posed on the patch with
  `procedural: true`. A failure blocks the push.
- [`scripts/registry-implement.sh`](scripts/registry-implement.sh) — after
  the push, records the published image ref (hard failure), then observes the
  automatic implemented flip (advisory warnings only).

Why table:

| Thing | Why it is the way it is |
|---|---|
| No pass-by-default in any registry script | A release law a missing secret or a network blip can switch off is not a law — missing key, transport failure, unknown query field all fail the caller. |
| `curl` as the only transport | The registry sits behind Cloudflare, which 403s other user agents. |
| GraphQL payloads go through files, never argv | An SDL or DB document can exceed the 128 KiB per-argument kernel limit. |
| `env -i` around `svc-notifier schema` | The SDL must not depend on the environment — and CD's environment carries the registry key. The binary answers `schema` before any logging/env init so stdout is the document and nothing else. |
| Service addressed by committed UUID, never by name | A rename would silently retarget the release; the registry's by-name entry point is closed to machine keys. The id is committed twice (`registry.toml` + `service-meta.sh`) and cross-checked, so a copy/paste error cannot reach another service's patch. |
| `sqlx-cli` pinned to the exact `sqlx` in `Cargo.lock` | sqlx owns the `_sqlx_migrations` DDL that lands in the posed dump; a drifting migrator would silently change the document. Move the pin in `cd.yml` in the same commit as any `Cargo.lock` sqlx bump. |
| Postgres major pinned to 17 in `registry-docs.sh` | `pg_dump` output changes across majors; the document must stay byte-comparable across recomposes. |
| Prerequisite roles created `NOLOGIN` before migrating | The migrations reference `svc_notifier_app` / `svc_notifier_ingest` unconditionally (`CREATE POLICY … TO role`); the roles only need to exist so the policies and GRANTs land in the dump. |
| Docs posed between build and push | The documents are photos of the artifact that ships, not of a developer tree; if the photo or the pose fails, the image is never pushed. |
| `registry-implement` flip probe is advisory and inverted | The machine key cannot read the patch back, so it re-asks the eligibility question — a `patch_already_implemented` refusal is the success signal. By then the image is on GHCR, so a red job would report a failed release that succeeded. |
| Version cross-checked against `Cargo.toml` | The documents are photographed from the checked-out tree; posing them onto another version's patch would describe the wrong release. |
| `REQUIRED_CHECKS` entries match ci.yml job `name:` verbatim | A mismatched context blocks every PR forever, waiting for a check that never reports. |

Local pipeline: `./scripts/publish.sh --check-only` (fmt, clippy, unit tests, helm
lint), `--local-image`, `--dry-run` — see the script header.

## NATS Fabric

All NATS access goes through `br-util-nats-fabric` — the service holds no
`async_nats` handle, builds no subject string, and names no stream. The fixed
`INTEGRATION_CMD` stream is deployment-provisioned; the service binds it
fail-loud and never creates it. The two durable consumers — `svc-notifier` on the
deliver coordinates, `svc-notifier-withdraw` on the withdraw coordinates — are
**created-or-bound by the Fabric** at boot on the Fabric-owned config — this is
sanctioned (a durable carries the service's processing semantics, not infra),
and two replicas naming the same durable converge.

The deliver durable keeps the name, filter and acknowledgement floor it had in
1.0, so the upgrade to 1.1 neither loses nor replays a deliver command. The
withdraw command has its own durable rather than a widened `svc-notifier`: the
Fabric binds a command durable on exactly one coordinate filter, and a 1.0
replica bound to a widened durable would refuse withdraw frames as
`payload_shape_rejected` and terminate them. The separate durable does not make
a mixed-version deployment safe: a 1.0 replica still handles deliver commands
without reading `withdrawn_source_events`, so it can recreate a withdrawn
notification. The withdrawal guarantee holds only once every replica runs 1.1;
upgrade with `Recreate` and publish no withdraw before it completes (1.1.0
entry of `CHANGELOG.md`, "Upgrade"). The withdraw durable is created with
`deliver_policy = All`. One loop serves both durables, settling each frame
before the next and picking between them without bias, so neither command can
starve the other, and each durable keeps its own receive-error budget and
transient streak.

The bind **gates readiness**: it happens *before* `/readyz` is set ready. If the
fixed stream is absent the bind errors, the process exits non-zero, and the
service never becomes ready — `/readyz` stays 503. A dead intake can never sit
behind a healthy readiness probe (Security Invariant #6: fail loud → readiness
DOWN).

The intake task is **supervised** for the same reason. It runs on its own tokio
task, and a task that panics or is cancelled dies silently: the process would
keep serving `/readyz` 200 while delivery commands piled up unconsumed on the
stream — the exact "healthy probe over a dead intake" shape the boot gate exists
to prevent. `supervise_intake` awaits the task handle and, on a panic or a
cancellation, takes readiness DOWN and triggers the shutdown that makes the
process exit non-zero. This is also what makes the ledger's one `expect` (the
command re-serialization in `record_dead_letter`) safe to keep: it cannot become
a silent stall.

- **Envelope.** The command travels as the standard `IntegrationCommand`
  envelope; its `payload` is the `DeliverNotification` whose wire format is frozen
  and tested in `br-notifier-contract`. Producers publish through
  `br-notifier-publisher`, which wraps the payload in the envelope. The consumer
  reads that envelope with a **raw JSON payload** and applies the contract's rules
  itself, so a payload it must refuse still yields its ids, its issuing actor and
  its JSON value.
- **Poison handling — by failure class, never by a delivery count.** A frame is
  terminated only when retrying it is pointless *by nature*, and **only after a
  `dead_letters` row has committed**: a **refused payload** (unsafe `link`,
  undescribed shape, no recipient) and a **permanently invalid write** (SQLSTATE
  class `22` / `23`). If the ledger write fails, the class degrades to transient
  and the frame is NAKed — held rather than destroyed. The one frame that is never
  terminated is the **unreadable envelope**: with no id to record, there can be no
  ledger row, so it is NAKed and held. Terminating is never acking: an ack would
  lie to JetStream that the frame was processed and would hide the poison from
  advisories. Every other fan-out failure is **transient** and is NAKed with a
  short delay for redelivery, however long the outage lasts (within the stream's
  retention) — the intake has no delivery budget, because a producer's ack must
  mean the notification will be delivered. Classification is conservative: when in
  doubt, transient. The validation / transient / poison outcome logic is
  unit-tested directly in `intake::tests`; the ledger is pinned end-to-end by
  `scenarios_intake::s20_the_ledger_keeps_one_line_per_abandoned_command_not_per_source_event`
  (two poison commands sharing one `source_event_id` leave two lines, each naming
  its own recipients, and a replayed envelope adds none) and, by contrapositive, by
  `scenarios_intake::s21_an_unwritable_ledger_holds_the_command_instead_of_terminating_it`
  — with the ledger's INSERT grant revoked, a poison
  command is NAKed and held, never terminated, and is traced and terminated only
  once the ledger comes back. `s21` is the executable form of the invariant: no
  `term()` without a committed row; `scenarios_refusal` (`s22`–`s24`, `s21b`) is
  the same invariant on the refusal path.
- **`ack_wait`.** The intake uses the Fabric default (30s). Redelivery is driven by
  the 1s NAK delay, not by `ack_wait`, so an outage longer than the retired
  five-delivery budget is exercised end-to-end in
  `scenarios_outage::s07c_an_outage_past_the_retired_budget_still_delivers_exactly_once`.

## Open questions

- **Hard vs soft delete** — delete currently removes the row. Soft delete would
  enable a trash/undo UX and tombstones; decide before any cascade-on-user-deletion
  work.
- **Allowed-template list** — the service accepts any `template` string that
  PostgreSQL can store (see the `template_rejected` refusal under "Intake
  semantics"; that rule mirrors a storage constraint, not a policy). The list of
  *valid* templates is per-project policy and belongs in configuration; it must
  never be hard-coded in the generic contract crate.
- **Upstream harness gap — the undecodable-envelope path has no e2e.** Every
  scenario publishes through the Fabric with typed coordinates, which is the
  discipline; the consequence is that no scenario can produce a frame whose
  *envelope* is unreadable, because a typed publisher cannot emit one. Proving that
  path end-to-end (held forever, never terminated, counter rising) needs exactly one
  new primitive in `br-e2e-harness`: a `publish_command_bytes(coords, &[u8])` on
  `FabricTestNats` that puts arbitrary bytes on a rendered coordinate subject —
  still coordinate-typed, only the *payload* raw, so it does not reopen
  hand-built subjects. Until then the path is covered by unit tests
  (`intake::tests::an_undecodable_envelope_is_held_never_terminated`) and by the
  counter, and that is stated rather than hidden. Deliberately **not** worked
  around here: a local raw-publish hatch in this suite is the foot-gun the
  operator already ruled out.
- **`INTEGRATION_CMD` retention** stays a deployment-side decision (see "Intake
  semantics"): it bounds how long a *held* command survives. Its counterpart —
  how long an *abandoned* command is kept — is now settled in the service; see
  "Dead-letter retention" above.

## License & contributing

Apache-2.0 — see [LICENSE](LICENSE). This repository does not accept external
contributions or support requests; see [CONTRIBUTING.md](CONTRIBUTING.md) and
[SUPPORT.md](SUPPORT.md). Report security issues privately via
[SECURITY.md](SECURITY.md).
