# br-notifier-contract

The published language of [`svc-notifier`](https://github.com/BotResources/svc-notifier):
the typed commands producers use to deliver a notification and to withdraw it.
Owned by the receiver, versioned and tagged independently of the service.

## Surface

- **`DeliverNotification`** — the v1 deliver command. One message fans out to one
  notification per recipient. Delivery is idempotent on
  `(source_event_id, recipient_id)`: the first command wins, duplicates are
  silently skipped.
- **`deliver_coords()`** — the typed `CommandCoords` (from `br-core-integration`)
  the command is published on: receiver `notifier`, aggregate `notification`,
  verb `deliver`, version `1`. The NATS Fabric renders these to the fixed v1
  subject `integration.cmd.notifier.notification.deliver.v1` on the
  `INTEGRATION_CMD` stream. This crate is transport-agnostic: it owns the
  coordinates, not the rendered subject string (the Fabric owns rendering).
  The segment values are also exposed as `DELIVER_RECEIVER` / `DELIVER_AGGREGATE`
  / `DELIVER_VERB` / `DELIVER_VERSION`.
- **`WithdrawNotification`** — the v1 withdraw command, `{ source_event_id }`.
  Every notification of that source event is deleted, for every recipient, read
  or unread, and the source event stays withdrawn: a deliver command for it that
  arrives later — late or replayed — creates nothing. Withdrawing again, or
  withdrawing a source event that was never delivered, is accepted and announces
  nothing. Any producer may withdraw any source event; there is no ownership
  check.
- **`withdraw_coords()`** — receiver `notifier`, aggregate `notification`, verb
  `withdraw`, version `1`, rendered by the Fabric to
  `integration.cmd.notifier.notification.withdraw.v1` on `INTEGRATION_CMD`.
  Segment constants `WITHDRAW_RECEIVER` / `WITHDRAW_AGGREGATE` / `WITHDRAW_VERB`
  / `WITHDRAW_VERSION`; `withdraw_command_type()` is the envelope
  `command_type`, `notification.withdraw` (`deliver_command_type()` is
  `notification.deliver`).
- **`RelativeLink`** — a fail-closed, same-domain relative URL, validated at
  construction **and** on deserialization. Accepts a path rooted at `/`
  (query string and fragment allowed); rejects absolute URLs, schemes
  (`https:`, `javascript:`, …), scheme-relative `//host`, backslashes,
  whitespace, control characters, and empty input. `RelativeLinkError` speaks
  stable codes.

The wire formats are pinned by tests: a producer that serializes a
`DeliverNotification` (or a `WithdrawNotification`) to JSON and publishes it on
the subject the Fabric renders from `deliver_coords()` (or `withdraw_coords()`)
is a conforming producer. The
[`br-notifier-publisher`](https://github.com/BotResources/svc-notifier) crate is
the supported way to publish it over the Fabric. See the
[service README](https://github.com/BotResources/svc-notifier#readme) for the
full intake semantics.

## Usage

```toml
[dependencies]
br-notifier-contract = { git = "https://github.com/BotResources/svc-notifier", package = "br-notifier-contract", tag = "br-notifier-contract/v0.6.0", version = "0.6.0" }
```

License: Apache-2.0.
