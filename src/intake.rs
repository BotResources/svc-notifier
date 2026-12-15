use std::time::Duration;

use br_core_events::Actor;
use br_notifier_contract::{
    DeliverNotification, RelativeLink, WithdrawNotification, deliver_coords, withdraw_coords,
};
use br_util_axum_readiness::ReadinessHandle;
use br_util_nats_fabric::{
    CommandConsumer, Delivered, Fabric, FabricError, IntegrationCommand, MessageOutcome,
};
use metrics::{counter, describe_counter, describe_gauge, gauge};
use serde::Deserialize;
use serde_json::Value;
use sqlx::{PgPool, Row};
use tokio::sync::watch;
use uuid::Uuid;

use crate::notification::insert_notifications;
use crate::withdrawal::{DeliveryGate, gate_delivery, withdraw};

// The deliver durable keeps the name, filter and ack floor it had in 1.0, so an
// upgrade neither loses nor replays a deliver command. The withdraw command
// gets a durable of its own instead of widening that one: the fabric binds a
// command durable on exactly one coordinate filter, and during a rollout a
// 1.0 replica bound to a widened durable would rewrite its filter and refuse
// withdraw frames as payload_shape_rejected, terminating them. Created with
// deliver_policy All, the new durable also picks up the withdrawals published
// before the first 1.1 replica booted, within the stream's retention.
const DELIVER_DURABLE: &str = "svc-notifier";
const WITHDRAW_DURABLE: &str = "svc-notifier-withdraw";
const NAK_DELAY: Duration = Duration::from_secs(1);
// A frame whose envelope cannot be read is held forever, so its redelivery delay
// is pure cost: nothing about it changes between two attempts. It gets its own,
// far longer delay — the retry that matters (a storage outage clearing) is the
// one NAK_DELAY is tuned for, and mixing the two made an unreadable frame beat a
// drum once a second in the loop and in the logs for as long as it stayed there.
const UNDECODABLE_NAK_DELAY: Duration = Duration::from_secs(30);
const MAX_CONSECUTIVE_RECV_ERRORS: u32 = 10;
const PERMANENTLY_INVALID_SQLSTATE_CLASSES: [&str; 2] = ["22", "23"];

const DEAD_LETTER_RETENTION_DAYS: i32 = 90;
const PURGE_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

const DEAD_LETTERS_TOTAL: &str = "notifier_intake_dead_letters_total";
const TRANSIENT_FAILURES_TOTAL: &str = "notifier_intake_transient_failures_total";
const CONSECUTIVE_TRANSIENT_FAILURES: &str = "notifier_intake_consecutive_transient_failures";
const UNDECODABLE_DELIVERIES_TOTAL: &str = "notifier_intake_undecodable_deliveries_total";
const LEDGER_FAILURES_TOTAL: &str = "notifier_intake_ledger_failures_total";
const PURGE_PASSES_TOTAL: &str = "notifier_intake_dead_letter_purge_passes_total";
const DEAD_LETTERS_PURGED_TOTAL: &str = "notifier_intake_dead_letters_purged_total";
const PURGE_FAILURES_TOTAL: &str = "notifier_intake_dead_letter_purge_failures_total";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommandKind {
    Deliver,
    Withdraw,
}

impl CommandKind {
    const fn command_type(self) -> &'static str {
        match self {
            Self::Deliver => "notification.deliver",
            Self::Withdraw => "notification.withdraw",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailureClass {
    Transient,
    Poison,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Written,
    Failed(FailureClass),
    NotAttempted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeadLetterReason {
    PayloadShapeRejected,
    RelativeLinkRejected,
    NoRecipients,
    TemplateRejected,
    StorageRejected,
}

impl DeadLetterReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::PayloadShapeRejected => "payload_shape_rejected",
            Self::RelativeLinkRejected => "relative_link_rejected",
            Self::NoRecipients => "no_recipients",
            Self::TemplateRejected => "template_rejected",
            Self::StorageRejected => "storage_rejected",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Trace {
    pub(crate) command_id: Uuid,
    pub(crate) correlation_id: Uuid,
    pub(crate) causation_id: Option<Uuid>,
    pub(crate) actor_kind: &'static str,
    pub(crate) actor_id: Uuid,
}

const fn actor_kind(actor: &Actor) -> &'static str {
    match actor {
        Actor::Human(_) => "human",
        Actor::Service(_) => "service",
    }
}

#[derive(Debug)]
struct Rejection {
    reason: DeadLetterReason,
    detail: String,
}

struct Received<'a> {
    kind: CommandKind,
    trace: Trace,
    command: &'a Value,
    delivered_count: Option<i64>,
}

struct Abandoned<'a> {
    received: &'a Received<'a>,
    reason: DeadLetterReason,
    detail: String,
    sqlstate: Option<&'a str>,
    source_event_id: Option<Uuid>,
    recipient_ids: &'a [Uuid],
}

#[derive(Debug, Deserialize)]
struct RawDeliver {
    source_event_id: Uuid,
    recipient_ids: Vec<Uuid>,
    template: String,
    payload: Value,
    #[serde(default)]
    link: Option<String>,
}

pub struct Intake {
    deliver: CommandConsumer<Value>,
    withdraw: CommandConsumer<Value>,
}

type NextDelivery = (
    CommandKind,
    Result<Option<Delivered<IntegrationCommand<Value>>>, FabricError>,
);

impl Intake {
    // Both recv futures only poll their pull stream's `next`, so the one that
    // loses the race is dropped without losing a message. The select is
    // unbiased so a backlog on one command cannot starve the other.
    async fn recv(&mut self) -> NextDelivery {
        tokio::select! {
            received = self.deliver.recv() => (CommandKind::Deliver, received),
            received = self.withdraw.recv() => (CommandKind::Withdraw, received),
        }
    }

    async fn drain(self) {
        self.deliver.drain().await;
        self.withdraw.drain().await;
    }
}

pub async fn bind(fabric: &Fabric) -> Result<Intake, IntakeError> {
    describe_intake_metrics();
    let deliver = fabric
        .ensure_command_consumer::<Value>(&deliver_coords(), DELIVER_DURABLE)
        .await?;
    tracing::info!(durable = DELIVER_DURABLE, "deliver intake consumer bound");
    let withdraw = fabric
        .ensure_command_consumer::<Value>(&withdraw_coords(), WITHDRAW_DURABLE)
        .await?;
    tracing::info!(durable = WITHDRAW_DURABLE, "withdraw intake consumer bound");
    Ok(Intake { deliver, withdraw })
}

fn describe_intake_metrics() {
    describe_counter!(
        DEAD_LETTERS_TOTAL,
        "Deliver and withdraw commands abandoned on the dead-letter ledger and terminated, by stable reason code"
    );
    describe_counter!(
        TRANSIENT_FAILURES_TOTAL,
        "Deliver and withdraw commands held on the stream after a storage failure a retry could clear"
    );
    describe_gauge!(
        CONSECUTIVE_TRANSIENT_FAILURES,
        "Consecutive transient storage failures, reset by the first completed write — non-zero and rising means a storage outage"
    );
    describe_counter!(
        UNDECODABLE_DELIVERIES_TOTAL,
        "Deliveries of an envelope that cannot be read at all, held on the stream — every redelivery of the same frame counts again"
    );
    describe_counter!(
        LEDGER_FAILURES_TOTAL,
        "Dead-letter ledger writes that failed, degrading an abandonment to a hold — a lost grant, not a storage outage"
    );
    describe_counter!(
        PURGE_PASSES_TOTAL,
        "Dead-letter retention passes that completed — a flat curve means the pass is not running, whatever the ledger size says"
    );
    describe_counter!(
        DEAD_LETTERS_PURGED_TOTAL,
        "Dead-letter rows deleted by the retention pass"
    );
    describe_counter!(
        PURGE_FAILURES_TOTAL,
        "Dead-letter retention passes that failed — rows are kept past their retention until one succeeds"
    );
    gauge!(CONSECUTIVE_TRANSIENT_FAILURES).set(0.0);
    // The retention alert reads the *absence* of a passing pass, and an absent
    // series is not a zero one: without this the alert would stay silent in the
    // exact case it exists for, a pass that has never once succeeded.
    counter!(PURGE_PASSES_TOTAL).absolute(0);
}

pub async fn consume(
    mut intake: Intake,
    ingest_pool: PgPool,
    readiness: ReadinessHandle,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut consecutive_errors: u32 = 0;
    let mut transient_streak: u64 = 0;
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            (kind, received) = intake.recv() => match received {
                Ok(Some(delivered)) => {
                    consecutive_errors = 0;
                    let verdict = handle(&ingest_pool, kind, delivered).await;
                    transient_streak = observe(verdict, transient_streak);
                }
                Ok(None) => {
                    tracing::error!(command_type = kind.command_type(), "intake stream closed");
                    fail_loud(&readiness, &shutdown_tx, "intake stream closed (durable or stream gone)");
                    break;
                }
                Err(error) => {
                    consecutive_errors += 1;
                    tracing::warn!(%error, consecutive_errors, command_type = kind.command_type(), "intake recv error");
                    if consecutive_errors >= MAX_CONSECUTIVE_RECV_ERRORS {
                        fail_loud(&readiness, &shutdown_tx, "intake recv errors past the budget");
                        break;
                    }
                }
            },
        }
    }
    intake.drain().await;
}

fn fail_loud(readiness: &ReadinessHandle, shutdown_tx: &watch::Sender<bool>, reason: &str) {
    tracing::error!(reason, "intake terminated abnormally — failing loud");
    readiness.set_not_ready(reason.to_owned());
    let _ = shutdown_tx.send(true);
}

fn transient_streak_after(verdict: Verdict, streak: u64) -> u64 {
    match verdict {
        Verdict::NotAttempted => streak,
        Verdict::Written | Verdict::Failed(FailureClass::Poison) => 0,
        Verdict::Failed(FailureClass::Transient) => streak + 1,
    }
}

fn observe(verdict: Verdict, streak: u64) -> u64 {
    if verdict == Verdict::Failed(FailureClass::Transient) {
        counter!(TRANSIENT_FAILURES_TOTAL).increment(1);
    }
    let streak = transient_streak_after(verdict, streak);
    gauge!(CONSECUTIVE_TRANSIENT_FAILURES).set(streak as f64);
    streak
}

async fn handle(
    pool: &PgPool,
    kind: CommandKind,
    delivered: Delivered<IntegrationCommand<Value>>,
) -> Verdict {
    let (payload, trace) = match delivered.payload() {
        Ok(envelope) => (
            envelope.payload.clone(),
            Trace {
                command_id: envelope.command_id,
                correlation_id: envelope.metadata.correlation_id,
                causation_id: envelope.metadata.causation_id,
                actor_kind: actor_kind(&envelope.metadata.actor),
                actor_id: envelope.metadata.actor.id(),
            },
        ),
        Err(error) => {
            counter!(UNDECODABLE_DELIVERIES_TOTAL).increment(1);
            tracing::error!(
                %error,
                subject = delivered.subject(),
                delivered_count = ?delivered.delivered_count(),
                "undecodable command envelope, held on the stream for redelivery — a frame that cannot be recorded on the ledger is never terminated"
            );
            apply(delivered, outcome_for_undecodable_envelope()).await;
            return Verdict::NotAttempted;
        }
    };

    let received = Received {
        kind,
        trace,
        command: &payload,
        delivered_count: delivered.delivered_count(),
    };
    let failure = match kind {
        CommandKind::Deliver => handle_deliver(pool, &received).await,
        CommandKind::Withdraw => handle_withdraw(pool, &received).await,
    };

    apply(delivered, outcome_for(failure)).await;
    match failure {
        None => Verdict::Written,
        Some(class) => Verdict::Failed(class),
    }
}

async fn handle_deliver(pool: &PgPool, received: &Received<'_>) -> Option<FailureClass> {
    let command = match validate(received.command) {
        Ok(command) => command,
        Err(rejection) => {
            let recipient_ids = traced_recipient_ids(received.command);
            let abandoned = Abandoned {
                received,
                reason: rejection.reason,
                detail: rejection.detail,
                sqlstate: None,
                source_event_id: traced_source_event_id(received.command),
                recipient_ids: &recipient_ids,
            };
            return Some(abandon(pool, &abandoned).await);
        }
    };
    let trace = received.trace;
    match fan_out(pool, &command).await {
        Ok(FanOut::Written(written)) => {
            tracing::info!(
                source_event_id = %command.source_event_id,
                command_id = %trace.command_id,
                correlation_id = %trace.correlation_id,
                recipients = command.recipient_ids.len(),
                written,
                "deliver command fanned out"
            );
            None
        }
        Ok(FanOut::SourceEventWithdrawn) => {
            tracing::info!(
                source_event_id = %command.source_event_id,
                command_id = %trace.command_id,
                correlation_id = %trace.correlation_id,
                recipients = command.recipient_ids.len(),
                "deliver command for a withdrawn source event, nothing created"
            );
            None
        }
        Err(error) => Some(
            triage(
                pool,
                received,
                Some(command.source_event_id),
                &command.recipient_ids,
                &error,
            )
            .await,
        ),
    }
}

async fn handle_withdraw(pool: &PgPool, received: &Received<'_>) -> Option<FailureClass> {
    let command = match validate_withdraw(received.command) {
        Ok(command) => command,
        Err(rejection) => {
            let abandoned = Abandoned {
                received,
                reason: rejection.reason,
                detail: rejection.detail,
                sqlstate: None,
                source_event_id: traced_source_event_id(received.command),
                recipient_ids: &[],
            };
            return Some(abandon(pool, &abandoned).await);
        }
    };
    let trace = received.trace;
    match withdraw(pool, command.source_event_id, &trace).await {
        Ok(withdrawal) => {
            tracing::info!(
                source_event_id = %command.source_event_id,
                command_id = %trace.command_id,
                correlation_id = %trace.correlation_id,
                first_withdrawal = withdrawal.first_withdrawal,
                deleted = withdrawal.deleted,
                "withdraw command applied"
            );
            None
        }
        Err(error) => {
            Some(triage(pool, received, Some(command.source_event_id), &[], &error).await)
        }
    }
}

fn validate_withdraw(payload: &Value) -> Result<WithdrawNotification, Rejection> {
    serde_json::from_value(payload.clone()).map_err(|error| Rejection {
        reason: DeadLetterReason::PayloadShapeRejected,
        detail: error.to_string(),
    })
}

fn validate(payload: &Value) -> Result<DeliverNotification, Rejection> {
    let raw: RawDeliver = serde_json::from_value(payload.clone()).map_err(|error| Rejection {
        reason: DeadLetterReason::PayloadShapeRejected,
        detail: error.to_string(),
    })?;
    let link = match raw.link {
        Some(candidate) => Some(RelativeLink::parse(candidate).map_err(|error| Rejection {
            reason: DeadLetterReason::RelativeLinkRejected,
            detail: error.to_string(),
        })?),
        None => None,
    };
    if raw.recipient_ids.is_empty() {
        return Err(Rejection {
            reason: DeadLetterReason::NoRecipients,
            detail: "the command names no recipient".to_owned(),
        });
    }
    if raw.template.trim().is_empty() {
        return Err(Rejection {
            reason: DeadLetterReason::TemplateRejected,
            detail: "the template is empty".to_owned(),
        });
    }
    if let Some(offending) = raw.template.chars().find(|c| c.is_control()) {
        return Err(Rejection {
            reason: DeadLetterReason::TemplateRejected,
            detail: format!(
                "the template carries the control character U+{:04X}",
                offending as u32
            ),
        });
    }
    Ok(DeliverNotification {
        source_event_id: raw.source_event_id,
        recipient_ids: raw.recipient_ids,
        template: raw.template,
        payload: raw.payload,
        link,
    })
}

fn traced_source_event_id(payload: &Value) -> Option<Uuid> {
    payload
        .get("source_event_id")?
        .as_str()
        .and_then(|value| Uuid::parse_str(value).ok())
}

fn traced_recipient_ids(payload: &Value) -> Vec<Uuid> {
    payload
        .get("recipient_ids")
        .and_then(Value::as_array)
        .map(|ids| {
            ids.iter()
                .filter_map(Value::as_str)
                .filter_map(|id| Uuid::parse_str(id).ok())
                .collect()
        })
        .unwrap_or_default()
}

async fn triage(
    pool: &PgPool,
    received: &Received<'_>,
    source_event_id: Option<Uuid>,
    recipient_ids: &[Uuid],
    error: &sqlx::Error,
) -> FailureClass {
    let sqlstate = sqlstate_of(error);
    match classify(error) {
        FailureClass::Transient => {
            tracing::error!(
                %error,
                command_type = received.kind.command_type(),
                source_event_id = ?source_event_id,
                command_id = %received.trace.command_id,
                correlation_id = %received.trace.correlation_id,
                delivered_count = ?received.delivered_count,
                ?sqlstate,
                "storage write failing, commands held for redelivery"
            );
            FailureClass::Transient
        }
        FailureClass::Poison => {
            let abandoned = Abandoned {
                received,
                reason: DeadLetterReason::StorageRejected,
                detail: error.to_string(),
                sqlstate: sqlstate.as_deref(),
                source_event_id,
                recipient_ids,
            };
            abandon(pool, &abandoned).await
        }
    }
}

async fn abandon(pool: &PgPool, abandoned: &Abandoned<'_>) -> FailureClass {
    let received = abandoned.received;
    match record_dead_letter(pool, abandoned).await {
        Ok(Some(dead_letter_id)) => {
            counter!(DEAD_LETTERS_TOTAL, "reason" => abandoned.reason.as_str()).increment(1);
            tracing::error!(
                command_type = received.kind.command_type(),
                reason = abandoned.reason.as_str(),
                detail = abandoned.detail,
                source_event_id = ?abandoned.source_event_id,
                command_id = %received.trace.command_id,
                correlation_id = %received.trace.correlation_id,
                recipients = abandoned.recipient_ids.len(),
                delivered_count = ?received.delivered_count,
                sqlstate = ?abandoned.sqlstate,
                %dead_letter_id,
                "permanently invalid command, recorded as a dead letter and terminated"
            );
            FailureClass::Poison
        }
        Ok(None) => {
            tracing::error!(
                command_type = received.kind.command_type(),
                reason = abandoned.reason.as_str(),
                detail = abandoned.detail,
                source_event_id = ?abandoned.source_event_id,
                command_id = %received.trace.command_id,
                correlation_id = %received.trace.correlation_id,
                delivered_count = ?received.delivered_count,
                sqlstate = ?abandoned.sqlstate,
                "permanently invalid command already on the ledger, terminating the redelivered frame"
            );
            FailureClass::Poison
        }
        Err(ledger_error) => {
            counter!(LEDGER_FAILURES_TOTAL).increment(1);
            tracing::error!(
                %ledger_error,
                command_type = received.kind.command_type(),
                reason = abandoned.reason.as_str(),
                detail = abandoned.detail,
                source_event_id = ?abandoned.source_event_id,
                command_id = %received.trace.command_id,
                correlation_id = %received.trace.correlation_id,
                sqlstate = ?abandoned.sqlstate,
                "dead-letter ledger unavailable, holding the command on the stream rather than dropping it untraced"
            );
            FailureClass::Transient
        }
    }
}

async fn record_dead_letter(
    pool: &PgPool,
    abandoned: &Abandoned<'_>,
) -> Result<Option<Uuid>, sqlx::Error> {
    let received = abandoned.received;
    let trace = received.trace;
    let id = Uuid::now_v7();
    let raw = serde_json::to_vec(received.command).expect("a decoded payload re-serializes");
    let recorded = sqlx::query(
        "INSERT INTO dead_letters
             (id, command_id, command_type, source_event_id, recipient_ids, command, reason,
              sqlstate, correlation_id, causation_id, actor_kind, actor_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         ON CONFLICT (command_id) DO NOTHING
         RETURNING id",
    )
    .bind(id)
    .bind(trace.command_id)
    .bind(received.kind.command_type())
    .bind(abandoned.source_event_id)
    .bind(abandoned.recipient_ids)
    .bind(raw)
    .bind(abandoned.reason.as_str())
    .bind(abandoned.sqlstate)
    .bind(trace.correlation_id)
    .bind(trace.causation_id)
    .bind(trace.actor_kind)
    .bind(trace.actor_id)
    .fetch_optional(pool)
    .await?
    .map(|row| row.get("id"));
    Ok(recorded)
}

pub async fn purge_dead_letters(pool: PgPool, mut shutdown: watch::Receiver<bool>) {
    let mut ticks = tokio::time::interval(PURGE_INTERVAL);
    loop {
        tokio::select! {
            biased;
            _ = shutdown.changed() => break,
            _ = ticks.tick() => match delete_expired_dead_letters(&pool).await {
                Ok(purged) => {
                    counter!(PURGE_PASSES_TOTAL).increment(1);
                    counter!(DEAD_LETTERS_PURGED_TOTAL).increment(purged);
                    tracing::info!(
                        purged,
                        retention_days = DEAD_LETTER_RETENTION_DAYS,
                        "dead-letter retention pass completed"
                    );
                }
                Err(error) => {
                    counter!(PURGE_FAILURES_TOTAL).increment(1);
                    tracing::error!(
                        %error,
                        retention_days = DEAD_LETTER_RETENTION_DAYS,
                        "dead-letter retention pass failed, retrying at the next tick — the ledger keeps rows past their retention until it succeeds"
                    );
                }
            },
        }
    }
}

async fn delete_expired_dead_letters(pool: &PgPool) -> Result<u64, sqlx::Error> {
    let deleted = sqlx::query(
        "DELETE FROM dead_letters WHERE recorded_at < now() - make_interval(days => $1)",
    )
    .bind(DEAD_LETTER_RETENTION_DAYS)
    .execute(pool)
    .await?;
    Ok(deleted.rows_affected())
}

fn outcome_for(failure: Option<FailureClass>) -> MessageOutcome {
    match failure {
        None => MessageOutcome::Ack,
        Some(FailureClass::Transient) => MessageOutcome::Nak(Some(NAK_DELAY)),
        Some(FailureClass::Poison) => MessageOutcome::Term,
    }
}

fn outcome_for_undecodable_envelope() -> MessageOutcome {
    MessageOutcome::Nak(Some(UNDECODABLE_NAK_DELAY))
}

fn classify(error: &sqlx::Error) -> FailureClass {
    match error {
        sqlx::Error::Database(database_error) => {
            classify_sqlstate(database_error.code().as_deref())
        }
        _ => FailureClass::Transient,
    }
}

fn sqlstate_of(error: &sqlx::Error) -> Option<String> {
    match error {
        sqlx::Error::Database(database_error) => {
            database_error.code().map(|code| code.into_owned())
        }
        _ => None,
    }
}

fn classify_sqlstate(sqlstate: Option<&str>) -> FailureClass {
    match sqlstate {
        Some(code)
            if PERMANENTLY_INVALID_SQLSTATE_CLASSES
                .iter()
                .any(|class| code.starts_with(class)) =>
        {
            FailureClass::Poison
        }
        _ => FailureClass::Transient,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FanOut {
    Written(usize),
    SourceEventWithdrawn,
}

async fn fan_out(pool: &PgPool, command: &DeliverNotification) -> Result<FanOut, sqlx::Error> {
    let mut tx = pool.begin().await?;
    if gate_delivery(&mut tx, command.source_event_id).await? == DeliveryGate::Withdrawn {
        tx.rollback().await?;
        return Ok(FanOut::SourceEventWithdrawn);
    }
    let written = insert_notifications(
        &mut tx,
        command.source_event_id,
        &command.recipient_ids,
        &command.template,
        &command.payload,
        command.link.as_ref(),
    )
    .await?;
    tx.commit().await?;
    Ok(FanOut::Written(written))
}

async fn apply(delivered: Delivered<IntegrationCommand<Value>>, outcome: MessageOutcome) {
    let result = match outcome {
        MessageOutcome::Ack => delivered.ack().await,
        MessageOutcome::Nak(delay) => delivered.nak(delay).await,
        MessageOutcome::Term => delivered.term().await,
        other => {
            tracing::error!(?other, "unexpected message outcome, NAKing");
            delivered.nak(Some(NAK_DELAY)).await
        }
    };
    if let Err(error) = result {
        tracing::error!(%error, ?outcome, "failed to settle message");
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IntakeError {
    #[error("intake consumer unavailable: {0}")]
    Consumer(#[from] FabricError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn wire(link: Value) -> Value {
        json!({
            "source_event_id": "0196a000-0000-7000-8000-000000000001",
            "recipient_ids": ["0196a000-0000-7000-8000-000000000002"],
            "template": "meeting_scheduled",
            "payload": {"meeting_id": "m-1"},
            "link": link,
        })
    }

    #[test]
    fn a_successful_fan_out_acks() {
        assert_eq!(outcome_for(None), MessageOutcome::Ack);
    }

    #[test]
    fn a_transient_failure_naks_for_redelivery_and_is_never_terminated() {
        assert_eq!(
            outcome_for(Some(FailureClass::Transient)),
            MessageOutcome::Nak(Some(NAK_DELAY)),
            "a storage outage holds the command on the stream, whatever the delivery count"
        );
    }

    #[test]
    fn a_permanently_invalid_write_is_terminated_as_poison() {
        assert_eq!(
            outcome_for(Some(FailureClass::Poison)),
            MessageOutcome::Term
        );
    }

    #[test]
    fn an_undecodable_envelope_is_held_never_terminated() {
        assert_eq!(
            outcome_for_undecodable_envelope(),
            MessageOutcome::Nak(Some(UNDECODABLE_NAK_DELAY)),
            "no frame is destroyed without a committed ledger row, and an envelope we cannot read \
             carries no id to record"
        );
    }

    #[test]
    fn an_unreadable_frame_is_retried_far_more_slowly_than_a_held_one() {
        assert!(
            UNDECODABLE_NAK_DELAY >= NAK_DELAY * 30,
            "nothing about an unreadable frame changes between two attempts, so its redelivery \
             is pure loop and log cost — it must not share the delay tuned for an outage clearing"
        );
    }

    #[test]
    fn a_valid_command_survives_the_permissive_decode_unchanged() {
        let command = validate(&wire(json!("/meetings/m-1"))).expect("the frame is valid");
        assert_eq!(
            command.source_event_id.to_string(),
            "0196a000-0000-7000-8000-000000000001"
        );
        assert_eq!(command.recipient_ids.len(), 1);
        assert_eq!(command.template, "meeting_scheduled");
        assert_eq!(command.payload, json!({"meeting_id": "m-1"}));
        assert_eq!(
            command.link.map(|link| link.as_str().to_owned()),
            Some("/meetings/m-1".to_owned())
        );
    }

    #[test]
    fn an_out_of_domain_link_is_a_traceable_rejection_not_a_decode_failure() {
        for unsafe_link in ["https://evil.com", "//evil.com", "javascript:alert(1)", ""] {
            let rejection = validate(&wire(json!(unsafe_link)))
                .err()
                .unwrap_or_else(|| panic!("{unsafe_link:?} must be refused"));
            assert_eq!(
                rejection.reason,
                DeadLetterReason::RelativeLinkRejected,
                "the refusal must name the link, so the ledger row says why: {unsafe_link:?}"
            );
        }
    }

    fn wire_template(template: Value) -> Value {
        json!({
            "source_event_id": "0196a000-0000-7000-8000-000000000001",
            "recipient_ids": ["0196a000-0000-7000-8000-000000000002"],
            "template": template,
            "payload": {},
        })
    }

    #[test]
    fn a_template_no_renderer_could_key_on_is_refused_before_the_write() {
        // The NUL is the one PostgreSQL itself refuses (SQLSTATE 22021, the
        // abandonment this rule replaces); the rest of the control range and the
        // empty template are refused with it, because a rendering key made of
        // nothing, or carrying a newline, is a producer bug either way and the
        // ledger owes it the same named reason rather than a storage accident.
        for unusable in [
            "",
            "   ",
            "\t",
            "poison\u{0}template",
            "line\nbreak",
            "bell\u{7}",
        ] {
            let rejection = validate(&wire_template(json!(unusable)))
                .err()
                .unwrap_or_else(|| panic!("{unusable:?} must be refused"));
            assert_eq!(
                rejection.reason,
                DeadLetterReason::TemplateRejected,
                "a clean refusal beats an abandonment on the write: {unusable:?}"
            );
        }
    }

    #[test]
    fn a_template_that_merely_looks_unusual_is_still_accepted() {
        for accepted in [
            "meeting_scheduled",
            "meeting.scheduled.v2",
            "réunion_planifiée",
            "会議",
            "  padded_but_not_empty  ",
        ] {
            let command = validate(&wire_template(json!(accepted)))
                .unwrap_or_else(|error| panic!("{accepted:?} must be accepted: {error:?}"));
            assert_eq!(
                command.template, accepted,
                "the intake refuses a key nothing could render, it does not police naming"
            );
        }
    }

    #[test]
    fn a_payload_the_contract_does_not_describe_is_a_traceable_rejection() {
        for shape in [
            json!({"recipient_ids": [], "template": "t", "payload": {}}),
            json!({"source_event_id": "not-a-uuid", "recipient_ids": [], "template": "t", "payload": {}}),
            json!({"source_event_id": "0196a000-0000-7000-8000-000000000001", "recipient_ids": ["nope"], "template": "t", "payload": {}}),
            json!({"source_event_id": "0196a000-0000-7000-8000-000000000001", "recipient_ids": [], "template": 42, "payload": {}}),
            json!("a bare string"),
        ] {
            let rejection = validate(&shape)
                .err()
                .unwrap_or_else(|| panic!("{shape} must be refused"));
            assert_eq!(rejection.reason, DeadLetterReason::PayloadShapeRejected);
        }
    }

    #[test]
    fn a_command_naming_no_recipient_is_recorded_rather_than_silently_acked() {
        let empty = json!({
            "source_event_id": "0196a000-0000-7000-8000-000000000001",
            "recipient_ids": [],
            "template": "meeting_scheduled",
            "payload": {},
        });
        let rejection = validate(&empty).expect_err("a producer bug, not a no-op");
        assert_eq!(rejection.reason, DeadLetterReason::NoRecipients);
    }

    #[test]
    fn a_valid_withdraw_names_its_source_event() {
        let command = validate_withdraw(&json!({
            "source_event_id": "0196a000-0000-7000-8000-000000000001",
        }))
        .expect("the frame is valid");
        assert_eq!(
            command.source_event_id.to_string(),
            "0196a000-0000-7000-8000-000000000001"
        );
    }

    #[test]
    fn a_withdraw_the_contract_does_not_describe_is_a_traceable_rejection() {
        for shape in [
            json!({}),
            json!({"source_event_id": "not-a-uuid"}),
            json!({"source_event_id": null}),
            json!({"source_event_id": 7}),
            json!("a bare string"),
        ] {
            let rejection = validate_withdraw(&shape)
                .err()
                .unwrap_or_else(|| panic!("{shape} must be refused"));
            assert_eq!(rejection.reason, DeadLetterReason::PayloadShapeRejected);
        }
    }

    #[test]
    fn a_refused_withdraw_still_yields_its_source_event_for_the_ledger() {
        let refused =
            json!({"source_event_id": "0196a000-0000-7000-8000-000000000001", "extra": 1});
        assert_eq!(
            traced_source_event_id(&refused).map(|id| id.to_string()),
            Some("0196a000-0000-7000-8000-000000000001".to_owned())
        );
        assert!(traced_recipient_ids(&refused).is_empty());
    }

    #[test]
    fn the_ledger_names_each_command_by_its_contract_command_type() {
        assert_eq!(
            CommandKind::Deliver.command_type(),
            br_notifier_contract::deliver_command_type()
        );
        assert_eq!(
            CommandKind::Withdraw.command_type(),
            br_notifier_contract::withdraw_command_type()
        );
    }

    #[test]
    fn the_deliver_durable_keeps_its_1_0_name_and_withdraw_gets_its_own() {
        assert_eq!(
            DELIVER_DURABLE, "svc-notifier",
            "renaming the deliver durable would replay or skip every deliver command on upgrade"
        );
        assert_ne!(WITHDRAW_DURABLE, DELIVER_DURABLE);
    }

    #[test]
    fn every_ledger_reason_has_a_stable_code() {
        for (reason, code) in [
            (
                DeadLetterReason::PayloadShapeRejected,
                "payload_shape_rejected",
            ),
            (
                DeadLetterReason::RelativeLinkRejected,
                "relative_link_rejected",
            ),
            (DeadLetterReason::NoRecipients, "no_recipients"),
            (DeadLetterReason::TemplateRejected, "template_rejected"),
            (DeadLetterReason::StorageRejected, "storage_rejected"),
        ] {
            assert_eq!(reason.as_str(), code);
        }
    }

    #[test]
    fn every_actor_kind_has_a_stable_ledger_label() {
        let id = Uuid::now_v7();
        assert_eq!(actor_kind(&Actor::Human(id.into())), "human");
        assert_eq!(actor_kind(&Actor::Service(id.into())), "service");
    }

    #[test]
    fn a_rejected_frame_still_yields_the_ids_the_ledger_needs() {
        let refused = wire(json!("https://evil.com"));
        assert_eq!(
            traced_source_event_id(&refused).map(|id| id.to_string()),
            Some("0196a000-0000-7000-8000-000000000001".to_owned())
        );
        assert_eq!(traced_recipient_ids(&refused).len(), 1);
    }

    #[test]
    fn unreadable_ids_never_block_the_ledger_row() {
        let mangled = json!({"source_event_id": 7, "recipient_ids": ["nope", 3]});
        assert_eq!(traced_source_event_id(&mangled), None);
        assert!(traced_recipient_ids(&mangled).is_empty());
        assert_eq!(traced_source_event_id(&json!("scalar")), None);
        assert!(traced_recipient_ids(&json!("scalar")).is_empty());
    }

    #[test]
    fn only_a_data_or_constraint_sqlstate_is_poison() {
        for permanently_invalid in ["22P02", "22001", "23502", "23505", "23514"] {
            assert_eq!(
                classify_sqlstate(Some(permanently_invalid)),
                FailureClass::Poison,
                "sqlstate {permanently_invalid} can never succeed on retry"
            );
        }
    }

    #[test]
    fn every_other_sqlstate_is_transient_so_nothing_is_lost() {
        for recoverable in [
            "08006", "08001", "53300", "57P01", "40001", "42501", "XX000",
        ] {
            assert_eq!(
                classify_sqlstate(Some(recoverable)),
                FailureClass::Transient,
                "sqlstate {recoverable} must be retried, not dropped"
            );
        }
        assert_eq!(classify_sqlstate(None), FailureClass::Transient);
    }

    #[test]
    fn an_unreachable_database_is_transient_not_poison() {
        for unreachable in [
            sqlx::Error::PoolTimedOut,
            sqlx::Error::PoolClosed,
            sqlx::Error::Io(std::io::Error::other("connection refused")),
        ] {
            assert_eq!(
                classify(&unreachable),
                FailureClass::Transient,
                "{unreachable:?} must never terminate a delivery command"
            );
        }
    }

    #[test]
    fn the_transient_streak_counts_consecutive_failures_and_resets_on_an_answer() {
        let mut streak = 0;
        for expected in 1..=5 {
            streak = transient_streak_after(Verdict::Failed(FailureClass::Transient), streak);
            assert_eq!(streak, expected);
        }
        assert_eq!(
            transient_streak_after(Verdict::Written, streak),
            0,
            "a completed write ends the streak"
        );
        assert_eq!(
            transient_streak_after(Verdict::Failed(FailureClass::Poison), streak),
            0,
            "storage answered — it refused the row, which is not an outage"
        );
        assert_eq!(
            transient_streak_after(Verdict::NotAttempted, streak),
            streak,
            "a frame that never reached storage says nothing about it"
        );
    }
}
