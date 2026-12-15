use sqlx::{PgPool, Postgres, Row};
use uuid::Uuid;

use crate::intake::Trace;
use crate::notification::delete_source_event;

// Deliver and withdraw of one source event may run at the same time, on one
// replica or two. Under READ COMMITTED neither a constraint nor a NOT EXISTS
// closes the race: a withdraw whose DELETE runs while a deliver's INSERT is
// still uncommitted does not see those rows, and that deliver's check ran
// before the tombstone committed, so both commit and the notification
// survives its withdrawal. Both paths therefore take this transaction-scoped
// advisory lock on the source event as their first statement. The second
// transaction waits for the first to commit or roll back, and since READ
// COMMITTED gives each later statement a fresh snapshot, it then sees
// everything the first one wrote. The lock is released by the commit or
// rollback itself, so no exit path can leak it. Each transaction takes one
// lock only, so the lock cannot deadlock; a wait longer than the ingest
// pool's statement_timeout fails the statement, which the intake treats as
// transient and retries.
async fn serialize_source_event(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    source_event_id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(source_event_lock_key(source_event_id))
        .execute(&mut **tx)
        .await?;
    Ok(())
}

// Two source events that fold to the same key only wait for each other; they
// never share a decision, since every statement under the lock names its own
// source event.
fn source_event_lock_key(source_event_id: Uuid) -> i64 {
    let (high, low) = source_event_id.as_u64_pair();
    i64::from_ne_bytes((high ^ low).to_ne_bytes())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryGate {
    Open,
    Withdrawn,
}

// The deliver path's half of the protocol: lock first, then decide. The caller
// writes its notifications in the same transaction, after this returns `Open`.
pub async fn gate_delivery(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    source_event_id: Uuid,
) -> Result<DeliveryGate, sqlx::Error> {
    serialize_source_event(tx, source_event_id).await?;
    let withdrawn: bool = sqlx::query(
        "SELECT EXISTS (
             SELECT 1 FROM withdrawn_source_events WHERE source_event_id = $1
         ) AS withdrawn",
    )
    .bind(source_event_id)
    .fetch_one(&mut **tx)
    .await?
    .get("withdrawn");
    Ok(if withdrawn {
        DeliveryGate::Withdrawn
    } else {
        DeliveryGate::Open
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Withdrawal {
    pub first_withdrawal: bool,
    pub deleted: usize,
}

pub async fn withdraw(
    pool: &PgPool,
    source_event_id: Uuid,
    trace: &Trace,
) -> Result<Withdrawal, sqlx::Error> {
    let mut tx = pool.begin().await?;
    serialize_source_event(&mut tx, source_event_id).await?;
    let first_withdrawal = sqlx::query(
        "INSERT INTO withdrawn_source_events
             (source_event_id, command_id, correlation_id, actor_kind, actor_id)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (source_event_id) DO NOTHING
         RETURNING source_event_id",
    )
    .bind(source_event_id)
    .bind(trace.command_id)
    .bind(trace.correlation_id)
    .bind(trace.actor_kind)
    .bind(trace.actor_id)
    .fetch_optional(&mut *tx)
    .await?
    .is_some();
    let deleted = delete_source_event(&mut tx, source_event_id).await?;
    tx.commit().await?;
    Ok(Withdrawal {
        first_withdrawal,
        deleted: deleted.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::uuid;

    #[test]
    fn one_source_event_always_takes_the_same_lock() {
        let source_event_id = Uuid::now_v7();
        assert_eq!(
            source_event_lock_key(source_event_id),
            source_event_lock_key(source_event_id),
            "deliver and withdraw of one source event must contend on one key"
        );
    }

    #[test]
    fn the_lock_key_depends_on_both_halves_of_the_id() {
        let base = uuid!("0196a000-0000-7000-8000-000000000001");
        let other_high = uuid!("0196a000-0001-7000-8000-000000000001");
        let other_low = uuid!("0196a000-0000-7000-8000-000000000002");
        assert_ne!(
            source_event_lock_key(base),
            source_event_lock_key(other_high)
        );
        assert_ne!(
            source_event_lock_key(base),
            source_event_lock_key(other_low)
        );
    }

    #[test]
    fn distinct_source_events_spread_over_distinct_locks() {
        let keys: std::collections::HashSet<i64> = (0..10_000)
            .map(|_| source_event_lock_key(Uuid::now_v7()))
            .collect();
        assert_eq!(keys.len(), 10_000);
    }
}
