// Withdrawal scenarios (Notifier 1.1): a producer takes back the notifications
// of a source event, for every recipient, read or unread, and a withdrawn source
// event stays withdrawn.
//
// The command rides the new offer as the approved intent declares it — subject
// `integration.cmd.notifier.notification.withdraw.v1`, standard IntegrationCommand
// envelope, command_type "notification.withdraw", version 1, payload
// `{ "source_event_id": UUID }` — built in `tests/common` from that text, with no
// contract type to lean on (`TestStack::publish_withdraw*`).
//
// s33–s36 are the four registry tests, one each, in their order. s37–s39 pin
// what those gestures obviously imply: a delivery and its withdrawal racing each
// other, an undecodable frame on the withdraw subject, and the recipients a
// withdrawal does not concern.
//
// The channels each scenario walks:
//   session  — the recipient's open stream: a withdrawal arrives as the existing
//              NotificationsDeleted, naming that recipient's own ids only
//   list     — the recipient's own list (cursor walk) and unread count
//   storage  — the notifications table, read through the owner connection
//   ledger   — a withdrawal the intent calls "accepted" leaves no dead letter
// Notifier declares no integration event and no KV entry for a withdrawal, so
// the fourth channel carries nothing here, and nothing is asserted on it.
//
// Absence is proven with a fence, never a bare sleep. A marker notification is
// delivered to every watched recipient and then withdrawn; each session must
// hear the marker arrive and then leave. The intake handles each subject's
// commands in the order they were published, so once both halves of the marker
// are heard, every delivery and every withdrawal published before them has been
// handled, and whatever a session was told about them it was told first. A
// silence is "nothing heard before the marker". The fence leans on per-subject
// ordering on purpose: it is the guarantee a JetStream durable gives a
// sequential consumer, and the only one a black box can read.
mod common;

use std::collections::HashSet;
use std::time::Duration;

use br_notifier_contract::DeliverNotification;
use br_test_harness::{SseSubscription, verdict};
use common::*;
use serde_json::{Value, json};
use uuid::Uuid;

const FENCE_TEMPLATE: &str = "withdrawal_fence";

// A bound on what a fence will read before its marker: a session that never
// stops talking must fail the scenario, not loop it.
const MAX_EVENTS_BEFORE_A_FENCE: usize = 1024;

// A recipient and their open session, as a fence watches them.
type Watched<'a> = (Uuid, &'a mut SseSubscription);

// Closes a fence over the watched sessions and returns, per session, every
// event it was told before the marker.
async fn fence(ctx: &TestContext, watched: &mut [Watched<'_>]) -> Vec<Vec<Value>> {
    let marker = Uuid::now_v7();
    ctx.stack
        .publish_deliver(&DeliverNotification {
            source_event_id: marker,
            recipient_ids: watched.iter().map(|(recipient, _)| *recipient).collect(),
            template: FENCE_TEMPLATE.to_string(),
            payload: json!({"fence": marker}),
            link: None,
        })
        .await;

    let mut heard_before = Vec::with_capacity(watched.len());
    let mut marker_ids = Vec::with_capacity(watched.len());
    for (recipient, session) in watched.iter_mut() {
        let mut heard = Vec::new();
        let added = read_until(
            session,
            &mut heard,
            &format!("the fence's delivery reaching {recipient}'s session"),
            |event| {
                event["__typename"] == "NotificationAdded"
                    && event["notification"]["template"] == FENCE_TEMPLATE
                    && event["notification"]["payload"]["fence"] == json!(marker)
            },
        )
        .await;
        marker_ids.push(notifier_event(&added)["notification"]["id"].clone());
        heard_before.push(heard);
    }

    // the second half fences the withdraw subject, which the first cannot: a
    // delivery published after a withdrawal says nothing about whether that
    // withdrawal was handled
    ctx.stack.publish_withdraw(marker).await;
    for (((recipient, session), heard), marker_id) in watched
        .iter_mut()
        .zip(heard_before.iter_mut())
        .zip(&marker_ids)
    {
        read_until(
            session,
            heard,
            &format!(
                "the fence's own withdrawal, published on {WITHDRAW_SUBJECT}, reaching \
                 {recipient}'s session"
            ),
            |event| {
                event["__typename"] == "NotificationsDeleted" && event["ids"] == json!([marker_id])
            },
        )
        .await;
    }
    assert!(
        rows_of(ctx, marker).await.is_empty(),
        "the fence leaves nothing of itself in storage"
    );
    heard_before
}

async fn read_until(
    session: &mut SseSubscription,
    heard: &mut Vec<Value>,
    what: &str,
    is_marker: impl Fn(&Value) -> bool,
) -> Value {
    while heard.len() < MAX_EVENTS_BEFORE_A_FENCE {
        let Some(raw) = session.next_event(RECOVERY_TIMEOUT).await else {
            panic!(
                "{what}: nothing within {RECOVERY_TIMEOUT:?}, so the fence cannot close and no \
                 absence can be read behind it (heard before it: {heard:?})"
            );
        };
        if is_marker(notifier_event(&raw)) {
            return raw;
        }
        heard.push(raw);
    }
    panic!("{what}: {MAX_EVENTS_BEFORE_A_FENCE} events and still no marker: {heard:?}")
}

// The strict reading: nothing at all was told to any watched session before
// the fence closed.
async fn expect_silence_up_to_a_fence(ctx: &TestContext, watched: &mut [Watched<'_>], what: &str) {
    let heard = fence(ctx, watched).await;
    for ((recipient, _), heard) in watched.iter().zip(&heard) {
        assert!(
            heard.is_empty(),
            "{what}: {recipient}'s session was told {heard:?}"
        );
    }
}

async fn expect_added(session: &mut SseSubscription, what: &str) -> Value {
    let raw = session.expect_event(what, RECOVERY_TIMEOUT).await;
    let event = notifier_event(&raw);
    assert_eq!(event["__typename"], "NotificationAdded", "{what}: {raw}");
    event["notification"]["id"].clone()
}

async fn expect_withdrawn(session: &mut SseSubscription, id: Uuid, what: &str, timeout: Duration) {
    let raw = session.expect_event(what, timeout).await;
    let event = notifier_event(&raw);
    assert_eq!(
        event["__typename"], "NotificationsDeleted",
        "{what}: a withdrawal reaches a session as the existing deletion event: {raw}"
    );
    assert_eq!(
        event["ids"],
        json!([id]),
        "{what}: the event names this recipient's own notification, and only it: {raw}"
    );
}

async fn rows_of(ctx: &TestContext, source_event_id: Uuid) -> Vec<NotificationRecord> {
    ctx.stack
        .notification_rows()
        .await
        .into_iter()
        .filter(|row| row.source_event_id == source_event_id)
        .collect()
}

async fn notification_of(
    ctx: &TestContext,
    source_event_id: Uuid,
    recipient: Uuid,
) -> NotificationRecord {
    ctx.stack
        .rows_for(recipient)
        .await
        .into_iter()
        .find(|row| row.source_event_id == source_event_id)
        .unwrap_or_else(|| panic!("{recipient} holds a notification of {source_event_id}"))
}

async fn unread(ctx: &TestContext, recipient: Uuid) -> i64 {
    let count = ctx
        .instance
        .graphql(&make_passport(recipient), UNREAD_QUERY, json!({}))
        .await;
    ServiceInstance::unread_count(&count)
}

async fn listed(ctx: &TestContext, recipient: Uuid) -> Vec<String> {
    listed_ids(&ctx.instance, &make_passport(recipient)).await
}

// "Accepted", as the intent uses the word: not refused — no dead letter — and
// not held either: the intake counted no transient failure, read off /metrics
// the way s07c reads it.
async fn expect_accepted(ctx: &TestContext, what: &str) {
    assert!(
        ctx.stack.dead_letters().await.is_empty(),
        "{what}: accepted, not refused: {:?}",
        ctx.stack.dead_letters().await
    );
    expect_nothing_held(ctx, what).await;
}

async fn expect_nothing_held(ctx: &TestContext, what: &str) {
    assert_eq!(
        ctx.instance
            .metric_or_zero(TRANSIENT_FAILURES_TOTAL_METRIC, &[])
            .await,
        0.0,
        "{what}: nothing was held for redelivery"
    );
}

// Waits on one recipient's own rows, never on the table as a whole: a global
// count also counts rows the scenario is not waiting for.
async fn wait_for_own_rows(ctx: &TestContext, recipient: Uuid, expected: usize, what: &str) {
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                ctx.stack.rows_for(recipient).await.len() == expected
            })
            .await,
        "{what}: expected {expected} notification rows for {recipient}, got {}",
        ctx.stack.rows_for(recipient).await.len()
    );
}

// Registry test 1 — "A withdrawal removes the notification everywhere".
// Gesture: A producer notifies M and N of the same source event, and M of
// another one. M has read the first, N has not, and both have a session open.
// The producer withdraws the first source event: it leaves both lists and both
// open sessions at once, N's unread count falls by one, and nothing of it is
// left in storage. M's other notification is untouched.
#[tokio::test]
#[serial_test::serial]
async fn s33_a_withdrawal_removes_the_notification_everywhere() {
    let ctx = TestContext::setup().await;
    let (m, n) = (Uuid::now_v7(), Uuid::now_v7());

    // given: M and N have a session open before anything is delivered — the
    // deliveries below are what prove those sessions live
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut n_session = ctx.instance.subscribe(&make_passport(n)).await;

    // given: a producer notifies M and N of one source event, and M of another
    let first = deliver(&[m, n], "withdrawn_later", json!({"which": "first"}));
    let other = deliver(&[m], "kept", json!({"which": "other"}));
    let producer = Trace::fresh();
    ctx.stack
        .publish_deliver_envelope(Uuid::now_v7(), &first, producer)
        .await;
    ctx.stack
        .publish_deliver_envelope(Uuid::now_v7(), &other, producer)
        .await;
    wait_for_own_rows(&ctx, m, 2, "M's two deliveries").await;
    wait_for_own_rows(&ctx, n, 1, "N's one delivery").await;
    let m_first = notification_of(&ctx, first.source_event_id, m).await;
    let n_first = notification_of(&ctx, first.source_event_id, n).await;
    let m_other = notification_of(&ctx, other.source_event_id, m).await;

    let mut m_heard = HashSet::new();
    for _ in 0..2 {
        m_heard.insert(expect_added(&mut m_session, "M is told of both deliveries").await);
    }
    assert_eq!(
        m_heard,
        HashSet::from([json!(m_first.id), json!(m_other.id)])
    );
    assert_eq!(
        expect_added(&mut n_session, "N is told of the first delivery").await,
        json!(n_first.id)
    );

    // given: M has read the first notification, N has not
    let ack = ctx
        .instance
        .graphql(
            &make_passport(m),
            MARK_AS_READ,
            json!({"id": m_first.id.to_string()}),
        )
        .await;
    verdict::expect_ack(&ack, "M reads the first notification");
    let read = m_session
        .expect_event("M's read is announced", SSE_TIMEOUT)
        .await;
    assert_eq!(notifier_event(&read)["__typename"], "NotificationsRead");
    assert_eq!(notifier_event(&read)["ids"], json!([m_first.id]));
    assert_eq!(unread(&ctx, n).await, 1, "N has not read it");
    assert_eq!(
        unread(&ctx, m).await,
        1,
        "M's one unread notification is the other one"
    );

    // when: the first source event is withdrawn — by a producer other than the
    // one that delivered it, since any producer may withdraw and no ownership is
    // checked
    ctx.stack
        .publish_withdraw_envelope(Uuid::now_v7(), first.source_event_id, Trace::fresh())
        .await;

    // then: it leaves both open sessions at once, as the existing deletion
    // event — the read copy like the unread one, each session naming its own
    expect_withdrawn(
        &mut m_session,
        m_first.id,
        "M's session is told the withdrawal of a notification M had read",
        RECOVERY_TIMEOUT,
    )
    .await;
    expect_withdrawn(
        &mut n_session,
        n_first.id,
        "N's session is told the same withdrawal",
        SSE_TIMEOUT,
    )
    .await;

    // then: it leaves both lists; M's other notification stays listed
    assert_eq!(
        listed(&ctx, m).await,
        vec![m_other.id.to_string()],
        "only M's other notification is left"
    );
    assert_eq!(
        listed(&ctx, n).await,
        Vec::<String>::new(),
        "N's list is empty"
    );

    // then: N's unread count falls by one; M's never counted the read copy
    assert_eq!(unread(&ctx, n).await, 0, "N's unread count fell by one");
    assert_eq!(unread(&ctx, m).await, 1, "M's unread count did not move");

    // then: nothing of it is left in storage, for either recipient
    assert!(
        rows_of(&ctx, first.source_event_id).await.is_empty(),
        "no notification of the withdrawn source event is left, read or unread"
    );

    // then: M's other notification is untouched — same row, same content, unread
    let kept = notification_of(&ctx, other.source_event_id, m).await;
    assert_eq!(kept.id, m_other.id);
    assert_eq!(kept.template, m_other.template);
    assert_eq!(kept.payload, m_other.payload);
    assert_eq!(kept.created_at, m_other.created_at);
    assert_eq!(kept.read_at, None, "the other notification is still unread");

    // then: one withdrawal, one deletion event per session, nothing more
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut m_session), (n, &mut n_session)],
        "the withdrawal is announced once",
    )
    .await;
}

// Registry test 2 — "A withdrawal that arrives first wins".
// Gesture: A producer withdraws a source event Notifier has never seen, then the
// request to deliver it arrives: no recipient gets a notification, and no
// session is told anything.
#[tokio::test]
#[serial_test::serial]
async fn s34_a_withdrawal_that_arrives_first_wins() {
    let ctx = TestContext::setup().await;
    let (m, n) = (Uuid::now_v7(), Uuid::now_v7());

    // given: both recipients have a session open — the first fence below is
    // what proves them live
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut n_session = ctx.instance.subscribe(&make_passport(n)).await;
    let late = deliver(&[m, n], "arrives_too_late", json!({}));

    // when: a producer withdraws a source event Notifier has never seen
    ctx.stack.publish_withdraw(late.source_event_id).await;

    // then: the withdrawal is handled before the delivery is even sent — the
    // fence's own withdrawal comes after it on the same subject — and it is
    // announced to nobody
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut m_session), (n, &mut n_session)],
        "withdrawing a source event never delivered announces nothing",
    )
    .await;

    // then: it is accepted — neither refused nor held
    expect_accepted(&ctx, "a withdrawal of an unknown source event").await;

    // when: the request to deliver it arrives
    ctx.stack.publish_deliver(&late).await;

    // then: no session is told anything
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut m_session), (n, &mut n_session)],
        "a delivery arriving after its withdrawal announces nothing",
    )
    .await;
    expect_nothing_held(&ctx, "a delivery arriving after its withdrawal").await;

    // then: no recipient gets a notification — not in storage, not listed, not
    // counted
    assert!(
        rows_of(&ctx, late.source_event_id).await.is_empty(),
        "the withdrawn source event creates nothing for anyone"
    );
    for recipient in [m, n] {
        assert_eq!(listed(&ctx, recipient).await, Vec::<String>::new());
        assert_eq!(unread(&ctx, recipient).await, 0);
    }
}

// Registry test 3 — "Withdrawing twice changes nothing".
// Gesture: The same withdrawal is sent twice. The second one is accepted,
// announces nothing, and a replay of the original delivery still creates
// nothing.
#[tokio::test]
#[serial_test::serial]
async fn s35_withdrawing_twice_changes_nothing() {
    let ctx = TestContext::setup().await;
    let m = Uuid::now_v7();
    let mut session = ctx.instance.subscribe(&make_passport(m)).await;

    // given: a delivered notification, withdrawn once
    let command = deliver(&[m], "withdrawn_twice", json!({}));
    let (delivery_id, producer) = (Uuid::now_v7(), Trace::fresh());
    ctx.stack
        .publish_deliver_envelope(delivery_id, &command, producer)
        .await;
    expect_added(&mut session, "the delivery").await;
    let delivered = notification_of(&ctx, command.source_event_id, m).await;
    let (withdrawal_id, withdrawer) = (Uuid::now_v7(), Trace::fresh());
    ctx.stack
        .publish_withdraw_envelope(withdrawal_id, command.source_event_id, withdrawer)
        .await;
    expect_withdrawn(
        &mut session,
        delivered.id,
        "the first withdrawal",
        RECOVERY_TIMEOUT,
    )
    .await;

    // when: the same withdrawal is sent a second time — the very same frame
    ctx.stack
        .publish_withdraw_envelope(withdrawal_id, command.source_event_id, withdrawer)
        .await;

    // then: it announces nothing
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "the second withdrawal announces nothing",
    )
    .await;

    // then: it is accepted — neither refused nor held
    expect_accepted(&ctx, "the same withdrawal sent again").await;

    // when: the source event is withdrawn once more, by another producer's
    // command of its own — a fresh command id, the same source event
    ctx.stack
        .publish_withdraw_envelope(Uuid::now_v7(), command.source_event_id, Trace::fresh())
        .await;

    // then: the same holds — nothing announced, accepted
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "another producer's withdrawal of the same source event announces nothing",
    )
    .await;
    expect_accepted(
        &ctx,
        "another producer's withdrawal of the same source event",
    )
    .await;

    // when: the original delivery is replayed — the very same frame
    ctx.stack
        .publish_deliver_envelope(delivery_id, &command, producer)
        .await;

    // then: it still creates nothing — no announcement, no row, no list entry,
    // no unread count
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "a replayed delivery of a withdrawn source event announces nothing",
    )
    .await;
    assert!(
        rows_of(&ctx, command.source_event_id).await.is_empty(),
        "the replay recreated the withdrawn notification"
    );
    assert_eq!(listed(&ctx, m).await, Vec::<String>::new());
    assert_eq!(unread(&ctx, m).await, 0);
    expect_nothing_held(&ctx, "the replayed delivery").await;
}

// Implied by "A withdrawn source event stays withdrawn: a request to deliver
// it, late or replayed, creates nothing" — for a source event that was
// delivered first, and for a late request naming a recipient the first one
// did not.
#[tokio::test]
#[serial_test::serial]
async fn s40_a_withdrawn_source_event_stays_withdrawn() {
    let ctx = TestContext::setup().await;
    let (m, p) = (Uuid::now_v7(), Uuid::now_v7());
    // M's session is proven live by the delivery below, P's by the fence
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut p_session = ctx.instance.subscribe(&make_passport(p)).await;

    // given: D is delivered to M, heard, then withdrawn once, heard
    let delivery = deliver(&[m], "stays_withdrawn", json!({}));
    let (delivery_id, producer) = (Uuid::now_v7(), Trace::fresh());
    ctx.stack
        .publish_deliver_envelope(delivery_id, &delivery, producer)
        .await;
    expect_added(&mut m_session, "the delivery").await;
    let delivered = notification_of(&ctx, delivery.source_event_id, m).await;
    ctx.stack.publish_withdraw(delivery.source_event_id).await;
    expect_withdrawn(
        &mut m_session,
        delivered.id,
        "the withdrawal",
        RECOVERY_TIMEOUT,
    )
    .await;

    // when: D is replayed — the very same frame
    ctx.stack
        .publish_deliver_envelope(delivery_id, &delivery, producer)
        .await;

    // when: a late request delivers the same source event under a fresh
    // command id, naming M and a recipient P the first one did not
    let late = DeliverNotification {
        recipient_ids: vec![m, p],
        ..delivery.clone()
    };
    ctx.stack
        .publish_deliver_envelope(Uuid::now_v7(), &late, Trace::fresh())
        .await;

    // when: D is replayed once more
    ctx.stack
        .publish_deliver_envelope(delivery_id, &delivery, producer)
        .await;

    // then: none of them announces anything to M or to P
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut m_session), (p, &mut p_session)],
        "a withdrawn source event delivered again, late or replayed",
    )
    .await;

    // then: none of them creates anything — no row, no list entry, no count
    assert!(
        rows_of(&ctx, delivery.source_event_id).await.is_empty(),
        "a withdrawn source event stays withdrawn, for a new recipient too"
    );
    for recipient in [m, p] {
        assert_eq!(listed(&ctx, recipient).await, Vec::<String>::new());
        assert_eq!(unread(&ctx, recipient).await, 0);
    }
    expect_nothing_held(&ctx, "the late and replayed deliveries").await;
}

// How long a paused storage may take to show a held attempt on /metrics: one
// pool-acquire timeout plus a NAK delay, with room to spare. It bounds a hang;
// it is not the thing under test.
const HELD_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(90);

// Registry test 4 — "A storage outage delays a withdrawal, never loses it".
// Gesture: Storage goes down, a producer withdraws a delivered source event,
// storage comes back: the notification disappears from the recipient's list and
// open session without anyone sending the request again.
#[tokio::test]
#[serial_test::serial]
async fn s36_a_storage_outage_delays_a_withdrawal_never_loses_it() {
    let ctx = TestContext::setup().await;
    let m = Uuid::now_v7();
    let mut session = ctx.instance.subscribe(&make_passport(m)).await;

    // given: a delivered notification, listed and unread
    let command = deliver(&[m], "outlives_the_outage", json!({}));
    ctx.stack.publish_deliver(&command).await;
    expect_added(&mut session, "the delivery").await;
    let delivered = notification_of(&ctx, command.source_event_id, m).await;
    assert_eq!(listed(&ctx, m).await, vec![delivered.id.to_string()]);
    assert_eq!(unread(&ctx, m).await, 1);

    // given: nothing has been held so far, so the count read below is the
    // withdrawal's own
    expect_nothing_held(&ctx, "before the outage").await;

    // when: storage goes down, and a producer withdraws the source event while
    // it is down — and storage stays down until the intake has actually tried
    // and been held, never for a fixed time that may end before the attempt
    let paused = PausedPostgres::pause();
    ctx.stack.publish_withdraw(command.source_event_id).await;
    let held = br_test_harness::wait_until(HELD_ATTEMPT_TIMEOUT, || async {
        ctx.instance
            .metric_or_zero(TRANSIENT_FAILURES_TOTAL_METRIC, &[])
            .await
            >= 1.0
    })
    .await;
    assert!(
        held,
        "the withdrawal must be attempted and held while storage is down; logs:\n{}",
        ctx.instance.logs()
    );

    // when: storage comes back — and nobody sends the withdrawal again
    drop(paused);

    // then: the open session is told
    expect_withdrawn(
        &mut session,
        delivered.id,
        "the withdrawal held through the outage reaches the open session",
        RECOVERY_TIMEOUT,
    )
    .await;

    // then: the notification has left the list, the unread count and storage
    assert_eq!(listed(&ctx, m).await, Vec::<String>::new());
    assert_eq!(unread(&ctx, m).await, 0);
    assert!(
        rows_of(&ctx, command.source_event_id).await.is_empty(),
        "the withdrawal is applied in storage once it answers again"
    );

    // then: the redeliveries the outage caused announce nothing more
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "a withdrawal redelivered across an outage is announced once",
    )
    .await;

    // then: a delayed withdrawal is not an abandoned one
    assert!(
        ctx.stack.dead_letters().await.is_empty(),
        "an outage delays a withdrawal, it never abandons it: {:?}",
        ctx.stack.dead_letters().await
    );

    // then: the hold is over, and the gauge says so
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                ctx.instance
                    .metric_or_zero(CONSECUTIVE_TRANSIENT_FAILURES_METRIC, &[])
                    .await
                    == 0.0
            })
            .await,
        "the consecutive-failures gauge must fall back to zero once the withdrawal lands, \
         still at {}",
        ctx.instance
            .metric_or_zero(CONSECUTIVE_TRANSIENT_FAILURES_METRIC, &[])
            .await
    );
}

// Enough source events for both orders to be handled many times over, whatever
// the intake does with two subjects at once.
const RACED_SOURCE_EVENTS: usize = 50;

// Folds what a session was told into the inbox a client would hold. A deletion
// of an id the session does not hold is ignored, as a client ignores it: the
// fan-out re-reads an added row before announcing it and stays silent when the
// row is already gone, so a session may hear the deletion alone. What a client
// could not fold fails: an id announced twice, or announced after its deletion.
fn fold_to_inbox(heard: &[Value], what: &str) -> Vec<Value> {
    let mut inbox: Vec<Value> = Vec::new();
    let mut ever_added: HashSet<Value> = HashSet::new();
    let mut ever_deleted: HashSet<Value> = HashSet::new();
    for raw in heard {
        let event = notifier_event(raw);
        match event["__typename"].as_str() {
            Some("NotificationAdded") => {
                let id = event["notification"]["id"].clone();
                assert!(
                    !ever_deleted.contains(&id),
                    "{what}: {id} was announced after its deletion — a client folding the \
                     stream would hold a withdrawn notification forever"
                );
                assert!(
                    ever_added.insert(id.clone()),
                    "{what}: {id} was announced twice"
                );
                inbox.push(id);
            }
            Some("NotificationsDeleted") => {
                for id in event["ids"]
                    .as_array()
                    .unwrap_or_else(|| panic!("{what}: a deletion carries ids: {raw}"))
                {
                    ever_deleted.insert(id.clone());
                    inbox.retain(|held| held != id);
                }
            }
            _ => panic!("{what}: nothing else may be told during the race: {raw}"),
        }
    }
    inbox
}

// Publishes, for each of `rounds` source events, the delivery to M and N and
// its withdrawal back to back — half delivery first, half withdrawal first —
// without waiting for either to be handled.
async fn race(ctx: &TestContext, m: Uuid, n: Uuid, rounds: usize) -> Vec<Uuid> {
    let mut raced = Vec::with_capacity(rounds);
    for round in 0..rounds {
        let command = deliver(&[m, n], "raced", json!({"round": round}));
        if round % 2 == 0 {
            ctx.stack.publish_deliver(&command).await;
            ctx.stack.publish_withdraw(command.source_event_id).await;
        } else {
            ctx.stack.publish_withdraw(command.source_event_id).await;
            ctx.stack.publish_deliver(&command).await;
        }
        raced.push(command.source_event_id);
    }
    raced
}

// The race's verdict, once every raced command has been handled: what each
// session was told folds to an empty inbox, and nothing is left in storage or
// for either recipient.
async fn expect_the_race_left_nothing(
    ctx: &TestContext,
    recipients: [Uuid; 2],
    heard: &[Vec<Value>],
    raced: &[Uuid],
) {
    for (recipient, heard) in recipients.into_iter().zip(heard) {
        let left = fold_to_inbox(heard, &format!("{recipient}'s session"));
        assert!(
            left.is_empty(),
            "{recipient}'s session still holds {left:?} after the race (told {heard:?})"
        );
    }
    for source_event_id in raced {
        assert!(
            rows_of(ctx, *source_event_id).await.is_empty(),
            "a raced source event left a notification behind: {source_event_id}"
        );
    }
    for recipient in recipients {
        assert_eq!(listed(ctx, recipient).await, Vec::<String>::new());
        assert_eq!(unread(ctx, recipient).await, 0);
    }
}

// Implied by "A withdrawal that arrives first wins" and "A withdrawn source
// event stays withdrawn": a delivery and its withdrawal published back to back,
// whichever Notifier happens to handle first, leave no notification.
#[tokio::test]
#[serial_test::serial]
async fn s37_deliver_and_withdraw_back_to_back_leave_nothing_whichever_is_handled_first() {
    let ctx = TestContext::setup().await;
    let (m, n) = (Uuid::now_v7(), Uuid::now_v7());
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut n_session = ctx.instance.subscribe(&make_passport(n)).await;

    // when: deliveries and their withdrawals race, back to back
    let raced = race(&ctx, m, n, RACED_SOURCE_EVENTS).await;

    // then: once every one of those commands has been handled, nothing is left
    // anywhere
    let heard = fence(&ctx, &mut [(m, &mut m_session), (n, &mut n_session)]).await;
    expect_the_race_left_nothing(&ctx, [m, n], &heard, &raced).await;
}

// How long one attempt waits for both intakes to block on the locked table.
// Well under the ingest pool's 3 s statement_timeout (`src/main.rs`): a
// statement that times out is held and retried, which would end the overlap on
// its own and prove nothing.
const OVERLAP_WINDOW: Duration = Duration::from_millis(1500);

// How many forced overlaps the scenario wants, and how many attempts it may
// spend: an attempt only overlaps when the delivery and the withdrawal land on
// different replicas, which the broker decides. It hands each durable's
// messages to the replicas' pull requests in turn, and the two durables turn in
// step when every attempt feeds each one message — so the pair keeps landing on
// one replica. An attempt that did not overlap is therefore followed by one
// extra delivery, to a bystander, outside the lock: it moves the deliver
// durable one turn ahead of the withdraw durable.
const FORCED_OVERLAPS: usize = 3;
const MAX_OVERLAP_ATTEMPTS: usize = 40;

// How long the ingest role must stay idle between attempts. When both commands
// of an attempt landed on one replica, the second starts the instant the first
// commits; three consecutive idle polls make sure that leftover is done before
// the next attempt locks the table and counts who is waiting.
const IDLE_POLLS_BETWEEN_ATTEMPTS: usize = 3;

async fn ingest_backends(ctx: &TestContext, condition: &str) -> i64 {
    let row: (i64,) = sqlx::query_as(&format!(
        "SELECT count(*) FROM pg_stat_activity
         WHERE usename = 'svc_notifier_ingest' AND {condition}"
    ))
    .fetch_one(&ctx.stack.owner_pool)
    .await
    .expect("read pg_stat_activity (assertion connection)");
    row.0
}

async fn ingest_backends_waiting_on_a_lock(ctx: &TestContext) -> i64 {
    ingest_backends(ctx, "wait_event_type = 'Lock'").await
}

async fn ingest_backends_busy(ctx: &TestContext) -> i64 {
    ingest_backends(ctx, "state <> 'idle'").await
}

async fn wait_for_idle_ingest(ctx: &TestContext) {
    let deadline = tokio::time::Instant::now() + RECOVERY_TIMEOUT;
    let mut idle_polls = 0;
    while idle_polls < IDLE_POLLS_BETWEEN_ATTEMPTS {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the ingest role never went idle between attempts"
        );
        if ingest_backends_busy(ctx).await == 0 {
            idle_polls += 1;
        } else {
            idle_polls = 0;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

// The race across two replicas, forced rather than hoped for. One replica
// handles its commands one at a time, so s37 never puts a delivery and its
// withdrawal in flight together. Here a second replica shares each durable,
// and the notifications table is locked against writes while the pair is
// published: each replica's intake runs into the lock mid-transaction, and the
// pair is released together only once both are seen waiting — the interleaving
// the source-event lock exists for, made certain.
#[tokio::test]
#[serial_test::serial]
async fn s41_a_delivery_and_its_withdrawal_forced_to_overlap_across_two_replicas_leave_nothing() {
    let ctx = TestContext::setup().await;
    // given: a second replica consuming the same durables, as s16 spawns one
    let second_replica = ctx.stack.spawn_instance(true).await;
    let (m, n) = (Uuid::now_v7(), Uuid::now_v7());
    let bystander = Uuid::now_v7();
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut n_session = ctx.instance.subscribe(&make_passport(n)).await;

    let mut raced = Vec::new();
    let mut forced = 0;
    let mut shifts = 0;
    for attempt in 0..MAX_OVERLAP_ATTEMPTS {
        if forced == FORCED_OVERLAPS {
            break;
        }
        let command = deliver(&[m, n], "raced", json!({"attempt": attempt}));

        // given: the notifications table locked against every write, through
        // the owner connection — reads, and so the sessions, carry on
        let mut lock = ctx
            .stack
            .owner_pool
            .begin()
            .await
            .expect("open the locking transaction");
        sqlx::query("LOCK TABLE notifications IN SHARE ROW EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .expect("lock the notifications table");

        // when: the delivery and its withdrawal are published back to back
        if attempt % 2 == 0 {
            ctx.stack.publish_deliver(&command).await;
            ctx.stack.publish_withdraw(command.source_event_id).await;
        } else {
            ctx.stack.publish_withdraw(command.source_event_id).await;
            ctx.stack.publish_deliver(&command).await;
        }
        raced.push(command.source_event_id);

        // when: both replicas are seen blocked mid-transaction, and the table
        // is released under them at once
        let overlapped = br_test_harness::wait_until(OVERLAP_WINDOW, || async {
            ingest_backends_waiting_on_a_lock(&ctx).await >= 2
        })
        .await;
        lock.commit()
            .await
            .expect("release the notifications table");
        wait_for_idle_ingest(&ctx).await;
        if overlapped {
            forced += 1;
        } else {
            shifts += 1;
            ctx.stack
                .publish_deliver(&deliver(&[bystander], "shift", json!({})))
                .await;
            wait_for_own_rows(&ctx, bystander, shifts, "the shifting delivery").await;
        }
    }
    assert_eq!(
        forced, FORCED_OVERLAPS,
        "a delivery and its withdrawal were never seen in flight together on two replicas \
         often enough: the race this scenario is about did not happen"
    );

    // when: the second replica is stopped before the fence — the fence reads
    // the order of one consumer, and two would void it. Every attempt ended
    // with the ingest role idle, so it holds nothing unhandled.
    second_replica.stop().await;

    // then: nothing is left anywhere
    let heard = fence(&ctx, &mut [(m, &mut m_session), (n, &mut n_session)]).await;
    expect_the_race_left_nothing(&ctx, [m, n], &heard, &raced).await;
}

// Implied by every withdrawal gesture: a frame nobody can read, or a
// well-formed envelope around a payload the contract does not describe, must
// not stand between the producers and the recipients, and must withdraw
// nothing itself.
#[tokio::test]
#[serial_test::serial]
async fn s38_an_undecodable_withdraw_frame_does_not_stop_later_commands() {
    let ctx = TestContext::setup().await;
    let m = Uuid::now_v7();
    let mut session = ctx.instance.subscribe(&make_passport(m)).await;

    // given: M holds two notifications
    let withdrawn = deliver(&[m], "withdrawn", json!({}));
    let kept = deliver(&[m], "kept", json!({}));
    ctx.stack.publish_deliver(&withdrawn).await;
    ctx.stack.publish_deliver(&kept).await;
    expect_added(&mut session, "the first delivery").await;
    expect_added(&mut session, "the second delivery").await;
    let withdrawn_row = notification_of(&ctx, withdrawn.source_event_id, m).await;
    let kept_row = notification_of(&ctx, kept.source_event_id, m).await;

    // when: a frame that is no integration command at all lands on the withdraw
    // subject; then a well-formed envelope whose payload points at the kept
    // notification's source event in a shape the contract does not describe;
    // then a valid withdrawal
    ctx.stack
        .publish_withdraw_raw(b"\xff\xfe not an integration command")
        .await;
    ctx.stack
        .publish_withdraw_payload_envelope(
            Uuid::now_v7(),
            &json!({"source_event_id": [kept.source_event_id]}),
            Trace::fresh(),
        )
        .await;
    ctx.stack.publish_withdraw(withdrawn.source_event_id).await;

    // then: the valid withdrawal behind them is applied, and it is the first
    // thing the session hears — neither bad frame announced anything
    expect_withdrawn(
        &mut session,
        withdrawn_row.id,
        "the withdrawal published behind an undecodable frame and a bad payload",
        RECOVERY_TIMEOUT,
    )
    .await;

    // then: neither bad frame withdrew anything — the kept notification is
    // still listed, counted and stored
    assert_eq!(listed(&ctx, m).await, vec![kept_row.id.to_string()]);
    assert_eq!(unread(&ctx, m).await, 1);
    assert!(rows_of(&ctx, withdrawn.source_event_id).await.is_empty());
    assert_eq!(
        notification_of(&ctx, kept.source_event_id, m).await.id,
        kept_row.id
    );

    // then: commands of both kinds keep flowing behind them — the fence is one
    // delivery and one withdrawal more — and nothing else was announced up to
    // it. The fence closes in a few seconds, long before an undecodable frame
    // is redelivered (the intake holds one far longer than a storage failure),
    // so it says nothing about what a redelivery of that frame would do.
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "the bad frames announce nothing",
    )
    .await;
}

// Implied by "all notifications of that source event are deleted": a
// withdrawal reaches the recipients of that source event, and nobody else.
#[tokio::test]
#[serial_test::serial]
async fn s39_recipients_a_withdrawal_does_not_concern_hear_nothing() {
    let ctx = TestContext::setup().await;
    // M is concerned; O holds a look-alike from another source event; P holds
    // nothing at all
    let (m, o, p) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut o_session = ctx.instance.subscribe(&make_passport(o)).await;
    let mut p_session = ctx.instance.subscribe(&make_passport(p)).await;

    // given: M and O hold notifications identical in everything but their
    // source event — the withdrawal must key on the source event, never on
    // content
    let concerned = deliver(&[m], "look_alike", json!({"same": "content"}));
    let look_alike = deliver(&[o], "look_alike", json!({"same": "content"}));
    ctx.stack.publish_deliver(&concerned).await;
    ctx.stack.publish_deliver(&look_alike).await;
    expect_added(&mut m_session, "M's delivery").await;
    expect_added(&mut o_session, "O's delivery").await;
    let m_row = notification_of(&ctx, concerned.source_event_id, m).await;
    let o_row = notification_of(&ctx, look_alike.source_event_id, o).await;

    // when: a producer withdraws the source event that concerns M alone
    ctx.stack.publish_withdraw(concerned.source_event_id).await;

    // then: M is told
    expect_withdrawn(
        &mut m_session,
        m_row.id,
        "the concerned recipient",
        RECOVERY_TIMEOUT,
    )
    .await;

    // then: O and P hear nothing, and M nothing more
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [
            (m, &mut m_session),
            (o, &mut o_session),
            (p, &mut p_session),
        ],
        "a withdrawal reaches only the recipients of its source event",
    )
    .await;

    // then: O's look-alike is untouched — listed, unread, the same row
    assert_eq!(listed(&ctx, o).await, vec![o_row.id.to_string()]);
    assert_eq!(unread(&ctx, o).await, 1);
    let kept = notification_of(&ctx, look_alike.source_event_id, o).await;
    assert_eq!(kept.id, o_row.id);
    assert_eq!(kept.created_at, o_row.created_at);
    assert_eq!(kept.read_at, None);

    // then: P's inbox is still empty, and M's is now
    assert_eq!(listed(&ctx, p).await, Vec::<String>::new());
    assert_eq!(unread(&ctx, p).await, 0);
    assert_eq!(listed(&ctx, m).await, Vec::<String>::new());
    assert_eq!(unread(&ctx, m).await, 0);
}

// More recipients than one announcement statement carries: the service sends
// its per-recipient deletion facts 150 to a PostgreSQL NOTIFY statement
// (`SIGNALS_PER_STATEMENT` in `src/notification.rs`), in recipient-id order, so
// the lowest and the highest recipient below are announced by two different
// statements of the same transaction.
const MANY_RECIPIENTS: usize = 151;

// Implied by "deletes its notifications for every recipient" and by every
// session naming its own recipient's ids only: one source event delivered to
// many recipients is withdrawn from all of them, and each session hears its
// own id and no other.
#[tokio::test]
#[serial_test::serial]
async fn s42_a_withdrawal_from_many_recipients_reaches_each_with_its_own_id_only() {
    let ctx = TestContext::setup().await;
    let mut recipients: Vec<Uuid> = (0..MANY_RECIPIENTS).map(|_| Uuid::now_v7()).collect();
    recipients.sort();
    let (lowest, highest) = (recipients[0], recipients[MANY_RECIPIENTS - 1]);
    let mut lowest_session = ctx.instance.subscribe(&make_passport(lowest)).await;
    let mut highest_session = ctx.instance.subscribe(&make_passport(highest)).await;

    // given: one source event delivered to every one of them
    let command = deliver(&recipients, "many_recipients", json!({}));
    ctx.stack.publish_deliver(&command).await;
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                rows_of(&ctx, command.source_event_id).await.len() == MANY_RECIPIENTS
            })
            .await,
        "one notification per recipient"
    );
    let lowest_id = notification_of(&ctx, command.source_event_id, lowest)
        .await
        .id;
    let highest_id = notification_of(&ctx, command.source_event_id, highest)
        .await
        .id;
    assert_eq!(
        expect_added(&mut lowest_session, "the lowest id's delivery").await,
        json!(lowest_id)
    );
    assert_eq!(
        expect_added(&mut highest_session, "the highest id's delivery").await,
        json!(highest_id)
    );

    // when: the source event is withdrawn
    ctx.stack.publish_withdraw(command.source_event_id).await;

    // then: the sessions at both ends of the recipient order each hear their own
    // id, and only it
    expect_withdrawn(
        &mut lowest_session,
        lowest_id,
        "the lowest id's session",
        RECOVERY_TIMEOUT,
    )
    .await;
    expect_withdrawn(
        &mut highest_session,
        highest_id,
        "the highest id's session",
        RECOVERY_TIMEOUT,
    )
    .await;
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [
            (lowest, &mut lowest_session),
            (highest, &mut highest_session),
        ],
        "each session hears its own deletion once",
    )
    .await;

    // then: nothing of it is left in storage, and the withdrawal was accepted
    assert!(
        rows_of(&ctx, command.source_event_id).await.is_empty(),
        "the withdrawal reaches every recipient's notification"
    );
    expect_accepted(&ctx, "a withdrawal from many recipients").await;
}

// Implied by "A withdrawn source event stays withdrawn" across the first start
// of the service: commands published while no replica has ever run — so before
// any durable exists — are consumed once one starts, withdrawals included.
#[tokio::test]
#[serial_test::serial]
async fn s43_a_withdrawal_published_before_the_service_first_starts_is_applied_once_it_starts() {
    let stack = TestStack::up().await;
    let m = Uuid::now_v7();

    // given: before any replica has ever started, a producer delivers X and
    // withdraws it, and delivers Y. Y is the control: had the service read only
    // what arrives after it starts, Y would be missing too, and an X left
    // standing would be the withdraw durable starting late.
    let withdrawn = deliver(&[m], "withdrawn_before_start", json!({}));
    let kept = deliver(&[m], "delivered_before_start", json!({}));
    stack.publish_deliver(&withdrawn).await;
    stack.publish_withdraw(withdrawn.source_event_id).await;
    stack.publish_deliver(&kept).await;

    // when: the service starts for the first time
    let instance = stack.spawn_instance(true).await;
    let ctx = TestContext { stack, instance };
    let mut session = ctx.instance.subscribe(&make_passport(m)).await;

    // then: once the backlog is handled — the fence comes after it on both
    // subjects — X was withdrawn and Y delivered
    let heard = fence(&ctx, &mut [(m, &mut session)]).await;
    assert!(
        rows_of(&ctx, withdrawn.source_event_id).await.is_empty(),
        "a withdrawal published before the first start is applied once it starts"
    );
    let kept_row = notification_of(&ctx, kept.source_event_id, m).await;
    assert_eq!(listed(&ctx, m).await, vec![kept_row.id.to_string()]);
    assert_eq!(unread(&ctx, m).await, 1);
    let held = fold_to_inbox(&heard[0], "the session opened after the start");
    assert!(
        held.iter().all(|id| *id == json!(kept_row.id)),
        "the session may only ever hold Y: {held:?}"
    );
    expect_accepted(&ctx, "the backlog published before the first start").await;
}

// Implied by "every refused command leaves a trace", which Notifier 1.0 already
// keeps for the deliver command: a withdraw whose payload the contract does not
// describe is refused onto the same ledger, named as a withdrawal.
#[tokio::test]
#[serial_test::serial]
async fn s44_a_refused_withdrawal_is_traced_on_the_ledger_as_a_withdrawal() {
    let ctx = TestContext::setup().await;
    let m = Uuid::now_v7();
    let mut session = ctx.instance.subscribe(&make_passport(m)).await;

    // given: M holds a notification
    let command = deliver(&[m], "survives_a_refused_withdrawal", json!({}));
    ctx.stack.publish_deliver(&command).await;
    expect_added(&mut session, "the delivery").await;
    let delivered = notification_of(&ctx, command.source_event_id, m).await;

    // when: a well-formed withdraw envelope arrives around a malformed payload
    let (command_id, trace) = (Uuid::now_v7(), Trace::fresh());
    let payload = json!({"source_event_id": "not a uuid"});
    ctx.stack
        .publish_withdraw_payload_envelope(command_id, &payload, trace)
        .await;

    // then: one ledger line names it a refused withdrawal, under the shape
    // reason, with no recipient — a withdrawal names none
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                ctx.stack.dead_letters().await.len() == 1
            })
            .await,
        "a refused withdrawal must be recorded; logs:\n{}",
        ctx.instance.logs()
    );
    let ledger = ctx.stack.dead_letters().await;
    let recorded = &ledger[0];
    assert_eq!(recorded.command_id, command_id);
    assert_eq!(recorded.command_type, WITHDRAW_COMMAND_TYPE);
    assert_eq!(recorded.reason, REASON_PAYLOAD_SHAPE_REJECTED);
    assert!(
        recorded.recipient_ids.is_empty(),
        "a withdrawal names no recipient: {:?}",
        recorded.recipient_ids
    );
    assert_eq!(recorded.command(), payload, "the payload is kept verbatim");
    assert_eq!(recorded.correlation_id, trace.correlation_id);

    // then: it withdrew nothing and announced nothing
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "a refused withdrawal announces nothing",
    )
    .await;
    assert_eq!(listed(&ctx, m).await, vec![delivered.id.to_string()]);
    assert_eq!(unread(&ctx, m).await, 1);
}

async fn listener_backends(ctx: &TestContext) -> Vec<i32> {
    sqlx::query_as::<_, (i32,)>(
        "SELECT pid FROM pg_stat_activity
         WHERE usename = 'svc_notifier_app' AND query ILIKE 'LISTEN%'",
    )
    .fetch_all(&ctx.stack.owner_pool)
    .await
    .expect("read pg_stat_activity (assertion connection)")
    .into_iter()
    .map(|row| row.0)
    .collect()
}

// Every backend the service holds under its app role — the listener and the
// pooled connections it may reconnect through.
async fn app_role_backends(ctx: &TestContext) -> Vec<i32> {
    sqlx::query_as::<_, (i32,)>(
        "SELECT pid FROM pg_stat_activity WHERE usename = 'svc_notifier_app'",
    )
    .fetch_all(&ctx.stack.owner_pool)
    .await
    .expect("read pg_stat_activity (assertion connection)")
    .into_iter()
    .map(|row| row.0)
    .collect()
}

async fn set_app_role_login(ctx: &TestContext, login: bool) {
    let statement = if login {
        "ALTER ROLE svc_notifier_app LOGIN"
    } else {
        "ALTER ROLE svc_notifier_app NOLOGIN"
    };
    sqlx::query(statement)
        .execute(&ctx.stack.owner_pool)
        .await
        .expect("change the app role's LOGIN attribute");
}

// Implied by "Withdrawals reach every open session in real time": the
// connection the service listens for changes on can be lost, and a withdrawal
// that lands while it is gone must not vanish from an open session. The
// session is told of the deletion, or it is ended with the lag verdict s25
// pins, after which the client re-reads and no longer sees the notification.
#[tokio::test]
#[serial_test::serial]
async fn s45_a_withdrawal_while_the_listener_is_away_is_told_or_the_session_is_cut_off() {
    let ctx = TestContext::setup().await;
    let m = Uuid::now_v7();
    let passport = make_passport(m);

    // given: an open session, proven live by M's own delivery
    let mut session = ctx.instance.open_unread_events(&passport).await;
    let command = deliver(&[m], "withdrawn_while_unheard", json!({}));
    ctx.stack.publish_deliver(&command).await;
    let added = session.expect_event("the delivery", RECOVERY_TIMEOUT).await;
    let delivered = notification_of(&ctx, command.source_event_id, m).await;
    assert_eq!(
        added["data"]["notifierNotificationEvents"]["notification"]["id"],
        json!(delivered.id)
    );

    // given: the service is listening for changes
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                listener_backends(&ctx).await.len() == 1
            })
            .await,
        "exactly one listening backend, got {:?}",
        listener_backends(&ctx).await
    );

    // when: the listening connection is cut, and kept from coming back until
    // the withdrawal is applied. The listener reconnects through the app
    // role's pool, whose idle connections would hand it a new session at once,
    // so every app-role backend is ended and the role may not log in
    // meanwhile. Without that, the gap is too short to be anything but luck.
    set_app_role_login(&ctx, false).await;
    sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
         WHERE usename = 'svc_notifier_app'",
    )
    .execute(&ctx.stack.owner_pool)
    .await
    .expect("terminate the app role's backends");
    // pg_terminate_backend only signals: until a backend has exited it may
    // still be handed the withdrawal's NOTIFY and pass it on
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                app_role_backends(&ctx).await.is_empty()
            })
            .await,
        "every app-role backend is gone, and none has replaced it: {:?}",
        app_role_backends(&ctx).await
    );
    ctx.stack.publish_withdraw(command.source_event_id).await;
    let applied = ctx
        .stack
        .wait_until(RECOVERY_TIMEOUT, || async {
            rows_of(&ctx, command.source_event_id).await.is_empty()
        })
        .await;
    set_app_role_login(&ctx, true).await;
    assert!(applied, "the withdrawal is applied in storage meanwhile");

    // then: the open session is told of the deletion, or cut off with the lag
    // verdict — never left open and silent
    let frame = session
        .expect_event_or_verdict("the session after the listener came back", RECOVERY_TIMEOUT)
        .await;
    if frame["errors"].is_null() {
        let event = notifier_event(&frame["data"]);
        assert_eq!(event["__typename"], "NotificationsDeleted", "{frame}");
        assert_eq!(event["ids"], json!([delivered.id]), "{frame}");
    } else {
        assert_eq!(
            verdict::expect_code_shaped(&frame, "a session that missed a fact"),
            "INVALID_STATE",
            "{frame}"
        );
        assert_eq!(
            frame["errors"][0]["extensions"]["reason"], "subscription_lagged",
            "{frame}"
        );
        session
            .expect_end("the session cut off after the listener's loss", SSE_TIMEOUT)
            .await;
    }

    // then: a re-read no longer shows the notification
    assert_eq!(listed(&ctx, m).await, Vec::<String>::new());
    assert_eq!(unread(&ctx, m).await, 0);
}

// Implied by the wire the offer declares — command_type
// "notification.withdraw", schema version 1 — and by "every refused command
// leaves a trace": a frame on the withdraw subject that announces another
// command, or another version, is refused onto the ledger, and withdraws
// nothing, now or later.
#[tokio::test]
#[serial_test::serial]
async fn s46_a_withdraw_frame_of_the_wrong_type_or_version_is_refused_and_withdraws_nothing() {
    let ctx = TestContext::setup().await;
    let (m, p) = (Uuid::now_v7(), Uuid::now_v7());
    let mut m_session = ctx.instance.subscribe(&make_passport(m)).await;
    let mut p_session = ctx.instance.subscribe(&make_passport(p)).await;

    // given: M holds a notification of a source event
    let command = deliver(&[m], "survives_a_misaddressed_frame", json!({}));
    ctx.stack.publish_deliver(&command).await;
    expect_added(&mut m_session, "the delivery").await;
    let delivered = notification_of(&ctx, command.source_event_id, m).await;

    // when: two frames name that source event on the withdraw subject, one
    // announcing another command type, one another schema version
    let payload = json!({"source_event_id": command.source_event_id});
    let (wrong_type, wrong_version) = (Uuid::now_v7(), Uuid::now_v7());
    ctx.stack
        .publish_envelope_on_withdraw_subject(
            wrong_type,
            "notification.deliver",
            WITHDRAW_VERSION,
            &payload,
            Trace::fresh(),
        )
        .await;
    ctx.stack
        .publish_envelope_on_withdraw_subject(
            wrong_version,
            WITHDRAW_COMMAND_TYPE,
            WITHDRAW_VERSION + 1,
            &payload,
            Trace::fresh(),
        )
        .await;

    // then: both are on the ledger, refused for their envelope
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                ctx.stack.dead_letters().await.len() == 2
            })
            .await,
        "both misaddressed frames must be recorded; logs:\n{}",
        ctx.instance.logs()
    );
    let ledger = ctx.stack.dead_letters().await;
    for (command_id, what) in [
        (wrong_type, "the wrong type"),
        (wrong_version, "the wrong version"),
    ] {
        let recorded = ledger
            .iter()
            .find(|row| row.command_id == command_id)
            .unwrap_or_else(|| panic!("{what} has its own ledger line: {ledger:?}"));
        assert_eq!(recorded.reason, REASON_ENVELOPE_TYPE_REJECTED, "{what}");
    }

    // then: nothing was deleted, and nothing announced
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut m_session), (p, &mut p_session)],
        "a misaddressed withdraw frame announces nothing",
    )
    .await;
    assert_eq!(listed(&ctx, m).await, vec![delivered.id.to_string()]);
    assert_eq!(unread(&ctx, m).await, 1);

    // when: the source event is delivered later, to a recipient P as well
    let later = DeliverNotification {
        recipient_ids: vec![m, p],
        ..command.clone()
    };
    ctx.stack.publish_deliver(&later).await;

    // then: P gets it — the source event was never marked withdrawn
    let p_added = expect_added(&mut p_session, "the later delivery to P").await;
    let p_row = notification_of(&ctx, command.source_event_id, p).await;
    assert_eq!(p_added, json!(p_row.id));
    assert_eq!(listed(&ctx, p).await, vec![p_row.id.to_string()]);
    assert_eq!(
        listed(&ctx, m).await,
        vec![delivered.id.to_string()],
        "M's notification is the first one, untouched"
    );
}
