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

async fn wait_for_rows(ctx: &TestContext, expected: usize, what: &str) {
    assert!(
        ctx.stack
            .wait_until(RECOVERY_TIMEOUT, || async {
                ctx.stack.count_rows().await == expected
            })
            .await,
        "{what}: expected {expected} notification rows, got {}",
        ctx.stack.count_rows().await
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
    wait_for_rows(&ctx, 3, "the two deliveries").await;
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

    // then: it is accepted, not refused — nothing lands on the ledger
    assert!(
        ctx.stack.dead_letters().await.is_empty(),
        "a withdrawal of an unknown source event is accepted: {:?}",
        ctx.stack.dead_letters().await
    );

    // when: the request to deliver it arrives
    ctx.stack.publish_deliver(&late).await;

    // then: no session is told anything
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut m_session), (n, &mut n_session)],
        "a delivery arriving after its withdrawal announces nothing",
    )
    .await;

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

    // then: it is accepted, not refused — nothing lands on the ledger
    assert!(
        ctx.stack.dead_letters().await.is_empty(),
        "the second withdrawal is accepted: {:?}",
        ctx.stack.dead_letters().await
    );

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
}

// How long storage stays down once the withdrawal is on the wire — the window
// s07a gives a delivery, reused as it is.
const OUTAGE_WINDOW: Duration = Duration::from_secs(3);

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

    // when: storage goes down, and a producer withdraws the source event while
    // it is down
    let paused = PausedPostgres::pause();
    ctx.stack.publish_withdraw(command.source_event_id).await;
    tokio::time::sleep(OUTAGE_WINDOW).await;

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
}

// Enough source events for both orders to be handled many times over, whatever
// the intake does with two subjects at once.
const RACED_SOURCE_EVENTS: usize = 50;

// Folds what a session was told into the inbox a client would hold, failing on
// anything a client could not fold: a notification announced twice, or a
// deletion of one it was never told about.
fn fold_to_inbox(heard: &[Value], what: &str) -> Vec<Value> {
    let mut inbox: Vec<Value> = Vec::new();
    let mut ever_added: HashSet<Value> = HashSet::new();
    for raw in heard {
        let event = notifier_event(raw);
        match event["__typename"].as_str() {
            Some("NotificationAdded") => {
                let id = event["notification"]["id"].clone();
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
                    assert!(
                        inbox.contains(id),
                        "{what}: the session was told of the deletion of {id}, which it was \
                         never told about — a withdrawal of nothing announces nothing"
                    );
                    inbox.retain(|held| held != id);
                }
            }
            _ => panic!("{what}: nothing else may be told during the race: {raw}"),
        }
    }
    inbox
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

    // when: for many source events, the delivery and its withdrawal are
    // published back to back — half delivery first, half withdrawal first —
    // without waiting for either to be handled
    let mut raced = Vec::with_capacity(RACED_SOURCE_EVENTS);
    for round in 0..RACED_SOURCE_EVENTS {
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

    // then: once every one of those commands has been handled, what each
    // session was told folds to an empty inbox — a notification announced is a
    // notification announced withdrawn
    let heard = fence(&ctx, &mut [(m, &mut m_session), (n, &mut n_session)]).await;
    for (recipient, heard) in [m, n].into_iter().zip(&heard) {
        let left = fold_to_inbox(heard, &format!("{recipient}'s session"));
        assert!(
            left.is_empty(),
            "{recipient}'s session still holds {left:?} after the race (told {heard:?})"
        );
    }

    // then: no notification is left, in storage or for either recipient
    for source_event_id in &raced {
        assert!(
            rows_of(&ctx, *source_event_id).await.is_empty(),
            "a raced source event left a notification behind: {source_event_id}"
        );
    }
    for recipient in [m, n] {
        assert_eq!(listed(&ctx, recipient).await, Vec::<String>::new());
        assert_eq!(unread(&ctx, recipient).await, 0);
    }
}

// Implied by every withdrawal gesture: one frame nobody can read must not stand
// between the producers and the recipients.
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
    // subject, and a valid withdrawal follows it
    ctx.stack
        .publish_withdraw_raw(b"\xff\xfe not an integration command")
        .await;
    ctx.stack.publish_withdraw(withdrawn.source_event_id).await;

    // then: the withdrawal behind it is handled, and it is the first thing the
    // session hears — the unreadable frame announced nothing
    expect_withdrawn(
        &mut session,
        withdrawn_row.id,
        "the withdrawal published behind an undecodable frame",
        RECOVERY_TIMEOUT,
    )
    .await;

    // then: the unreadable frame withdrew nothing else
    assert_eq!(listed(&ctx, m).await, vec![kept_row.id.to_string()]);
    assert_eq!(unread(&ctx, m).await, 1);
    assert!(rows_of(&ctx, withdrawn.source_event_id).await.is_empty());

    // then: commands of both kinds keep flowing behind it — the fence is one
    // delivery and one withdrawal more — and nothing else was announced
    expect_silence_up_to_a_fence(
        &ctx,
        &mut [(m, &mut session)],
        "the undecodable frame announces nothing, now or on a redelivery",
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
