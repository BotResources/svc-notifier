use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::notification::{
    NOTIFY_CHANNEL, Notification, NotificationSignal, read_notification_for,
};

#[derive(Debug, Clone)]
pub enum ClientEvent {
    Added(Arc<Notification>),
    Read {
        ids: Vec<Uuid>,
        read_at: DateTime<Utc>,
    },
    Deleted {
        ids: Vec<Uuid>,
    },
    // Not a fact: signals may have been lost while this session was open, so
    // its fold can no longer be trusted. The stream ends on it.
    SignalsLost,
}

#[derive(Clone, Default)]
pub struct Subscribers {
    inner: Arc<Mutex<HashMap<Uuid, broadcast::Sender<ClientEvent>>>>,
}

impl Subscribers {
    pub fn subscribe(&self, recipient_id: Uuid) -> broadcast::Receiver<ClientEvent> {
        let mut map = self.inner.lock().expect("subscribers mutex poisoned");
        map.entry(recipient_id)
            .or_insert_with(|| broadcast::channel(256).0)
            .subscribe()
    }

    fn active(&self, recipient_id: Uuid) -> bool {
        let mut map = self.inner.lock().expect("subscribers mutex poisoned");
        let Some(sender) = map.get(&recipient_id) else {
            return false;
        };
        if sender.receiver_count() > 0 {
            return true;
        }
        map.remove(&recipient_id);
        false
    }

    // Ends every session open right now: each receives `SignalsLost` after
    // whatever it had buffered, and the registry forgets its channel, so a
    // session opened from here on starts on a fresh one and is not ended.
    fn end_all_sessions(&self) -> usize {
        let ended: Vec<broadcast::Sender<ClientEvent>> = {
            let mut map = self.inner.lock().expect("subscribers mutex poisoned");
            map.drain().map(|(_, sender)| sender).collect()
        };
        ended
            .iter()
            .map(|sender| sender.send(ClientEvent::SignalsLost).unwrap_or(0))
            .sum()
    }

    fn deliver(&self, recipient_id: Uuid, event: ClientEvent) {
        let sender = {
            let map = self.inner.lock().expect("subscribers mutex poisoned");
            map.get(&recipient_id).cloned()
        };
        if let Some(sender) = sender {
            let _ = sender.send(event);
        }
    }
}

const RECONNECT_DELAY: std::time::Duration = std::time::Duration::from_secs(1);

// NOTIFY has no replay: a signal committed while no LISTEN is active is gone.
// The clients' reconnect protocol (subscribe, then snapshot) repairs any gap
// as long as the session that missed a signal is ended, so every time LISTEN
// becomes active — the first connect, a reconnect after an error, and the
// eager reconnect `try_recv` performs before returning `Ok(None)` — every
// session registered before that moment is ended with `SignalsLost`. That
// covers a session opened while the listener was down (its snapshot may
// predate a lost signal) and one opened at boot before the first LISTEN. A
// session opened after the moment receives every later signal, and its
// snapshot, read after it subscribed, holds everything committed before.
// `recv()` would hide the reconnect, which is why the loop uses `try_recv()`.
pub async fn run_listener(pool: PgPool, subscribers: Subscribers) {
    loop {
        let error = match listen(&pool).await {
            Ok(mut listener) => {
                end_sessions_opened_without_listen(&subscribers, "listener connected");
                relay(&pool, &subscribers, &mut listener).await
            }
            Err(error) => error,
        };
        tracing::error!(%error, "notification listener dropped, reconnecting");
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

async fn listen(pool: &PgPool) -> Result<PgListener, sqlx::Error> {
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(NOTIFY_CHANNEL).await?;
    Ok(listener)
}

async fn relay(pool: &PgPool, subscribers: &Subscribers, listener: &mut PgListener) -> sqlx::Error {
    loop {
        let message = match listener.try_recv().await {
            Ok(Some(message)) => message,
            Ok(None) => {
                end_sessions_opened_without_listen(
                    subscribers,
                    "listener connection lost and re-established",
                );
                continue;
            }
            Err(error) => return error,
        };
        let signal: NotificationSignal = match serde_json::from_str(message.payload()) {
            Ok(signal) => signal,
            Err(error) => {
                tracing::warn!(%error, payload = message.payload(), "undecodable notification signal");
                continue;
            }
        };
        dispatch(pool, subscribers, signal).await;
    }
}

fn end_sessions_opened_without_listen(subscribers: &Subscribers, cause: &'static str) {
    let ended = subscribers.end_all_sessions();
    if ended > 0 {
        tracing::warn!(
            ended,
            cause,
            "signals may have been lost while LISTEN was inactive, ending the open sessions on a lagged verdict so their clients re-read"
        );
    }
}

async fn dispatch(pool: &PgPool, subscribers: &Subscribers, signal: NotificationSignal) {
    if !subscribers.active(signal.recipient_id()) {
        return;
    }
    match signal {
        NotificationSignal::Added { recipient_id, id } => {
            match read_notification_for(pool, recipient_id, id).await {
                Ok(Some(notification)) => {
                    subscribers.deliver(recipient_id, ClientEvent::Added(Arc::new(notification)));
                }
                Ok(None) => {}
                Err(error) => tracing::error!(%error, %id, "failed to re-read added notification"),
            }
        }
        NotificationSignal::Read {
            recipient_id,
            ids,
            read_at,
        } => {
            subscribers.deliver(recipient_id, ClientEvent::Read { ids, read_at });
        }
        NotificationSignal::Deleted { recipient_id, ids } => {
            subscribers.deliver(recipient_id, ClientEvent::Deleted { ids });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered(subscribers: &Subscribers) -> usize {
        subscribers
            .inner
            .lock()
            .expect("subscribers mutex poisoned")
            .len()
    }

    #[test]
    fn ending_all_sessions_tells_every_open_stream_after_what_it_had_buffered() {
        let subscribers = Subscribers::default();
        let watched = Uuid::now_v7();
        let other = Uuid::now_v7();
        let mut first = subscribers.subscribe(watched);
        let mut second = subscribers.subscribe(watched);
        let mut third = subscribers.subscribe(other);
        subscribers.deliver(watched, ClientEvent::Deleted { ids: Vec::new() });

        assert_eq!(subscribers.end_all_sessions(), 3);

        for stream in [&mut first, &mut second] {
            assert!(matches!(stream.try_recv(), Ok(ClientEvent::Deleted { .. })));
            assert!(matches!(stream.try_recv(), Ok(ClientEvent::SignalsLost)));
        }
        assert!(matches!(third.try_recv(), Ok(ClientEvent::SignalsLost)));
        assert!(
            matches!(
                first.try_recv(),
                Err(broadcast::error::TryRecvError::Closed)
            ),
            "an ended session's channel is gone, nothing can reach it any more"
        );
        assert_eq!(registered(&subscribers), 0);
    }

    #[test]
    fn a_session_opened_after_the_end_is_not_ended_and_keeps_receiving() {
        let subscribers = Subscribers::default();
        let recipient_id = Uuid::now_v7();
        let _ended = subscribers.subscribe(recipient_id);
        subscribers.end_all_sessions();

        let mut fresh = subscribers.subscribe(recipient_id);
        subscribers.deliver(recipient_id, ClientEvent::Deleted { ids: Vec::new() });

        assert!(matches!(fresh.try_recv(), Ok(ClientEvent::Deleted { .. })));
        assert!(matches!(
            fresh.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[test]
    fn ending_sessions_with_nobody_connected_is_a_no_op() {
        let subscribers = Subscribers::default();
        assert_eq!(subscribers.end_all_sessions(), 0);
    }

    #[test]
    fn a_recipient_nobody_watches_is_inactive_so_no_row_is_re_read() {
        let subscribers = Subscribers::default();
        assert!(!subscribers.active(Uuid::now_v7()));
    }

    #[test]
    fn an_open_stream_makes_its_recipient_active() {
        let subscribers = Subscribers::default();
        let recipient_id = Uuid::now_v7();
        let _stream = subscribers.subscribe(recipient_id);
        assert!(subscribers.active(recipient_id));
    }

    #[test]
    fn the_last_stream_closing_evicts_the_channel_instead_of_leaking_it() {
        let subscribers = Subscribers::default();
        let recipient_id = Uuid::now_v7();
        let first = subscribers.subscribe(recipient_id);
        let second = subscribers.subscribe(recipient_id);

        drop(first);
        assert!(subscribers.active(recipient_id), "one stream is still open");

        drop(second);
        assert!(!subscribers.active(recipient_id));
        assert_eq!(
            registered(&subscribers),
            0,
            "a disconnected recipient must leave no channel behind"
        );
    }
}
