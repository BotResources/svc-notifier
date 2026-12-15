use async_graphql::{Context, ID, Object, SimpleObject, Subscription, Union};
use chrono::{DateTime, Utc};
use futures::{Stream, StreamExt};
use sqlx::PgPool;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use uuid::Uuid;

use br_core_auth::Passport;
use br_util_graphql::EdgeError;

use crate::notification::{
    Notification, ReadOutcome, delete_notifications, list_notifications, mark_all_as_read,
    mark_as_read, unread_count,
};
use crate::realtime::{ClientEvent, Subscribers};

type Result<T> = std::result::Result<T, EdgeError>;

pub struct AppState {
    pub app_pool: PgPool,
    pub subscribers: Subscribers,
}

struct Recipient(Uuid);

fn passport<'a>(ctx: &Context<'a>) -> Result<&'a Passport> {
    ctx.data::<Passport>()
        .map_err(|_| EdgeError::internal("missing passport in context"))
}

fn resolve_recipient(passport: &Passport) -> Option<Recipient> {
    match passport {
        Passport::Human { user_id, .. } => {
            Some(Recipient(passport.impersonator_id().unwrap_or(*user_id)))
        }
        Passport::Service { .. } => None,
    }
}

fn recipient(ctx: &Context<'_>) -> Result<Recipient> {
    resolve_recipient(passport(ctx)?).ok_or_else(EdgeError::forbidden)
}

fn db_error(error: sqlx::Error) -> EdgeError {
    tracing::error!(%error, "database error");
    EdgeError::internal("database error")
}

#[derive(SimpleObject)]
#[graphql(name = "Notification")]
pub struct NotificationNode {
    pub id: ID,
    pub template: String,
    pub payload: serde_json::Value,
    pub link: Option<String>,
    pub read_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

impl From<&Notification> for NotificationNode {
    fn from(notification: &Notification) -> Self {
        Self {
            id: ID(notification.id.to_string()),
            template: notification.template.clone(),
            payload: notification.payload.clone(),
            link: notification
                .link
                .as_ref()
                .map(|link| link.as_str().to_string()),
            read_at: notification.read_at,
            created_at: notification.created_at,
        }
    }
}

#[derive(SimpleObject)]
pub struct NotificationConnection {
    pub nodes: Vec<NotificationNode>,
    pub has_next_page: bool,
}

#[derive(SimpleObject)]
pub struct NotificationAdded {
    pub notification: NotificationNode,
}

#[derive(SimpleObject)]
pub struct NotificationsRead {
    pub ids: Vec<ID>,
    pub read_at: DateTime<Utc>,
}

#[derive(SimpleObject)]
pub struct NotificationsDeleted {
    pub ids: Vec<ID>,
}

#[derive(Union)]
pub enum NotifierNotificationEvent {
    NotificationAdded(NotificationAdded),
    NotificationsRead(NotificationsRead),
    NotificationsDeleted(NotificationsDeleted),
}

pub struct QueryRoot;

#[Object]
impl QueryRoot {
    async fn notifier_notifications(
        &self,
        ctx: &Context<'_>,
        #[graphql(default = 20)] first: i32,
        after: Option<ID>,
    ) -> Result<NotificationConnection> {
        let caller = recipient(ctx)?;
        let after = parse_id(after)?;
        let mut tx = scoped_tx(ctx).await?;
        let page = list_notifications(&mut tx, caller.0, first as i64, after)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        let page = page.ok_or_else(EdgeError::not_found)?;
        Ok(NotificationConnection {
            nodes: page.nodes.iter().map(NotificationNode::from).collect(),
            has_next_page: page.has_next_page,
        })
    }

    async fn notifier_unread_count(&self, ctx: &Context<'_>) -> Result<i32> {
        let caller = recipient(ctx)?;
        let mut tx = scoped_tx(ctx).await?;
        let count = unread_count(&mut tx, caller.0).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(count as i32)
    }
}

pub struct MutationRoot;

#[Object]
impl MutationRoot {
    async fn notifier_mark_as_read(&self, ctx: &Context<'_>, notification_id: ID) -> Result<bool> {
        let caller = recipient(ctx)?;
        let id = require_id(&notification_id)?;
        let mut tx = scoped_tx(ctx).await?;
        match mark_as_read(&mut tx, caller.0, id)
            .await
            .map_err(db_error)?
        {
            Some(outcome) => {
                tx.commit().await.map_err(db_error)?;
                if outcome == ReadOutcome::AlreadyRead {
                    tracing::debug!(%id, "mark-as-read replayed on an already-read notification");
                }
                Ok(true)
            }
            None => Err(EdgeError::not_found()),
        }
    }

    async fn notifier_mark_all_as_read(&self, ctx: &Context<'_>) -> Result<bool> {
        let caller = recipient(ctx)?;
        let mut tx = scoped_tx(ctx).await?;
        mark_all_as_read(&mut tx, caller.0)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn notifier_delete_notification(
        &self,
        ctx: &Context<'_>,
        notification_id: ID,
    ) -> Result<bool> {
        let caller = recipient(ctx)?;
        let id = require_id(&notification_id)?;
        let mut tx = scoped_tx(ctx).await?;
        let deleted = delete_notifications(&mut tx, caller.0, &[id])
            .await
            .map_err(db_error)?;
        if deleted.is_empty() {
            return Err(EdgeError::not_found());
        }
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn notifier_delete_notifications(&self, ctx: &Context<'_>, ids: Vec<ID>) -> Result<bool> {
        let caller = recipient(ctx)?;
        let ids = ids.iter().map(require_id).collect::<Result<Vec<_>>>()?;
        let mut tx = scoped_tx(ctx).await?;
        delete_notifications(&mut tx, caller.0, &ids)
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }
}

pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    async fn notifier_notification_events(
        &self,
        ctx: &Context<'_>,
    ) -> Result<impl Stream<Item = Result<NotifierNotificationEvent>> + use<>> {
        let state = ctx
            .data::<AppState>()
            .map_err(|_| EdgeError::internal("missing app state in context"))?;
        let caller = recipient(ctx)?;
        Ok(until_first_lag(state.subscribers.subscribe(caller.0)))
    }
}

const SUBSCRIPTION_LAGGED: &str = "subscription_lagged";

// A session that may have missed a fact ends on the `subscription_lagged`
// verdict, whether its own buffer overflowed or the realtime listener lost
// signals; the client re-runs the reconnect protocol either way.
fn until_first_lag(
    receiver: broadcast::Receiver<ClientEvent>,
) -> impl Stream<Item = Result<NotifierNotificationEvent>> {
    futures::stream::unfold(Some(BroadcastStream::new(receiver)), |open| async move {
        let mut deliveries = open?;
        match deliveries.next().await? {
            Ok(event) => match into_union(event) {
                Some(event) => Some((Ok(event), Some(deliveries))),
                None => {
                    // The listener already logged the gap once, with the count.
                    tracing::debug!(
                        "realtime listener lost signals while this session was open, ending the stream on a lagged verdict"
                    );
                    Some((Err(signals_lost()), None))
                }
            },
            Err(BroadcastStreamRecvError::Lagged(lost_events)) => {
                tracing::warn!(
                    lost_events,
                    "subscriber lagged behind the broadcast buffer, ending the stream on a lagged verdict"
                );
                Some((Err(lagged(lost_events)), None))
            }
        }
    })
}

fn lagged(lost_events: u64) -> EdgeError {
    EdgeError::invalid_state()
        .with_reason(SUBSCRIPTION_LAGGED)
        .with_param("lost_events", lost_events.to_string())
}

// How many signals the listener missed is unknowable, so this verdict carries
// no `lost_events`; the reason code is what clients key on.
fn signals_lost() -> EdgeError {
    EdgeError::invalid_state().with_reason(SUBSCRIPTION_LAGGED)
}

fn into_union(event: ClientEvent) -> Option<NotifierNotificationEvent> {
    Some(match event {
        ClientEvent::Added(notification) => {
            NotifierNotificationEvent::NotificationAdded(NotificationAdded {
                notification: NotificationNode::from(notification.as_ref()),
            })
        }
        ClientEvent::Read { ids, read_at } => {
            NotifierNotificationEvent::NotificationsRead(NotificationsRead {
                ids: ids.into_iter().map(|id| ID(id.to_string())).collect(),
                read_at,
            })
        }
        ClientEvent::Deleted { ids } => {
            NotifierNotificationEvent::NotificationsDeleted(NotificationsDeleted {
                ids: ids.into_iter().map(|id| ID(id.to_string())).collect(),
            })
        }
        ClientEvent::SignalsLost => return None,
    })
}

async fn scoped_tx<'a>(ctx: &Context<'a>) -> Result<sqlx::Transaction<'a, sqlx::Postgres>> {
    let state = ctx
        .data::<AppState>()
        .map_err(|_| EdgeError::internal("missing app state in context"))?;
    let recipient = recipient(ctx)?;
    let mut tx = state.app_pool.begin().await.map_err(db_error)?;
    sqlx::query("SELECT set_config('app.current_user_id', $1, true)")
        .bind(recipient.0.to_string())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
    Ok(tx)
}

fn parse_id(id: Option<ID>) -> Result<Option<Uuid>> {
    match id {
        Some(id) => Ok(Some(require_id(&id)?)),
        None => Ok(None),
    }
}

fn require_id(id: &ID) -> Result<Uuid> {
    Uuid::parse_str(id.as_str()).map_err(|_| EdgeError::bad_user_input())
}

#[cfg(test)]
mod tests {
    use super::*;
    use br_core_auth::{AuthMethod, PassportClaims};

    fn human(user_id: Uuid, impersonator: Option<Uuid>) -> Passport {
        Passport::human(
            user_id,
            false,
            true,
            AuthMethod::Jwt,
            impersonator,
            PassportClaims::new(),
        )
    }

    #[test]
    fn a_direct_human_is_their_own_recipient() {
        let user_id = Uuid::now_v7();
        let resolved = resolve_recipient(&human(user_id, None)).expect("a human is a recipient");
        assert_eq!(resolved.0, user_id);
    }

    #[test]
    fn an_impersonating_admin_stays_their_own_recipient() {
        let admin_id = Uuid::now_v7();
        let impersonated_id = Uuid::now_v7();
        let resolved = resolve_recipient(&human(impersonated_id, Some(admin_id)))
            .expect("an impersonating admin is a recipient");
        assert_eq!(
            resolved.0, admin_id,
            "the acting human owns the notifications, never the impersonated user"
        );
    }

    #[test]
    fn a_lagged_stream_ends_on_a_verdict_the_client_can_key_on() {
        let verdict = lagged(12);
        assert_eq!(
            verdict.code().as_str(),
            "INVALID_STATE",
            "a truncated stream is an unusable session, not a client mistake nor a server bug"
        );
        assert_eq!(verdict.reason_code(), Some(SUBSCRIPTION_LAGGED));
        assert_eq!(
            verdict.params().get("lost_events").map(String::as_str),
            Some("12"),
            "the client is told how much it lost before it resnapshots"
        );
    }

    #[tokio::test]
    async fn an_overflowed_stream_serves_the_verdict_and_then_ends() {
        let (sender, receiver) = broadcast::channel(2);
        for _ in 0..3 {
            sender
                .send(ClientEvent::Deleted { ids: Vec::new() })
                .expect("the receiver is open");
        }

        let served: Vec<_> = until_first_lag(receiver).collect().await;

        assert_eq!(
            served.len(),
            1,
            "a truncated stream must stop, never keep serving a fold that lost facts"
        );
        let Some(Err(verdict)) = served.into_iter().next() else {
            panic!("the lag must surface as a verdict the client can read");
        };
        assert_eq!(verdict.reason_code(), Some(SUBSCRIPTION_LAGGED));
    }

    #[tokio::test]
    async fn lost_signals_end_the_stream_on_the_lagged_verdict_after_the_buffered_facts() {
        let (sender, receiver) = broadcast::channel(8);
        sender
            .send(ClientEvent::Deleted { ids: Vec::new() })
            .expect("the receiver is open");
        sender
            .send(ClientEvent::SignalsLost)
            .expect("the receiver is open");
        sender
            .send(ClientEvent::Deleted { ids: Vec::new() })
            .expect("the receiver is open");

        let served: Vec<_> = until_first_lag(receiver).collect().await;

        assert_eq!(
            served.len(),
            2,
            "the fact before the gap is served, then the verdict, then nothing"
        );
        assert!(matches!(
            served[0],
            Ok(NotifierNotificationEvent::NotificationsDeleted(_))
        ));
        let Err(verdict) = &served[1] else {
            panic!("the gap must surface as a verdict the client can read");
        };
        assert_eq!(verdict.code().as_str(), "INVALID_STATE");
        assert_eq!(
            verdict.reason_code(),
            Some(SUBSCRIPTION_LAGGED),
            "the client already re-reads on this reason, so a listener gap reuses it"
        );
        assert!(
            verdict.params().get("lost_events").is_none(),
            "the number of signals lost while the listener was down is unknown"
        );
    }

    #[test]
    fn a_service_is_never_a_recipient() {
        let passport = Passport::service(Uuid::now_v7(), PassportClaims::new());
        assert!(resolve_recipient(&passport).is_none());
    }
}
