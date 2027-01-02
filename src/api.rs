use crate::{
    Shared, db,
    entity::{delivery, device_attempt as attempt, push_device as device, subscription as sub},
    now,
};
use axum::{
    Json, Router,
    extract::{ConnectInfo, DefaultBodyLimit, FromRequest, FromRequestParts, Path, Request, State},
    http::{StatusCode, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction as Tx, DbErr, EntityTrait, QueryFilter,
    QuerySelect, TransactionTrait,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    net::{IpAddr, SocketAddr},
    sync::atomic::Ordering::Relaxed,
};
use subtle::ConstantTimeEq;
use uuid::Uuid;

mod devices;
mod relay;
mod subscriptions;

pub(super) fn router(app: Shared) -> Router {
    let routes = Router::new()
        .route("/v1/devices/register", post(devices::register))
        .route("/v1/devices/token", put(devices::rotate))
        .route("/v1/devices/verify", post(devices::verify))
        .route("/v1/devices/me", get(devices::me))
        .route("/v1/devices/settings", put(devices::settings))
        .route("/v1/subscriptions", post(subscriptions::create))
        .route(
            "/v1/subscriptions/{id}",
            get(subscriptions::check)
                .put(subscriptions::toggle)
                .delete(subscriptions::revoke),
        )
        .route("/v1/notifications", post(subscriptions::event))
        .route("/v1/tests", post(subscriptions::test))
        .layer(DefaultBodyLimit::max(16384))
        .layer(middleware::from_fn_with_state(app.clone(), guard));
    routes
        .route("/health/live", get(|| async { StatusCode::OK }))
        .route("/health/ready", get(crate::metrics::ready))
        .route("/metrics", get(crate::metrics::show))
        .fallback(|| async { Error::Missing })
        .with_state(app)
}

type Result<T> = std::result::Result<T, Error>;
type Reply = Result<Json<Value>>;
#[derive(Debug)]
enum Error {
    Bad,
    Auth,
    Denied,
    Missing,
    Conflict,
    Expired,
    Large,
    Rate(i64),
    RetryAfter(i64),
    Busy,
}
impl From<DbErr> for Error {
    fn from(_: DbErr) -> Self {
        tracing::error!("database operation failed");
        Self::Busy
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        let (status, code) = match self {
            Self::Bad => (400, "invalid_request"),
            Self::Auth => (401, "unauthorized"),
            Self::Denied => (403, "forbidden"),
            Self::Missing => (404, "not_found"),
            Self::Conflict => (409, "conflict"),
            Self::Expired => (410, "expired"),
            Self::Large => (413, "too_large"),
            Self::Rate(_) => (429, "rate_limited"),
            Self::Busy | Self::RetryAfter(_) => (503, "unavailable"),
        };
        let mut res = (
            StatusCode::from_u16(status).unwrap(),
            Json(json!({"code":code,"requestId":Uuid::new_v4()})),
        )
            .into_response();
        if let Self::Rate(n) | Self::RetryAfter(n) = self {
            res.headers_mut().insert("retry-after", n.into());
        }
        res
    }
}

struct Body<T>(T);
impl<T: DeserializeOwned + Send, S: Send + Sync> FromRequest<S> for Body<T> {
    type Rejection = Error;
    async fn from_request(req: Request, s: &S) -> Result<Self> {
        Json::<T>::from_request(req, s)
            .await
            .map(|Json(v)| Self(v))
            .map_err(|e| {
                if e.status() == StatusCode::PAYLOAD_TOO_LARGE {
                    Error::Large
                } else {
                    Error::Bad
                }
            })
    }
}
fn token(s: &str) -> bool {
    s.len() == 43
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
struct Auth {
    digest: Vec<u8>,
    ip: IpAddr,
}
impl FromRequestParts<Shared> for Auth {
    type Rejection = Error;
    async fn from_request_parts(p: &mut Parts, _: &Shared) -> Result<Self> {
        let bearer = p
            .headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .filter(|v| token(v))
            .ok_or(Error::Auth)?;
        Ok(Auth {
            digest: db::hash(bearer),
            ip: *p.extensions.get::<IpAddr>().ok_or(Error::Busy)?,
        })
    }
}
async fn guard(
    State(app): State<Shared>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut req: Request,
    next: Next,
) -> Response {
    app.metrics.requests.fetch_add(1, Relaxed);
    let ip = if Some(peer.ip()) == app.trusted_proxy {
        req.headers()
            .get("x-real-ip")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok())
            .unwrap_or(peer.ip())
    } else {
        peer.ip()
    };
    req.extensions_mut().insert(ip);
    let mut res = match request_limit(&app, ip).await {
        Ok(()) => next.run(req).await,
        Err(e) => e.into_response(),
    };
    if res.status().is_client_error() || res.status().is_server_error() {
        app.metrics.errors.fetch_add(1, Relaxed);
    }
    if res.status() == 429 {
        app.metrics.throttled.fetch_add(1, Relaxed);
    }
    res.headers_mut().insert(
        "cache-control",
        axum::http::HeaderValue::from_static("no-store"),
    );
    res
}
async fn request_limit(app: &Shared, ip: IpAddr) -> Result<()> {
    let tx = app.db.begin().await?;
    rate(&tx, "requests", &ip.to_string(), 60, 1200).await?;
    tx.commit().await?;
    Ok(())
}
async fn rate(tx: &Tx, scope: &str, key: &str, period: i64, n: i32) -> Result<()> {
    match db::limit(tx, scope, key, period, n, 1).await? {
        0 => Ok(()),
        x => Err(Error::Rate(x)),
    }
}
async fn owner(tx: &Tx, digest: &[u8]) -> Result<device::Model> {
    let d = device::Entity::find()
        .filter(device::Column::Digest.eq(digest.to_vec()))
        .lock_exclusive()
        .one(tx)
        .await?
        .ok_or(Error::Auth)?;
    if d.state == "revoked" {
        return Err(Error::Expired);
    }
    Ok(d)
}
pub(super) fn challenge(app: &Shared, id: Uuid, salt: Uuid) -> String {
    let mut h = Hmac::<sha2::Sha256>::new_from_slice(&app.secret).expect("HMAC key");
    h.update(b"push/verify/v1");
    h.update(id.as_bytes());
    h.update(salt.as_bytes());
    URL_SAFE_NO_PAD.encode(h.finalize().into_bytes())
}
pub(super) const TYPES: [&str; 11] = [
    "approval.requested",
    "input.requested",
    "turn.completed",
    "turn.failed",
    "task.completed",
    "task.failed",
    "task.review_requested",
    "workflow.completed",
    "workflow.failed",
    "invitation.received",
    "message.mentioned",
];

fn sub_json(s: &sub::Model) -> Value {
    json!({"subscriptionId":s.id,"enabled":s.enabled,"revision":s.revision})
}
fn settings_json(d: &device::Model) -> Value {
    json!({"enabled":d.enabled,"revision":d.revision,"enabledTypes":d.kinds,"locale":d.locale})
}
async fn snapshot(tx: &Tx, d: &device::Model) -> Reply {
    let subs = sub::Entity::find()
        .filter(sub::Column::DeviceId.eq(d.id))
        .filter(sub::Column::RevokedAt.is_null())
        .all(tx)
        .await?;
    Ok(Json(
        json!({"deviceId":d.id,"generation":d.generation,"state":d.state,"settings":settings_json(d),"subscriptions":subs.iter().map(sub_json).collect::<Vec<_>>()}),
    ))
}
async fn cancel(tx: &Tx, device_id: Uuid) -> Result<()> {
    tx.execute_raw(sql!(
            "UPDATE delivery SET status='cancelled',claim=NULL WHERE status IN ('queued','sending')
        AND subscription_id IN (SELECT id FROM subscription WHERE device_id=$1 AND revoked_at IS NOT NULL)",
            device_id,
        )).await?;
    Ok(())
}
