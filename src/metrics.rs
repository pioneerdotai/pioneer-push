use crate::Shared;
use axum::{extract::State, http::StatusCode, response::IntoResponse};
use sea_orm::ConnectionTrait;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default)]
pub struct Metrics {
    pub requests: AtomicU64,
    pub errors: AtomicU64,
    pub throttled: AtomicU64,
    pub sends: AtomicU64,
    pub receipts: AtomicU64,
    pub retries: AtomicU64,
    pub verified: AtomicU64,
    pub worker_errors: AtomicU64,
}
pub async fn ready(State(app): State<Shared>) -> StatusCode {
    match app
        .db
        .query_one_raw(sql!("SELECT 1 FROM push_project"))
        .await
    {
        Ok(Some(_)) => StatusCode::OK,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    }
}
pub async fn show(State(app): State<Shared>) -> Result<impl IntoResponse, StatusCode> {
    use std::fmt::Write;
    let m = &app.metrics;
    let mut out = String::new();
    for (k, c) in [
        ("requests", &m.requests),
        ("errors", &m.errors),
        ("throttled", &m.throttled),
        ("sent", &m.sends),
        ("receipts", &m.receipts),
        ("retries", &m.retries),
        ("verified", &m.verified),
        ("worker_errors", &m.worker_errors),
    ] {
        writeln!(out, "pioneer_push_{k}_total {}", c.load(Relaxed)).unwrap();
    }
    let rows = app.db.query_all_raw(sql!(
            "SELECT 'delivery_'||status AS name,count(*) AS n FROM delivery GROUP BY status
        UNION ALL SELECT 'device_'||state,count(*) FROM push_device GROUP BY state
        UNION ALL SELECT 'pending_verifications',count(*) FROM device_attempt WHERE consumed_at IS NULL AND NOT invalidated AND failures<3 AND expires_at>$1
        UNION ALL SELECT 'rejected_proofs',count(*) FROM device_attempt WHERE failures>=3
        UNION ALL SELECT 'ticket_failures',count(*) FROM expo_attempt WHERE status='failed' AND ticket IS NULL
        UNION ALL SELECT 'receipt_failures',count(*) FROM expo_attempt WHERE status='failed' AND ticket IS NOT NULL
        UNION ALL SELECT 'paused',count(*) FROM push_project WHERE paused_reason IS NOT NULL
        UNION ALL SELECT 'oldest_due_seconds',greatest(0,$1-min(due_at)) FROM delivery WHERE status='queued'
        UNION ALL SELECT 'pending_receipts',count(*) FROM expo_attempt WHERE status='waiting'",
            crate::now(),
        ))
        .await.map_err(|_|StatusCode::SERVICE_UNAVAILABLE)?;
    for row in rows {
        let name: String = row
            .try_get("", "name")
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let n: i64 = row
            .try_get("", "n")
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        writeln!(out, "pioneer_push_{name} {n}").unwrap();
    }
    Ok(([("content-type", "text/plain; version=0.0.4")], out))
}
