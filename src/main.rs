#[macro_use]
mod db;
mod api;
#[allow(dead_code)]
// Regenerate the complete schema even for tables using PostgreSQL atomic operations.
mod entity;
mod expo;
mod metrics;
mod worker;
use anyhow::{Context, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sea_orm::DatabaseConnection;
use std::{env, net::SocketAddr, sync::Arc, time::Duration};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

pub struct App {
    db: DatabaseConnection,
    project: Uuid,
    secret: Vec<u8>,
    provider: expo::Provider,
    wake: Notify,
    metrics: metrics::Metrics,
    trusted_proxy: Option<std::net::IpAddr>,
}
type Shared = Arc<App>;
fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub fn secret(name: &str) -> anyhow::Result<String> {
    let val = match env::var(format!("{name}_FILE")) {
        Ok(file) => std::fs::read_to_string(file)?.trim().to_owned(),
        Err(_) => env::var(name).with_context(|| format!("missing {name}"))?,
    };
    ensure!(!val.trim().is_empty(), "empty {name}");
    Ok(val)
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .init();
    if env::args().nth(1).as_deref() == Some("health") {
        let mut address: SocketAddr = env::var("PUSH_BIND")
            .unwrap_or_else(|_| "127.0.0.1:8080".into())
            .parse()?;
        if address.ip().is_unspecified() {
            address.set_ip(if address.is_ipv6() {
                std::net::Ipv6Addr::LOCALHOST.into()
            } else {
                std::net::Ipv4Addr::LOCALHOST.into()
            });
        }
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()?
            .get(format!("http://{address}/health/ready"))
            .send()
            .await?
            .error_for_status()?;
        return Ok(());
    }
    let project = env::var("EXPO_PROJECT_ID")?.parse()?;
    let db = db::open(project).await?;
    match env::args().nth(1).as_deref() {
        Some("migrate") => return Ok(()),
        Some("pause") => {
            use sea_orm::ConnectionTrait;
            db.execute_raw(sql!("UPDATE push_project SET paused_reason='operator'"))
                .await?;
            return Ok(());
        }
        Some("resume") => {
            use sea_orm::ConnectionTrait;
            db.execute_raw(sql!("UPDATE push_project SET paused_reason=NULL"))
                .await?;
            return Ok(());
        }
        Some("serve") | None => {}
        _ => anyhow::bail!("expected serve, migrate, pause, resume or health"),
    }
    let key = URL_SAFE_NO_PAD.decode(secret("PUSH_CHALLENGE_KEY")?)?;
    ensure!(key.len() == 32, "PUSH_CHALLENGE_KEY must encode 32 bytes");
    let listen: SocketAddr = env::var("PUSH_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    let app = Arc::new(App {
        db,
        project,
        secret: key,
        provider: expo::Provider::new()?,
        wake: Notify::new(),
        metrics: Default::default(),
        trusted_proxy: env::var("PUSH_TRUSTED_PROXY")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| s.parse())
            .transpose()?,
    });
    let listener = tokio::net::TcpListener::bind(listen).await?;
    let (stop, rx) = watch::channel(false);
    let mut job = tokio::spawn(worker::run(app.clone(), rx));
    tracing::info!(address=%listener.local_addr()?,"Pioneer Push ready");
    let server = axum::serve(
        listener,
        api::router(app).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown());
    tokio::select! {
        res=server=>res?,
        res=&mut job=>anyhow::bail!("worker stopped unexpectedly: {res:?}"),
    }
    stop.send_replace(true);
    tokio::time::timeout(Duration::from_secs(25), job).await??;
    Ok(())
}
async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::*;
        let mut term = signal(SignalKind::terminate()).expect("SIGTERM");
        tokio::select! {_=term.recv()=>(),_=tokio::signal::ctrl_c()=>()}
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
