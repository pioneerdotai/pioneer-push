use sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection, DatabaseTransaction, DbErr,
    TransactionTrait,
};
use sha2::{Digest, Sha256};
use std::time::Duration;
use uuid::Uuid;

// PostgreSQL-specific atomic transitions and SKIP LOCKED queries use bound parameters.
macro_rules! sql {
    ($sql:expr $(, $v:expr)* $(,)?) => {
        sea_orm::Statement::from_sql_and_values(sea_orm::DbBackend::Postgres,$sql,[$(sea_orm::Value::from($v)),*])
    }
}

pub fn hash(s: &str) -> Vec<u8> {
    Sha256::digest(s.as_bytes()).to_vec()
}

pub async fn open(project: Uuid) -> anyhow::Result<DatabaseConnection> {
    let mut cfg = ConnectOptions::new(crate::secret("DATABASE_URL")?);
    cfg.sqlx_logging(false)
        .max_connections(20)
        .acquire_timeout(Duration::from_secs(5));
    let db = Database::connect(cfg)
        .await
        .map_err(|_| anyhow::anyhow!("PostgreSQL connection failed"))?;
    let tx = db.begin().await?;
    tx.execute_unprepared(
        "SELECT pg_advisory_xact_lock(101001);
        CREATE TABLE IF NOT EXISTS push_schema(version int PRIMARY KEY, checksum bytea NOT NULL)",
    )
    .await?;
    let migrations = [
        include_str!("../migrations/001_push.sql"),
        include_str!("../migrations/002_metadata_only.sql"),
        include_str!("../migrations/003_relay.sql"),
        include_str!("../migrations/004_mentions.sql"),
    ];
    let applied = tx
        .query_all_raw(sql!(
            "SELECT version, checksum FROM push_schema ORDER BY version"
        ))
        .await?;
    anyhow::ensure!(applied.len() <= migrations.len(), "newer push schema");
    for (index, migration) in migrations.iter().enumerate() {
        let version = index as i32 + 1;
        let checksum = hash(migration);
        if let Some(row) = applied.get(index) {
            anyhow::ensure!(
                row.try_get::<i32>("", "version")? == version
                    && row.try_get::<Vec<u8>>("", "checksum")? == checksum,
                "unexpected push schema at migration {version}"
            );
            continue;
        }
        tx.execute_unprepared(migration).await?;
        tx.execute_raw(sql!(
            "INSERT INTO push_schema VALUES ($1,$2)",
            version,
            checksum
        ))
        .await?;
    }
    if applied.is_empty() {
        tx.execute_raw(sql!(
            "INSERT INTO push_project(project_id) VALUES ($1)",
            project
        ))
        .await?;
    }
    anyhow::ensure!(
        tx.query_one_raw(sql!(
            "SELECT 1 FROM push_project WHERE project_id=$1",
            project
        ))
        .await?
        .is_some(),
        "database belongs to a different Expo project"
    );
    tx.commit().await?;
    Ok(db)
}

// Return zero on admission, otherwise the minimum delay to the next window.
pub async fn limit(
    tx: &DatabaseTransaction,
    scope: &str,
    key: &str,
    seconds: i64,
    max: i32,
    count: i32,
) -> Result<i64, DbErr> {
    let row = tx.query_one_raw(sql!(
            "INSERT INTO rate_window(scope,key_hash,deadline,used)
        VALUES ($1,$2,ceil(extract(epoch FROM clock_timestamp()))::bigint+$3,$4)
        ON CONFLICT(scope,key_hash) DO UPDATE SET
          used=CASE WHEN rate_window.deadline<=excluded.deadline-$3 THEN $4 ELSE rate_window.used+$4 END,
          deadline=CASE WHEN rate_window.deadline<=excluded.deadline-$3 THEN excluded.deadline ELSE rate_window.deadline END
        RETURNING used,deadline",
            scope, hash(key), seconds, count,
        )).await?.unwrap();
    Ok(if row.try_get::<i32>("", "used")? > max {
        (row.try_get::<i64>("", "deadline")? - crate::now()).max(1)
    } else {
        0
    })
}
pub async fn lock(tx: &DatabaseTransaction, key: &str) -> Result<(), DbErr> {
    tx.query_one_raw(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1,101))",
        key
    ))
    .await?;
    Ok(())
}
