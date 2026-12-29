use crate::{
    Shared, api,
    expo::{self, Outcome},
    now,
};
use sea_orm::{
    ConnectionTrait, DatabaseTransaction as Tx, DbErr, FromQueryResult, TransactionTrait,
};
use serde_json::{Value, json};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::sync::watch;
use uuid::Uuid;

type Result<T> = std::result::Result<T, DbErr>;
const RECEIPT_DELAY: i64 = 900;
const LEASE: i64 = 45;
pub async fn run(app: Shared, mut stop: watch::Receiver<bool>) {
    let mut gc = 0;
    while !*stop.borrow() {
        let delay = match cycle(&app, &mut gc).await {
            Ok(more) => {
                if more {
                    0
                } else {
                    1500
                }
            }
            Err(_) => {
                app.metrics.worker_errors.fetch_add(1, Relaxed);
                tracing::error!("push worker database error");
                2000
            }
        };
        tokio::select! {
            _=stop.changed()=>break,
            _=app.wake.notified()=>{},
            _=tokio::time::sleep(Duration::from_millis(delay))=>{}
        }
    }
}
async fn cycle(app: &Shared, gc: &mut i64) -> Result<bool> {
    if now() >= *gc {
        cleanup(app).await?;
        *gc = now() + 60;
    }
    let receipts = check_receipts(app).await?;
    let jobs = claim(app).await?;
    if jobs.is_empty() {
        return Ok(receipts);
    }
    let messages = jobs.iter().map(|(_, msg)| msg.clone()).collect();
    app.metrics.sends.fetch_add(jobs.len() as u64, Relaxed);
    let results = app.provider.send(messages).await;
    for ((job, _), outcome) in jobs.into_iter().zip(results) {
        complete(app, &job, outcome, false).await?;
    }
    Ok(true)
}
async fn cleanup(app: &Shared) -> Result<()> {
    app.db.execute_unprepared("DELETE FROM rate_window WHERE deadline<extract(epoch FROM now())-3600;
        DELETE FROM delivery WHERE expires_at <= floor(extract(epoch FROM now()))::bigint
          AND status <> 'waiting'
          AND (status <> 'sending' OR due_at <= floor(extract(epoch FROM now()))::bigint)
          AND NOT EXISTS(SELECT 1 FROM expo_attempt WHERE delivery_id=delivery.id AND status='waiting');
        DELETE FROM device_attempt WHERE coalesce(consumed_at,expires_at)<extract(epoch FROM now())-86400
          AND NOT EXISTS(SELECT 1 FROM delivery WHERE event_id=device_attempt.id AND kind='verify' AND status IN ('queued','sending'))").await?;
    Ok(())
}
#[derive(FromQueryResult)]
struct Candidate {
    id: Uuid,
    event_id: Uuid,
    subscription_id: Option<Uuid>,
    kind: String,
    event_type: Option<String>,
    expires_at: i64,
    attempts: i32,
    device_id: Option<Uuid>,
    generation: Option<i64>,
    address: Option<String>,
    locale: Option<String>,
    allowed: Option<bool>,
    salt: Option<Uuid>,
    nonce_digest: Option<Vec<u8>>,
}
#[derive(FromQueryResult)]
pub(crate) struct Job {
    id: Uuid,
    delivery_id: Uuid,
    device_id: Option<Uuid>,
    generation: i64,
    attempt_no: i32,
    sent_at: i64,
    ticket: Option<String>,
    receipt_claim: Option<Uuid>,
}
fn message(app: &Shared, row: &Candidate, time: i64) -> Option<Value> {
    let to = row.address.as_deref()?;
    let ttl = row.expires_at - time;
    if row.kind == "verify" {
        let nonce = api::challenge(app, row.event_id, row.salt?);
        if row.nonce_digest.as_deref() != Some(&crate::db::hash(&nonce)) {
            return None;
        }
        return Some(json!({"to":to,"contentAvailable":true,"ttl":ttl,
            "data":{"v":1,"kind":"verify","attemptId":row.event_id,"nonce":nonce}}));
    }
    let mut data =
        json!({"v":1,"kind":row.kind,"subscriptionId":row.subscription_id,"eventId":row.event_id});
    if let Some(t) = &row.event_type {
        data["type"] = json!(t)
    }
    let body = expo::text(
        row.locale.as_deref().unwrap_or("en"),
        row.event_type.as_deref().unwrap_or("test"),
    );
    let value = json!({
        "to": to, "title": "Pioneer", "body": body, "data": data,
        "ttl": ttl, "sound": "default"
    });
    (value.to_string().len() <= 3800).then_some(value)
}
async fn claim(app: &Shared) -> Result<Vec<(Job, Value)>> {
    let tx = app.db.begin().await?;
    let time = now();
    if tx
        .query_one_raw(sql!(
            "SELECT 1 FROM push_project WHERE paused_reason IS NULL"
        ))
        .await?
        .is_none()
    {
        return Ok(vec![]);
    }
    let rows = tx.query_all_raw(sql!(
            "SELECT q.id,q.event_id,q.subscription_id,q.kind,q.event_type,q.expires_at,q.attempts,
        d.id AS device_id,d.generation,coalesce(a.address,d.address) AS address,d.locale,a.salt,a.nonce_digest,
        CASE WHEN q.kind='verify' THEN a.consumed_at IS NULL AND NOT a.invalidated AND a.failures<3
        ELSE s.revoked_at IS NULL AND s.enabled AND d.state='active' AND d.enabled
          AND (q.kind='test' OR d.kinds ? q.event_type) END AS allowed
        FROM delivery q LEFT JOIN subscription s ON s.id=q.subscription_id
        LEFT JOIN push_device d ON d.id=s.device_id
        LEFT JOIN device_attempt a ON q.kind='verify' AND a.id=q.event_id
        WHERE NOT q.relay AND q.status IN ('queued','sending') AND q.due_at<=$1
        ORDER BY q.due_at,q.id LIMIT 100 FOR UPDATE OF q SKIP LOCKED",
            time,
        )).await?;
    let mut jobs = vec![];
    // A rejected envelope is retried on its own. A malformed address cannot
    // cause its valid neighbours to fail repeatedly.
    for raw in rows {
        let r = Candidate::from_query_result(&raw, "")?;
        let isolated = r.kind == "verify" || r.attempts > 0;
        if isolated && !jobs.is_empty() {
            break;
        }
        if r.attempts > 0 {
            tx.execute_raw(sql!(
            "UPDATE expo_attempt SET status='unknown',error_class='lease_lost' WHERE delivery_id=$1 AND status='sending'",
            r.id,
        )).await?;
        }
        let msg = message(app, &r, time);
        let skip = if r.expires_at <= time {
            Some("expired")
        } else if r.allowed != Some(true) {
            Some("cancelled")
        } else if r.attempts >= 8 || msg.is_none() {
            Some("failed")
        } else {
            None
        };
        if let Some(status) = skip {
            tx.execute_raw(sql!(
                "UPDATE delivery SET status=$2,claim=NULL WHERE id=$1",
                r.id,
                status
            ))
            .await?;
            continue;
        }
        let job = start_attempt(
            &tx,
            r.id,
            r.device_id,
            r.generation.unwrap_or(0),
            r.attempts,
            time,
        )
        .await?;
        jobs.push((job, msg.unwrap()));
        if isolated {
            break;
        }
    }
    // Across replicas, reserve 2 ms per message, with a single batch burst.
    if !jobs.is_empty() && tx.execute_raw(sql!(
        "UPDATE push_project SET next_send_ms=(extract(epoch FROM clock_timestamp())*1000)::bigint+$1
         WHERE next_send_ms <= (extract(epoch FROM clock_timestamp())*1000)::bigint AND paused_reason IS NULL",
         2*jobs.len() as i64)).await?.rows_affected()==0 {
        tx.rollback().await?;
        tokio::time::sleep(Duration::from_millis(20)).await;
        app.wake.notify_one();
        return Ok(vec![]);
    }
    tx.commit().await?;
    Ok(jobs)
}

pub(crate) async fn start_attempt(
    tx: &Tx,
    delivery_id: Uuid,
    device_id: Option<Uuid>,
    generation: i64,
    attempts: i32,
    time: i64,
) -> Result<Job> {
    let job = Job {
        id: Uuid::new_v4(),
        delivery_id,
        device_id,
        generation,
        attempt_no: attempts + 1,
        sent_at: time,
        ticket: None,
        receipt_claim: None,
    };
    tx.execute_raw(sql!(
        "INSERT INTO expo_attempt(id,delivery_id,device_id,generation,attempt_no,status,sent_at)
           VALUES($1,$2,$3,$4,$5,'sending',$6)",
        job.id,
        delivery_id,
        job.device_id,
        job.generation,
        job.attempt_no,
        time,
    ))
    .await?;
    tx.execute_raw(sql!(
        "UPDATE delivery SET attempts=attempts+1,claim=$2,status='sending',due_at=$3 WHERE id=$1",
        delivery_id,
        job.id,
        time + LEASE,
    ))
    .await?;
    Ok(job)
}

pub(crate) async fn relay(app: &Shared, job: Job, message: Value) -> Result<Outcome> {
    app.metrics.sends.fetch_add(1, Relaxed);
    let result = app
        .provider
        .send(vec![message])
        .await
        .pop()
        .expect("one outcome per send");
    complete(app, &job, result.clone(), false).await?;
    Ok(result)
}

async fn check_receipts(app: &Shared) -> Result<bool> {
    let time = now();
    let claim = Uuid::new_v4();
    let raw=app.db.query_all_raw(sql!(
            "WITH due AS (SELECT id FROM expo_attempt WHERE status='waiting' AND receipt_due<=$1
       ORDER BY receipt_due LIMIT 200 FOR UPDATE SKIP LOCKED)
       UPDATE expo_attempt a SET receipt_claim=$2,receipt_due=$3 FROM due WHERE a.id=due.id RETURNING a.*",
            time, claim, time+LEASE,
        )).await?;
    let jobs = raw
        .iter()
        .map(|r| Job::from_query_result(r, ""))
        .collect::<Result<Vec<_>>>()?;
    if jobs.is_empty() {
        return Ok(false);
    }
    let ids = jobs
        .iter()
        .map(|j| j.ticket.clone().expect("waiting ticket"))
        .collect::<Vec<_>>();
    let results = app.provider.receipts(&ids).await;
    app.metrics.receipts.fetch_add(jobs.len() as u64, Relaxed);
    for (job, outcome) in jobs.iter().zip(results) {
        complete(app, job, outcome, true).await?;
    }
    Ok(true)
}
async fn pause(tx: &Tx, reason: &str) -> Result<()> {
    tx.execute_raw(sql!("UPDATE push_project SET paused_reason=$1", reason))
        .await?;
    tracing::error!(
        reason,
        "Expo project paused; fix credentials and run resume"
    );
    Ok(())
}
async fn complete(app: &Shared, job: &Job, outcome: Outcome, receipt: bool) -> Result<()> {
    use Outcome::*;
    let tx = app.db.begin().await?;
    let time = now();
    // Serialize with token changes before locking delivery, mirroring API lock order.
    if outcome == Unregistered
        && let Some(id) = job.device_id
    {
        tx.query_one_raw(sql!(
            "SELECT id FROM push_device WHERE id=$1 FOR UPDATE",
            id
        ))
        .await?;
    }
    let Some(row)=tx.query_one_raw(sql!(
            "SELECT q.status,q.expires_at,q.claim,a.receipt_claim
       FROM delivery q JOIN expo_attempt a ON a.delivery_id=q.id WHERE q.id=$1 AND a.id=$2 FOR UPDATE OF q,a",
            job.delivery_id, job.id,
        )).await? else{return Ok(())};
    let current: String = row.try_get("", "status")?;
    let holder: Option<Uuid> = row.try_get("", "claim")?;
    let lease: Option<Uuid> = row.try_get("", "receipt_claim")?;
    if holder != Some(job.id)
        || (receipt && (lease != job.receipt_claim || current != "waiting"))
        || (!receipt && current != "sending")
    {
        return Ok(());
    }
    let expiry: i64 = row.try_get("", "expires_at")?;
    let mut due = time;
    let mut next = None;
    let mut ticket = job.ticket.clone();
    let mut error = None;
    let status = match outcome {
        Missing | Retry(_, _) | Pause(_) if receipt && time >= job.sent_at + 86400 => {
            error = Some("receipt_timeout");
            "unknown"
        }
        Ticket(id) => {
            ticket = Some(id);
            next = Some(time + RECEIPT_DELAY);
            "waiting"
        }
        Accepted => "accepted",
        Unregistered => {
            if let Some(id) = job.device_id {
                tx.execute_raw(sql!(
                    "UPDATE push_device SET state='suspended',updated_at=$3
                   WHERE id=$1 AND generation=$2 AND state='active'",
                    id,
                    job.generation,
                    time
                ))
                .await?;
            }
            error = Some("unregistered");
            "failed"
        }
        Permanent(e) => {
            error = Some(e);
            "failed"
        }
        Pause(e) => {
            pause(&tx, e).await?;
            error = Some(e);
            if receipt {
                next = Some((time + 300).min(job.sent_at + 86400));
                "waiting"
            } else {
                "queued"
            }
        }
        Missing | Retry(_, _) if receipt => {
            let delay = match outcome {
                Retry(_, s) => s.max(300),
                _ => 300,
            };
            next = Some((time + delay).min(job.sent_at + 86400));
            "waiting"
        }
        Retry(e, delay) => {
            error = Some(e);
            let backoff = (1_i64 << job.attempt_no).min(300);
            let jitter = i64::from(job.id.as_bytes()[0]) % backoff;
            due = time + delay.max(backoff + jitter);
            if job.attempt_no >= 8 {
                "failed"
            } else if due >= expiry {
                "expired"
            } else {
                app.metrics.retries.fetch_add(1, Relaxed);
                "queued"
            }
        }
        Missing => "unknown",
    };
    let attempt_status = if status == "queued" { "failed" } else { status };
    tx.execute_raw(sql!("UPDATE expo_attempt SET status=$2,ticket=$3,receipt_due=$4,receipt_claim=NULL,error_class=$5 WHERE id=$1",
            job.id,attempt_status,ticket,next,error)).await?;
    tx.execute_raw(sql!("UPDATE delivery SET status=$2,due_at=$3,failure=$4,claim=CASE WHEN $2='waiting' THEN claim ELSE NULL END WHERE id=$1",
        job.delivery_id,status,due,error)).await?;
    tx.commit().await?;
    Ok(())
}
