use super::*;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    subscription_id: Uuid,
    send_token: String,
}
pub(super) async fn create(State(app): State<Shared>, auth: Auth, Body(r): Body<Create>) -> Reply {
    if !token(&r.send_token) {
        return Err(Error::Bad);
    }
    let tx = app.db.begin().await?;
    // Serialize uniqueness checks across both token namespaces.
    db::lock(&tx, "registration").await?;
    let d = owner(&tx, &auth.digest).await?;
    if d.state != "active" {
        return Err(Error::Expired);
    }
    let digest = db::hash(&r.send_token);
    if tx.query_one_raw(sql!(
            "SELECT 1 FROM push_device WHERE digest=$1 UNION ALL SELECT 1 FROM device_attempt WHERE digest=$1",
            digest.clone(),
         )).await?.is_some() {
            return Err(Error::Conflict);
        }
    let saved=tx.execute_raw(sql!(
            "INSERT INTO subscription(id,device_id,digest) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
            r.subscription_id, d.id, digest.clone(),
        )).await?.rows_affected();
    let s = sub::Entity::find_by_id(r.subscription_id)
        .one(&tx)
        .await?
        .ok_or(Error::Conflict)?;
    if s.device_id != d.id || s.digest != digest {
        return Err(Error::Conflict);
    }
    if s.revoked_at.is_some() {
        return Err(Error::Expired);
    }
    if saved > 0 {
        rate(&tx, "new_sub", &d.id.to_string(), 3600, 60).await?
    }
    tx.commit().await?;
    Ok(Json(sub_json(&s)))
}

enum Role {
    Device,
    Sender,
    Either,
}
async fn authorized(
    tx: &Tx,
    auth: &Auth,
    id: Uuid,
    role: Role,
) -> Result<(device::Model, sub::Model)> {
    // All mutations lock owner before subscription, including address transfer.
    let s = sub::Entity::find_by_id(id)
        .one(tx)
        .await?
        .ok_or(Error::Missing)?;
    let d = device::Entity::find_by_id(s.device_id)
        .lock_exclusive()
        .one(tx)
        .await?
        .ok_or(Error::Missing)?;
    let s = sub::Entity::find_by_id(id)
        .lock_exclusive()
        .one(tx)
        .await?
        .ok_or(Error::Missing)?;
    let allowed = match role {
        Role::Device => d.digest == auth.digest,
        Role::Sender => s.digest == auth.digest,
        Role::Either => s.digest == auth.digest || d.digest == auth.digest,
    };
    if !allowed {
        return Err(Error::Denied);
    }
    if !matches!(role, Role::Either) && (s.revoked_at.is_some() || d.state != "active") {
        return Err(Error::Expired);
    }
    Ok((d, s))
}
pub(super) async fn check(State(app): State<Shared>, auth: Auth, Path(id): Path<String>) -> Reply {
    let id = id.parse().map_err(|_| Error::Bad)?;
    let tx = app.db.begin().await?;
    authorized(&tx, &auth, id, Role::Sender).await?;
    Ok(Json(json!({"subscriptionId":id,"active":true})))
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Toggle {
    enabled: bool,
    expected_revision: i64,
}
pub(super) async fn toggle(
    State(app): State<Shared>,
    auth: Auth,
    Path(id): Path<String>,
    Body(r): Body<Toggle>,
) -> Reply {
    let id = id.parse().map_err(|_| Error::Bad)?;
    if !(0..=9007199254740991).contains(&r.expected_revision) {
        return Err(Error::Bad);
    }
    let tx = app.db.begin().await?;
    let (_, mut s) = authorized(&tx, &auth, id, Role::Device).await?;
    if s.revision == r.expected_revision + 1 && s.enabled == r.enabled {
        return Ok(Json(sub_json(&s)));
    }
    if s.revision != r.expected_revision {
        return Err(Error::Conflict);
    }
    tx.execute_raw(sql!(
        "UPDATE subscription SET revision=revision+1,enabled=$2 WHERE id=$1",
        id,
        r.enabled
    ))
    .await?;
    tx.commit().await?;
    s.revision += 1;
    s.enabled = r.enabled;
    Ok(Json(sub_json(&s)))
}
pub(super) async fn revoke(
    State(app): State<Shared>,
    auth: Auth,
    Path(id): Path<String>,
) -> Result<StatusCode> {
    let id = id.parse().map_err(|_| Error::Bad)?;
    let tx = app.db.begin().await?;
    let (d, s) = authorized(&tx, &auth, id, Role::Either).await?;
    if s.revoked_at.is_none() {
        tx.execute_raw(sql!(
            "UPDATE subscription SET revoked_at=$2,revision=revision+1 WHERE id=$1",
            id,
            now()
        ))
        .await?;
        cancel(&tx, d.id).await?;
    }
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Event {
    subscription_id: Uuid,
    event_id: Uuid,
    expires_at: i64,
    #[serde(rename = "type")]
    category: String,
    #[serde(flatten)]
    fields: relay::Fields,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Test {
    subscription_id: Uuid,
    event_id: Uuid,
}
type Accepted = Result<(StatusCode, Json<Value>)>;
pub(super) async fn event(
    State(app): State<Shared>,
    auth: Auth,
    Body(mut r): Body<Event>,
) -> Accepted {
    if !(1..=9007199254740991).contains(&r.expires_at) {
        return Err(Error::Bad);
    }
    match r.category.as_str() {
        relay::DISMISS => relay::prepare_dismiss(&mut r.fields, r.event_id)?,
        category if TYPES.contains(&category) => relay::validate(&r.fields)?,
        _ => return Err(Error::Bad),
    }
    enqueue(app, auth, r.subscription_id, r.event_id, Some(r)).await
}
pub(super) async fn test(State(app): State<Shared>, auth: Auth, Body(r): Body<Test>) -> Accepted {
    enqueue(app, auth, r.subscription_id, r.event_id, None).await
}
async fn enqueue(app: Shared, auth: Auth, id: Uuid, event: Uuid, data: Option<Event>) -> Accepted {
    let tx = app.db.begin().await?;
    let (kind, role) = if data.is_some() {
        ("event", Role::Sender)
    } else {
        ("test", Role::Device)
    };
    let (d, s) = authorized(&tx, &auth, id, role).await?;
    let time = now();
    let (category, expiry, fields) = match data {
        Some(r) => (Some(r.category), r.expires_at, r.fields),
        None => (None, time + 300, relay::Fields::new()),
    };
    if expiry <= time {
        return Err(Error::Expired);
    }
    let accepted = |key: Uuid, suppressed: bool| {
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({"deliveryId":key,"result":if suppressed{"suppressed"}else{"queued"}})),
        ))
    };
    let suppressed = !d.enabled
        || !s.enabled
        || category.as_deref().is_some_and(|c| {
            c != relay::DISMISS && !d.kinds.as_array().is_some_and(|v| v.iter().any(|k| k == c))
        });
    let inline = !fields.is_empty();
    use delivery::Column as C;
    // Queued templates are read-only here. The worker may already hold the
    // delivery lock while referencing the device in a new attempt.
    let lookup = delivery::Entity::find()
        .filter(C::SubscriptionId.eq(id))
        .filter(C::Kind.eq(kind))
        .filter(C::EventId.eq(event));
    let prior = lookup.one(&tx).await?;
    if let Some(old) = &prior {
        if old.relay != inline
            || old.event_type != category
            || (kind == "event" && expiry != old.expires_at)
        {
            return Err(Error::Conflict);
        }
        if !inline || old.suppressed {
            return accepted(old.id, old.suppressed);
        }
        let old = delivery::Entity::find_by_id(old.id)
            .lock_exclusive()
            .one(&tx)
            .await?
            .ok_or(Error::Expired)?;
        match old.status.as_str() {
            "sending" | "queued" if old.due_at > time => {
                return Err(Error::RetryAfter(old.due_at - time));
            }
            "sending" | "queued" => {}
            "expired" | "cancelled" => return Err(Error::Expired),
            "failed" => {
                // A later negative receipt does not change the original HTTP decision.
                if tx
                    .query_one_raw(sql!(
                        "SELECT 1 FROM expo_attempt WHERE delivery_id=$1 AND ticket IS NOT NULL",
                        old.id
                    ))
                    .await?
                    .is_some()
                {
                    return accepted(old.id, false);
                }
                return Err(match old.failure.as_deref() {
                    Some("too_large") => Error::Large,
                    Some("unregistered") => Error::Expired,
                    _ => Error::Bad,
                });
            }
            _ => return accepted(old.id, false),
        }
        if suppressed {
            tx.execute_raw(sql!(
                "UPDATE delivery SET status='suppressed',suppressed=true,claim=NULL WHERE id=$1",
                old.id
            ))
            .await?;
            tx.commit().await?;
            return accepted(old.id, true);
        }
    }
    // Only regular notifications have a 30-second clock skew allowance.
    let max = match category.as_deref() {
        Some(relay::DISMISS) => 3600,
        Some("approval.requested" | "input.requested") => 600 + 30,
        Some("task.review_requested" | "invitation.received") => 86400 + 30,
        _ => 3600 + 30,
    };
    if expiry > time + max {
        return Err(Error::Bad);
    }
    let (job, attempts) = if let Some(old) = prior {
        (old.id, old.attempts)
    } else {
        let key = d.id.to_string();
        rate(&tx, "device", &key, 60, 60).await?;
        rate(&tx, "sub", &id.to_string(), 60, 30).await?;
        if kind == "test" {
            rate(&tx, "test", &key, 60, 3).await?;
        }
        let status = if suppressed { "suppressed" } else { "queued" };
        let job = Uuid::new_v4();
        tx.execute_raw(sql!(
            "INSERT INTO delivery(id,subscription_id,event_id,kind,event_type,suppressed,status,expires_at,created_at,due_at,relay)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$9,$10)",
            job, id, event, kind, category.clone(), suppressed, status, expiry, time, inline,
        )).await?;
        (job, 0)
    };
    if inline && !suppressed {
        let message = relay::message(
            fields,
            &d,
            id,
            event,
            category.as_deref().ok_or(Error::Bad)?,
            expiry,
            time,
        )?;
        relay::send(&app, tx, job, &d, attempts, time, message).await?;
    } else {
        tx.commit().await?;
        if !suppressed {
            app.wake.notify_one()
        }
    }
    accepted(job, suppressed)
}
