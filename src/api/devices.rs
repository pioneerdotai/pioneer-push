use super::*;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Register {
    attempt_id: Uuid,
    project_id: Uuid,
    platform: String,
    expo_push_token: String,
}

fn valid_address(s: &str) -> bool {
    let Some(part) = s
        .strip_prefix("ExpoPushToken[")
        .or_else(|| s.strip_prefix("ExponentPushToken["))
        .and_then(|s| s.strip_suffix(']'))
    else {
        return false;
    };
    !part.is_empty()
        && s.len() <= 512
        && part
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}
type Pending = Result<(StatusCode, Json<Value>)>;
pub(super) async fn register(
    State(app): State<Shared>,
    auth: Auth,
    Body(r): Body<Register>,
) -> Pending {
    start(app, auth, r, false).await
}
pub(super) async fn rotate(
    State(app): State<Shared>,
    auth: Auth,
    Body(r): Body<Register>,
) -> Pending {
    start(app, auth, r, true).await
}

async fn start(app: Shared, auth: Auth, r: Register, rotation: bool) -> Pending {
    let address = r.expo_push_token;
    if !valid_address(&address) || !matches!(r.platform.as_str(), "android" | "ios") {
        return Err(Error::Bad);
    }
    if r.project_id != app.project {
        return Err(Error::Denied);
    }
    let tx = app.db.begin().await?;
    // Serialize only address ownership changes, never Expo HTTP.
    db::lock(&tx, "registration").await?;
    // A paused worker cannot send a challenge. Surface it on retries too,
    // without using up the address quota or replacing an existing attempt.
    if tx
        .query_one_raw(sql!(
            "SELECT 1 FROM push_project WHERE paused_reason IS NOT NULL"
        ))
        .await?
        .is_some()
    {
        return Err(Error::RetryAfter(60));
    }
    let time = now();
    let pending = |until| {
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({"attemptId":r.attempt_id,"expiresAt":until})),
        ))
    };
    if let Some(a) = attempt::Entity::find_by_id(r.attempt_id).one(&tx).await? {
        if a.digest != auth.digest {
            return Err(Error::Auth);
        }
        if a.rotation != rotation || a.address != address || a.platform != r.platform {
            return Err(Error::Conflict);
        }
        if a.invalidated || a.expires_at <= time || a.failures >= 3 {
            return Err(Error::Expired);
        }
        return pending(a.expires_at);
    }
    let generation = if rotation {
        let d = owner(&tx, &auth.digest).await?;
        if d.platform != r.platform {
            return Err(Error::Conflict);
        }
        d.generation
    } else {
        if tx.query_one_raw(sql!(
            "SELECT 1 FROM push_device WHERE digest=$1 UNION ALL SELECT 1 FROM subscription WHERE digest=$1",
            auth.digest.clone(),
         )).await?.is_some() {
            return Err(Error::Conflict);
        }
        0
    };
    if tx.query_one_raw(sql!(
            "SELECT 1 FROM device_attempt WHERE digest=$1 AND consumed_at IS NULL AND NOT invalidated AND failures<3 AND expires_at>$2",
            auth.digest.clone(), time,
         )).await?.is_some() {
            return Err(Error::Conflict);
        }
    rate(&tx, "ip", &auth.ip.to_string(), 3600, 60).await?;
    rate(&tx, "address", &address, 3600, 5).await?;
    rate(&tx, "challenge", &address, 60, 1).await?;
    let salt = Uuid::new_v4();
    let digest = db::hash(&challenge(&app, r.attempt_id, salt));
    let expires = time + 300;
    tx.execute_raw(sql!(
            "INSERT INTO device_attempt(id,digest,salt,nonce_digest,address,platform,rotation,expected_generation,expires_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            r.attempt_id, auth.digest, salt, digest, address, r.platform, rotation, generation, expires,
        )).await?;
    tx.execute_raw(sql!(
        "INSERT INTO delivery(id,event_id,kind,suppressed,status,expires_at,created_at,due_at)
        VALUES ($1,$2,'verify',false,'queued',$3,$4,$4)",
        Uuid::new_v4(),
        r.attempt_id,
        expires,
        time
    ))
    .await?;
    tx.commit().await?;
    app.wake.notify_one();
    pending(expires)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Verify {
    attempt_id: Uuid,
    nonce: String,
}
pub(super) async fn verify(State(app): State<Shared>, auth: Auth, Body(r): Body<Verify>) -> Reply {
    if !token(&r.nonce) {
        return Err(Error::Bad);
    }
    let tx = app.db.begin().await?;
    db::lock(&tx, "registration").await?;
    let a = attempt::Entity::find_by_id(r.attempt_id)
        .lock_exclusive()
        .one(&tx)
        .await?
        .ok_or(Error::Missing)?;
    let time = now();
    if a.digest != auth.digest {
        return Err(Error::Auth);
    }
    if a.invalidated
        || a.failures >= 3
        || a.consumed_at
            .map_or(a.expires_at <= time, |v| v + 86400 <= time)
    {
        return Err(Error::Expired);
    }
    if !bool::from(a.nonce_digest.ct_eq(&db::hash(&r.nonce))) {
        tx.execute_raw(sql!(
            "UPDATE device_attempt SET failures=failures+1 WHERE id=$1 AND consumed_at IS NULL",
            a.id
        ))
        .await?;
        tx.commit().await?;
        return Err(Error::Auth);
    }
    if a.consumed_at.is_some() {
        let d = owner(&tx, &auth.digest).await?;
        return snapshot(&tx, &d).await;
    }
    let id = if a.rotation {
        let d = owner(&tx, &auth.digest).await?;
        if d.generation != a.expected_generation {
            return Err(Error::Conflict);
        }
        // Retire pending proofs for the address we are releasing as well
        // as for the destination address acquired below.
        tx.execute_raw(sql!(
            "UPDATE device_attempt SET invalidated=true
             WHERE address=$1 AND id<>$2 AND consumed_at IS NULL",
            d.address,
            a.id
        ))
        .await?;
        d.id
    } else {
        Uuid::new_v4()
    };
    // Reinstall: the old address holder loses every grant atomically.
    if let Some(old) = device::Entity::find()
        .filter(device::Column::Address.eq(&a.address))
        .lock_exclusive()
        .one(&tx)
        .await?
        && old.id != id
    {
        tx.execute_raw(sql!(
            "UPDATE push_device SET state='revoked',address=NULL,updated_at=$2 WHERE id=$1",
            old.id,
            time
        ))
        .await?;
        tx.execute_raw(sql!(
            "UPDATE subscription SET revoked_at=$2,revision=revision+1 WHERE device_id=$1 AND revoked_at IS NULL",
            old.id, time,
        )).await?;
        cancel(&tx, old.id).await?;
    }
    if a.rotation {
        tx.execute_raw(sql!(
            "UPDATE push_device SET address=$2,generation=generation+1,state='active',updated_at=$3 WHERE id=$1",
            id, a.address.clone(), time,
        )).await?;
    } else {
        tx.execute_raw(sql!(
            "INSERT INTO push_device(id,digest,address,platform,kinds,updated_at) VALUES ($1,$2,$3,$4,$5,$6)",
            id, a.digest, a.address.clone(), a.platform, json!(TYPES), time,
        )).await?;
    }
    tx.execute_raw(sql!(
            "UPDATE device_attempt SET invalidated=true WHERE address=$1 AND id<>$2 AND consumed_at IS NULL",
            a.address, a.id,
        )).await?;
    tx.execute_raw(sql!(
        "UPDATE device_attempt SET consumed_at=$2,device_id=$3 WHERE id=$1",
        a.id,
        time,
        id
    ))
    .await?;
    let response = snapshot(&tx, &owner(&tx, &auth.digest).await?).await?;
    tx.commit().await?;
    app.metrics.verified.fetch_add(1, Relaxed);
    Ok(response)
}

pub(super) async fn me(State(app): State<Shared>, auth: Auth) -> Reply {
    let tx = app.db.begin().await?;
    snapshot(&tx, &owner(&tx, &auth.digest).await?).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Settings {
    expected_revision: i64,
    enabled: bool,
    locale: String,
    enabled_types: Vec<String>,
}
pub(super) async fn settings(
    State(app): State<Shared>,
    auth: Auth,
    Body(mut r): Body<Settings>,
) -> Reply {
    if r.locale.is_empty()
        || r.locale.len() > 48
        || !r
            .locale
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        || r.enabled_types.iter().any(|v| !TYPES.contains(&v.as_str()))
        || !(0..=9007199254740991).contains(&r.expected_revision)
    {
        return Err(Error::Bad);
    }
    r.enabled_types.sort();
    if r.enabled_types.windows(2).any(|w| w[0] == w[1]) {
        return Err(Error::Bad);
    }
    let tx = app.db.begin().await?;
    let d = owner(&tx, &auth.digest).await?;
    let kinds = json!(r.enabled_types);
    if d.revision == r.expected_revision + 1
        && d.locale == r.locale
        && d.enabled == r.enabled
        && d.kinds == kinds
    {
        return Ok(Json(settings_json(&d)));
    }
    if d.revision != r.expected_revision {
        return Err(Error::Conflict);
    }
    tx.execute_raw(sql!(
            "UPDATE push_device SET enabled=$2,locale=$3,kinds=$4,revision=revision+1,updated_at=$5 WHERE id=$1",
            d.id, r.enabled, r.locale, kinds, now(),
        )).await?;
    let reply = settings_json(&owner(&tx, &auth.digest).await?);
    tx.commit().await?;
    Ok(Json(reply))
}
