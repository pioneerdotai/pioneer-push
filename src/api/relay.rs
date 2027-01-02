use super::*;
use crate::{
    expo::{self, Outcome},
    worker,
};
use serde_json::Map;

pub(super) type Fields = Map<String, Value>;

// This is a control message, never a user-selectable notification category.
pub(super) const DISMISS: &str = "notification.dismiss";

pub(super) fn prepare_dismiss(fields: &mut Fields, event: Uuid) -> Result<()> {
    // Never allow presentation fields or the empty-fields template path.
    if fields.len() != 1 {
        return Err(Error::Bad);
    }
    let ids = fields
        .get_mut("data")
        .and_then(Value::as_object_mut)
        .filter(|data| data.len() == 1)
        .and_then(|data| data.get_mut("eventIds"))
        .and_then(Value::as_array_mut)
        .filter(|ids| (1..=48).contains(&ids.len()))
        .ok_or(Error::Bad)?;
    let mut seen = std::collections::HashSet::new();
    for id in ids {
        let raw = id.as_str().filter(|s| s.len() == 36).ok_or(Error::Bad)?;
        let target = Uuid::parse_str(raw).map_err(|_| Error::Bad)?;
        if target == event || !seen.insert(target) {
            return Err(Error::Bad);
        }
        // Match the canonical UUIDs in the original Expo routes.
        *id = json!(target);
    }
    fields.insert("_contentAvailable".into(), json!(true));
    fields.insert("priority".into(), json!("normal"));
    Ok(())
}

// Only Expo presentation and delivery options may pass through. The subscription
// chooses the destination and the service supplies the authoritative route.
pub(super) fn validate(fields: &Fields) -> Result<()> {
    for (key, value) in fields {
        let valid = match key.as_str() {
            "context" => value.is_string() && !fields.contains_key("title"),
            "title" | "body" | "subtitle" | "categoryId" | "channelId" | "icon"
            | "targetContentId" | "filterCriteria" | "collapseId" | "tag" | "threadId" => {
                value.is_string()
            }
            "sound" => value.is_null() || value.is_string(),
            "badge" | "ttl" | "expiration" => value.as_i64().is_some_and(|x| x >= 0),
            "contentAvailable" | "_contentAvailable" | "mutableContent" => value.is_boolean(),
            "priority" => matches!(value.as_str(), Some("default" | "normal" | "high")),
            "interruptionLevel" => matches!(
                value.as_str(),
                Some("active" | "passive" | "critical" | "time-sensitive")
            ),
            "relevanceScore" => value.as_f64().is_some_and(|v| (0.0..=1.0).contains(&v)),
            "richContent" => value
                .as_object()
                .is_some_and(|o| o.len() == 1 && value["image"].is_string()),
            "data" => value.is_object(),
            _ => false,
        };
        if !valid {
            return Err(Error::Bad);
        }
    }
    Ok(())
}

pub(super) fn message(
    mut fields: Fields,
    d: &device::Model,
    subscription: Uuid,
    event: Uuid,
    category: &str,
    expiry: i64,
    time: i64,
) -> Result<Value> {
    let mut route =
        json!({"v":1,"kind":"event","subscriptionId":subscription,"eventId":event,"type":category});
    if let Some(payload) = fields.remove("data") {
        // The Gateway owns the entire payload, including names used in our route.
        route["payload"] = payload;
    }
    if let Some(title) = fields.remove("context") {
        fields.insert("title".into(), title);
        fields
            .entry("body")
            .or_insert_with(|| json!(expo::text(&d.locale, category)));
        fields.entry("sound").or_insert(json!("default"));
    }
    if ![
        "title",
        "subtitle",
        "body",
        "icon",
        "channelId",
        "sound",
        "badge",
        "_contentAvailable",
    ]
    .iter()
    .any(|k| fields.contains_key(*k))
    {
        fields.entry("contentAvailable").or_insert(json!(true));
    }
    let ttl = match (fields.remove("ttl"), fields.remove("expiration")) {
        (Some(t), _) => t.as_i64().ok_or(Error::Bad)?.min(expiry - time),
        (None, Some(t)) => {
            let until = t.as_i64().ok_or(Error::Bad)?.min(expiry);
            if until <= time {
                return Err(Error::Expired);
            }
            until - time
        }
        _ => expiry - time,
    };
    fields.insert("ttl".into(), json!(ttl));
    fields.insert("data".into(), route);
    fields.insert(
        "to".into(),
        json!(d.address.as_ref().ok_or(Error::Expired)?),
    );
    Ok(Value::Object(fields))
}

// The payload lives only on the request path. No SQL parameters, queued work,
// provider error bodies or logs contain any part of it.
pub(super) async fn send(
    app: &Shared,
    tx: Tx,
    id: Uuid,
    d: &device::Model,
    attempts: i32,
    time: i64,
    message: Value,
) -> Result<()> {
    if attempts >= 8 {
        return Err(Error::Expired);
    }
    // Share the worker's 2 ms budget. Allow the same burst of up to 100 messages.
    if tx
        .execute_raw(sql!(
            "WITH clock AS (SELECT (extract(epoch FROM clock_timestamp())*1000)::bigint AS ms)
        UPDATE push_project SET next_send_ms=greatest(next_send_ms,clock.ms)+2 FROM clock
        WHERE paused_reason IS NULL AND next_send_ms<=clock.ms+198"
        ))
        .await?
        .rows_affected()
        == 0
    {
        return Err(Error::RetryAfter(1));
    }
    if attempts > 0 {
        tx.execute_raw(sql!(
            "UPDATE expo_attempt SET status='unknown',error_class='lease_lost'
            WHERE delivery_id=$1 AND status='sending'",
            id
        ))
        .await?;
    }
    let job = worker::start_attempt(&tx, id, Some(d.id), d.generation, attempts, time).await?;
    tx.commit().await?;
    match worker::relay(app, job, message).await? {
        Outcome::Ticket(_) => Ok(()),
        Outcome::Unregistered => Err(Error::Expired),
        Outcome::Permanent("too_large") => Err(Error::Large),
        Outcome::Permanent(_) => Err(Error::Bad),
        Outcome::Retry(_, wait) => Err(Error::RetryAfter(wait.max(2))),
        _ => Err(Error::Busy),
    }
}
