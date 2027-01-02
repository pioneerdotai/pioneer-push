use crate::api::TYPES;
use anyhow::ensure;
use reqwest::{Client, Url, header, redirect::Policy};
use serde_json::{Value, json};
use std::{env, time::Duration};

pub struct Provider {
    http: Client,
    base: Url,
    auth: Option<header::HeaderValue>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Ticket(String),
    Accepted,
    Missing,
    Retry(&'static str, i64),
    Permanent(&'static str),
    Pause(&'static str),
    Unregistered,
}
use Outcome::*;
impl Provider {
    pub fn new() -> anyhow::Result<Self> {
        let (base, auth) = match env::var("PUSH_MOCK_PORT") {
            Ok(s) => {
                ensure!(
                    env::var_os("EXPO_ACCESS_TOKEN").is_none()
                        && env::var_os("EXPO_ACCESS_TOKEN_FILE").is_none(),
                    "do not configure credentials for local mock"
                );
                let port: u16 = s.parse()?;
                ensure!(port > 0, "invalid mock port");
                tracing::warn!("using local Expo mock");
                (
                    Url::parse(&format!("http://127.0.0.1:{port}/--/api/v2/push/"))?,
                    None,
                )
            }
            Err(_) => {
                let mut value = header::HeaderValue::from_str(&format!(
                    "Bearer {}",
                    crate::secret("EXPO_ACCESS_TOKEN")?
                ))?;
                value.set_sensitive(true);
                (Url::parse("https://exp.host/--/api/v2/push/")?, Some(value))
            }
        };
        let http = Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(4))
            .build()?;
        Ok(Self { http, base, auth })
    }
    async fn request(&self, method: &str, body: Value) -> Result<Value, Outcome> {
        let mut req = self.http.post(self.base.join(method).unwrap()).json(&body);
        if let Some(value) = &self.auth {
            req = req.header(header::AUTHORIZATION, value.clone())
        }
        let res = req.send().await.map_err(|_| Retry("transport", 0))?;
        let delay = res
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<i64>().ok())
            .unwrap_or(0)
            .clamp(0, 86400);
        match res.status().as_u16() {
            401 | 403 => return Err(Pause("unauthorized")),
            408 | 429 | 500..=599 => return Err(Retry("http_retry", delay)),
            200..=299 | 400 => {}
            _ => return Err(Permanent("http_rejected")),
        }
        let rejected = res.status().as_u16() == 400;
        let json = res
            .json::<Value>()
            .await
            .map_err(|_| Retry("invalid_response", 0))?;
        if let Some(code) = json.pointer("/errors/0/code").and_then(Value::as_str) {
            return Err(classify(code, delay));
        }
        if rejected {
            return Err(Permanent("http_rejected"));
        }
        json.get("data").cloned().ok_or(Retry("missing_data", 0))
    }
    pub async fn send(&self, messages: Vec<Value>) -> Vec<Outcome> {
        let len = messages.len();
        match self.request("send", Value::Array(messages)).await {
            Ok(Value::Array(items)) if items.len() == len => {
                items.iter().map(|v| parse(v, true)).collect()
            }
            Ok(_) => vec![Retry("ticket_count", 0); len],
            Err(Permanent(_)) if len > 1 => vec![Retry("split_batch", 0); len],
            Err(e) => vec![e; len],
        }
    }
    pub async fn receipts(&self, ids: &[String]) -> Vec<Outcome> {
        match self.request("getReceipts", json!({"ids":ids})).await {
            Ok(items) => ids
                .iter()
                .map(|id| items.get(id).map_or(Missing, |v| parse(v, false)))
                .collect(),
            Err(e) => vec![e; ids.len()],
        }
    }
}
fn classify(code: &str, delay: i64) -> Outcome {
    match code {
        "DeviceNotRegistered" => Unregistered,
        "UNAUTHORIZED" | "InvalidCredentials" | "MismatchSenderId" => Pause("credentials"),
        "MessageTooBig" => Permanent("too_large"),
        "MessageRateExceeded" | "TOO_MANY_REQUESTS" => Retry("rate", delay.max(30)),
        "ProviderError" | "InternalServerError" => Retry("provider", delay),
        _ => Permanent("provider_rejected"),
    }
}
fn parse(v: &Value, send: bool) -> Outcome {
    match v["status"].as_str() {
        Some("ok") if send => v["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 256)
            .map_or(Retry("invalid_ticket", 0), |id| Ticket(id.into())),
        Some("ok") => Accepted,
        Some("error") => classify(
            v.pointer("/details/error")
                .and_then(Value::as_str)
                .unwrap_or(""),
            0,
        ),
        _ => Retry("invalid_response", 0),
    }
}
pub fn text(locale: &str, kind: &str) -> &'static str {
    let language = locale
        .split(['-', '_'])
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let i = TYPES.iter().position(|k| *k == kind).unwrap_or(TYPES.len());
    // Order follows the EventType catalog, with the device test last.
    let templates: [&str; TYPES.len() + 1] = match language.as_str() {
        "ru" => [
            "Агент запрашивает разрешение",
            "Агент ждёт вашего ответа",
            "Агент завершил работу",
            "Агент завершил работу с ошибкой",
            "Задача выполнена",
            "Не удалось завершить задачу",
            "Результат готов к проверке",
            "Процесс завершён",
            "Ошибка выполнения процесса",
            "Вас пригласили в Pioneer",
            "Вас упомянули в сообщении",
            "Уведомления работают",
        ],
        "de" => [
            "Ein Agent benötigt Ihre Zustimmung",
            "Ein Agent wartet auf Ihre Antwort",
            "Agent ist fertig",
            "Fehler beim Agenten",
            "Aufgabe erledigt",
            "Aufgabe fehlgeschlagen",
            "Ergebnis zur Prüfung bereit",
            "Workflow abgeschlossen",
            "Workflow fehlgeschlagen",
            "Einladung zu Pioneer",
            "Sie wurden in einer Nachricht erwähnt",
            "Benachrichtigungen funktionieren",
        ],
        "fr" => [
            "Un agent demande votre autorisation",
            "Un agent attend votre réponse",
            "L’agent a terminé",
            "Erreur de l’agent",
            "Tâche terminée",
            "Échec de la tâche",
            "Résultat prêt à être vérifié",
            "Workflow terminé",
            "Échec du workflow",
            "Invitation à rejoindre Pioneer",
            "Vous avez été mentionné dans un message",
            "Les notifications fonctionnent",
        ],
        "es" => [
            "Un agente solicita permiso",
            "Un agente espera tu respuesta",
            "El agente ha terminado",
            "Error del agente",
            "Tarea completada",
            "Error en la tarea",
            "Resultado listo para revisión",
            "Flujo completado",
            "Error en el flujo",
            "Te han invitado a Pioneer",
            "Te han mencionado en un mensaje",
            "Las notificaciones funcionan",
        ],
        "zh" => [
            "智能体请求授权",
            "智能体正在等待你的回复",
            "智能体已完成工作",
            "智能体运行失败",
            "任务已完成",
            "任务失败",
            "结果等待审核",
            "工作流已完成",
            "工作流失败",
            "你收到了 Pioneer 邀请",
            "有人在消息中提到了你",
            "通知功能正常",
        ],
        "ja" => [
            "エージェントが許可を求めています",
            "エージェントが回答を待っています",
            "エージェントの処理が完了しました",
            "エージェントの処理に失敗しました",
            "タスクが完了しました",
            "タスクに失敗しました",
            "結果を確認できます",
            "ワークフローが完了しました",
            "ワークフローに失敗しました",
            "Pioneer への招待が届きました",
            "メッセージでメンションされました",
            "通知は正常に動作しています",
        ],
        "hi" => [
            "एजेंट अनुमति माँग रहा है",
            "एजेंट आपके जवाब की प्रतीक्षा कर रहा है",
            "एजेंट ने काम पूरा कर लिया",
            "एजेंट का काम विफल रहा",
            "कार्य पूरा हुआ",
            "कार्य विफल रहा",
            "परिणाम समीक्षा के लिए तैयार है",
            "वर्कफ़्लो पूरा हुआ",
            "वर्कफ़्लो विफल रहा",
            "आपको Pioneer का आमंत्रण मिला है",
            "एक संदेश में आपका उल्लेख किया गया है",
            "सूचनाएँ काम कर रही हैं",
        ],
        _ => [
            "An agent needs permission",
            "An agent is waiting for your answer",
            "Agent finished",
            "Agent failed",
            "Task completed",
            "Task failed",
            "Result ready for review",
            "Workflow completed",
            "Workflow failed",
            "You have a Pioneer invitation",
            "Someone mentioned you in a message",
            "Notifications are working",
        ],
    };
    templates[i]
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn provider_results() {
        assert_eq!(
            parse(&json!({"status":"ok","id":"x"}), true),
            Ticket("x".into())
        );
        assert_eq!(parse(&json!({"status":"ok"}), false), Accepted);
        assert_eq!(
            parse(
                &json!({"status":"error","details":{"error":"DeviceNotRegistered"}}),
                false
            ),
            Unregistered
        );
        for k in ["InvalidCredentials", "MismatchSenderId", "UNAUTHORIZED"] {
            assert!(matches!(classify(k, 0), Pause(_)))
        }
        assert!(matches!(classify("MessageTooBig", 0), Permanent(_)));
        assert_eq!(classify("MessageRateExceeded", 60), Retry("rate", 60));
    }
    #[test]
    fn templates() {
        for t in TYPES {
            assert_ne!(text("ru-RU", t), text("en", t));
            assert_ne!(text("en", t), text("en", "test"))
        }
    }
}
