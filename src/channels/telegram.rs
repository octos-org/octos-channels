use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use eyre::{Result, bail};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::bridge::{ChannelBridge, InboundMessage, OutboundReply, is_allowed};
use crate::config::TelegramConfig;

pub struct TelegramBridge {
    http: reqwest::Client,
    api_base: String,
}

pub fn start(
    cfg: TelegramConfig,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) -> Result<Arc<dyn ChannelBridge>> {
    if cfg.bot_token.trim().is_empty() {
        bail!("telegram enabled but bot_token is empty");
    }
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(45))
        .build()?;
    let api_base = format!("https://api.telegram.org/bot{}", cfg.bot_token.trim());
    let bridge = Arc::new(TelegramBridge {
        http: http.clone(),
        api_base: api_base.clone(),
    });

    tokio::spawn(poll_loop(http, api_base, cfg.allow_from, inbound_tx));
    info!("telegram channel started (long polling)");
    Ok(bridge)
}

#[async_trait]
impl ChannelBridge for TelegramBridge {
    fn name(&self) -> &'static str {
        "telegram"
    }

    fn max_message_chars(&self) -> usize {
        4096
    }

    async fn send(&self, reply: OutboundReply) -> Result<()> {
        let mut body = json!({
            "chat_id": reply.chat_id,
            "text": reply.text,
        });
        if let Some(ref mid) = reply.reply_to
            && let Ok(id) = mid.parse::<i64>()
        {
            body["reply_parameters"] = json!({ "message_id": id });
        }
        let resp = self
            .http
            .post(format!("{}/sendMessage", self.api_base))
            .json(&body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err = resp.text().await.unwrap_or_default();
            bail!("telegram sendMessage failed ({status}): {err}");
        }
        Ok(())
    }

    async fn send_typing(&self, chat_id: &str) {
        let _ = self
            .http
            .post(format!("{}/sendChatAction", self.api_base))
            .json(&json!({ "chat_id": chat_id, "action": "typing" }))
            .send()
            .await;
    }
}

async fn poll_loop(
    http: reqwest::Client,
    api_base: String,
    allow_from: Vec<String>,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) {
    let mut offset: i64 = 0;
    loop {
        let url = format!("{api_base}/getUpdates?timeout=30&offset={offset}");
        let resp = match http.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                warn!(error = %e, "telegram getUpdates network error");
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };
        let payload: Value = match resp.json().await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "telegram getUpdates decode error");
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };
        if !payload.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            warn!(body = %payload, "telegram getUpdates returned ok=false");
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }

        let Some(updates) = payload.get("result").and_then(Value::as_array) else {
            continue;
        };
        for upd in updates {
            if let Some(uid) = upd.get("update_id").and_then(Value::as_i64) {
                offset = offset.max(uid + 1);
            }
            let Some(msg) = upd.get("message") else {
                continue;
            };
            let Some(text) = msg.get("text").and_then(Value::as_str) else {
                continue;
            };
            let chat_id = msg
                .pointer("/chat/id")
                .and_then(Value::as_i64)
                .map(|id| id.to_string())
                .unwrap_or_default();
            let sender_id = msg
                .pointer("/from/id")
                .and_then(Value::as_i64)
                .map(|id| id.to_string())
                .unwrap_or_else(|| chat_id.clone());
            if chat_id.is_empty() || !is_allowed(&allow_from, &sender_id, &chat_id) {
                continue;
            }
            let message_id = msg
                .get("message_id")
                .and_then(Value::as_i64)
                .map(|id| id.to_string())
                .unwrap_or_default();

            let _ = inbound_tx.send(InboundMessage {
                channel: "telegram",
                chat_id,
                sender_id,
                message_id,
                text: text.to_string(),
            });
        }
    }
}
