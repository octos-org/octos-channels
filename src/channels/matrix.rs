use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use eyre::{Result, bail};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tracing::{info, warn};
use uuid::Uuid;

use crate::bridge::{ChannelBridge, InboundMessage, OutboundReply, is_allowed};
use crate::config::MatrixConfig;

pub struct MatrixBridge {
    http: reqwest::Client,
    homeserver: String,
    access_token: String,
    user_id: String,
}

pub async fn start(
    cfg: MatrixConfig,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) -> Result<Arc<dyn ChannelBridge>> {
    if cfg.access_token.trim().is_empty() {
        bail!("matrix enabled but access_token is empty");
    }
    let homeserver = cfg.homeserver.trim().trim_end_matches('/').to_string();
    let access_token = cfg.access_token.trim().to_string();
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(45))
        .build()?;

    let whoami: Value = http
        .get(format!("{homeserver}/_matrix/client/v3/account/whoami"))
        .bearer_auth(&access_token)
        .send()
        .await?
        .json()
        .await?;
    let user_id = whoami
        .get("user_id")
        .and_then(Value::as_str)
        .ok_or_else(|| eyre::eyre!("matrix whoami failed: {whoami}"))?
        .to_string();

    let bridge = Arc::new(MatrixBridge {
        http: http.clone(),
        homeserver: homeserver.clone(),
        access_token: access_token.clone(),
        user_id: user_id.clone(),
    });

    tokio::spawn(sync_loop(
        http,
        homeserver,
        access_token,
        user_id.clone(),
        cfg.auto_join,
        cfg.require_mention_in_rooms,
        cfg.allow_from,
        inbound_tx,
    ));
    info!(user_id = %user_id, "matrix channel started (/sync long polling)");
    Ok(bridge)
}

#[async_trait]
impl ChannelBridge for MatrixBridge {
    fn name(&self) -> &'static str {
        "matrix"
    }

    fn max_message_chars(&self) -> usize {
        16_000
    }

    async fn send(&self, reply: OutboundReply) -> Result<()> {
        let txn_id = Uuid::now_v7();
        let room_encoded = encode_path_segment(&reply.chat_id);
        let url = format!(
            "{}/_matrix/client/v3/rooms/{room_encoded}/send/m.room.message/{txn_id}",
            self.homeserver
        );
        let mut body = json!({
            "msgtype": "m.text",
            "body": reply.text,
        });
        if let Some(ref event_id) = reply.reply_to {
            body["m.relates_to"] = json!({
                "m.in_reply_to": { "event_id": event_id }
            });
        }
        let resp = self
            .http
            .put(url)
            .bearer_auth(&self.access_token)
            .json(&body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err = resp.text().await.unwrap_or_default();
            bail!("matrix send failed ({status}): {err}");
        }
        Ok(())
    }

    async fn send_typing(&self, chat_id: &str) {
        let room_encoded = encode_path_segment(chat_id);
        let user_encoded = encode_path_segment(&self.user_id);
        let url = format!(
            "{}/_matrix/client/v3/rooms/{room_encoded}/typing/{user_encoded}",
            self.homeserver
        );
        let _ = self
            .http
            .put(url)
            .bearer_auth(&self.access_token)
            .json(&json!({ "typing": true, "timeout": 15_000 }))
            .send()
            .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn sync_loop(
    http: reqwest::Client,
    homeserver: String,
    access_token: String,
    bot_user_id: String,
    auto_join: bool,
    require_mention_in_rooms: bool,
    allow_from: Vec<String>,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) {
    let mut since: Option<String> = None;
    let bot_localpart = bot_user_id
        .trim_start_matches('@')
        .split(':')
        .next()
        .unwrap_or("");

    loop {
        let mut url = format!("{homeserver}/_matrix/client/v3/sync?timeout=30000");
        if let Some(ref token) = since {
            url.push_str("&since=");
            url.push_str(&encode_path_segment(token));
        }
        let resp = match http.get(&url).bearer_auth(&access_token).send().await {
            Ok(r) => r,
            Err(e) => {
                warn!(error = %e, "matrix /sync network error");
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };
        let body: Value = match resp.json().await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "matrix /sync decode error");
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
        };

        let is_initial = since.is_none();
        if let Some(next) = body.get("next_batch").and_then(Value::as_str) {
            since = Some(next.to_string());
        }

        // Auto-join room invites.
        if auto_join && let Some(invites) = body.pointer("/rooms/invite").and_then(Value::as_object)
        {
            for room_id in invites.keys() {
                let encoded = encode_path_segment(room_id);
                let _ = http
                    .post(format!("{homeserver}/_matrix/client/v3/join/{encoded}"))
                    .bearer_auth(&access_token)
                    .json(&json!({}))
                    .send()
                    .await;
            }
        }

        // Skip historical backlog on initial sync.
        if is_initial {
            continue;
        }

        let Some(joined) = body.pointer("/rooms/join").and_then(Value::as_object) else {
            continue;
        };
        for (room_id, room_data) in joined {
            let member_count = room_data
                .pointer("/summary/m.joined_member_count")
                .and_then(Value::as_u64)
                .unwrap_or(2);
            let Some(events) = room_data
                .pointer("/timeline/events")
                .and_then(Value::as_array)
            else {
                continue;
            };
            for ev in events {
                if ev.get("type").and_then(Value::as_str) != Some("m.room.message") {
                    continue;
                }
                let sender = ev.get("sender").and_then(Value::as_str).unwrap_or("");
                if sender.is_empty() || sender == bot_user_id {
                    continue;
                }
                if !is_allowed(&allow_from, sender, room_id) {
                    continue;
                }
                let raw_text = ev
                    .pointer("/content/body")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if raw_text.trim().is_empty() {
                    continue;
                }
                let mut text = raw_text.to_string();
                if member_count > 2 && require_mention_in_rooms {
                    let mentioned = text.contains(&bot_user_id)
                        || (!bot_localpart.is_empty()
                            && text.contains(&format!("@{bot_localpart}")));
                    if !mentioned {
                        continue;
                    }
                    text = text
                        .replace(&bot_user_id, "")
                        .replace(&format!("@{bot_localpart}"), "")
                        .trim()
                        .to_string();
                }
                if text.is_empty() {
                    continue;
                }
                let message_id = ev
                    .get("event_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let _ = inbound_tx.send(InboundMessage {
                    channel: "matrix",
                    chat_id: room_id.clone(),
                    sender_id: sender.to_string(),
                    message_id,
                    text,
                });
            }
        }
    }
}

fn encode_path_segment(raw: &str) -> String {
    url::form_urlencoded::byte_serialize(raw.as_bytes()).collect()
}
