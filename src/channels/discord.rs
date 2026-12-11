use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use eyre::{Result, bail};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tracing::{info, warn};

use crate::bridge::{ChannelBridge, InboundMessage, OutboundReply, is_allowed};
use crate::config::DiscordConfig;

const DISCORD_API: &str = "https://discord.com/api/v10";
const DISCORD_GATEWAY: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
// GUILDS (1<<0) | GUILD_MESSAGES (1<<9) | DIRECT_MESSAGES (1<<12) | MESSAGE_CONTENT (1<<15)
const GATEWAY_INTENTS: u64 = (1 << 0) | (1 << 9) | (1 << 12) | (1 << 15);

pub struct DiscordBridge {
    http: reqwest::Client,
    token: String,
}

pub fn start(
    cfg: DiscordConfig,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) -> Result<Arc<dyn ChannelBridge>> {
    if cfg.bot_token.trim().is_empty() {
        bail!("discord enabled but bot_token is empty");
    }
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()?;
    let token = cfg.bot_token.trim().to_string();
    let bridge = Arc::new(DiscordBridge {
        http,
        token: token.clone(),
    });

    tokio::spawn(gateway_loop(
        token,
        cfg.allow_from,
        cfg.require_mention_in_guilds,
        inbound_tx,
    ));
    info!("discord channel started (Gateway v10)");
    Ok(bridge)
}

#[async_trait]
impl ChannelBridge for DiscordBridge {
    fn name(&self) -> &'static str {
        "discord"
    }

    fn max_message_chars(&self) -> usize {
        2000
    }

    async fn send(&self, reply: OutboundReply) -> Result<()> {
        let mut body = json!({ "content": reply.text });
        if let Some(ref mid) = reply.reply_to {
            body["message_reference"] = json!({ "message_id": mid });
        }
        let resp = self
            .http
            .post(format!("{DISCORD_API}/channels/{}/messages", reply.chat_id))
            .header("Authorization", format!("Bot {}", self.token))
            .json(&body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err = resp.text().await.unwrap_or_default();
            bail!("discord send failed ({status}): {err}");
        }
        Ok(())
    }

    async fn send_typing(&self, chat_id: &str) {
        let _ = self
            .http
            .post(format!("{DISCORD_API}/channels/{chat_id}/typing"))
            .header("Authorization", format!("Bot {}", self.token))
            .send()
            .await;
    }
}

async fn gateway_loop(
    token: String,
    allow_from: Vec<String>,
    require_mention_in_guilds: bool,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) {
    let mut seq: Option<u64> = None;
    let mut bot_user_id: Option<String> = None;

    loop {
        let (mut ws, _) = match tokio_tungstenite::connect_async(DISCORD_GATEWAY).await {
            Ok(pair) => pair,
            Err(e) => {
                warn!(error = %e, "discord gateway connect failed; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
                continue;
            }
        };

        let mut heartbeat_ms: u64 = 41_250;
        let mut heartbeat = tokio::time::interval(Duration::from_millis(heartbeat_ms));
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut identified = false;

        loop {
            tokio::select! {
                _ = heartbeat.tick(), if identified => {
                    let hb = json!({ "op": 1, "d": seq });
                    if ws.send(Message::Text(hb.to_string().into())).await.is_err() {
                        break;
                    }
                }
                next = ws.next() => {
                    let Some(Ok(frame)) = next else {
                        break;
                    };
                    let Message::Text(raw) = frame else {
                        if matches!(frame, Message::Close(_)) {
                            break;
                        }
                        continue;
                    };
                    let Ok(ev) = serde_json::from_str::<Value>(&raw) else {
                        continue;
                    };
                    if let Some(s) = ev.get("s").and_then(Value::as_u64) {
                        seq = Some(s);
                    }
                    let op = ev.get("op").and_then(Value::as_u64).unwrap_or(99);
                    match op {
                        10 => {
                            // Hello -> configure heartbeat and send Identify.
                            if let Some(ms) = ev.pointer("/d/heartbeat_interval").and_then(Value::as_u64) {
                                heartbeat_ms = ms.max(5_000);
                                heartbeat = tokio::time::interval(Duration::from_millis(heartbeat_ms));
                                heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                            }
                            let identify = json!({
                                "op": 2,
                                "d": {
                                    "token": token,
                                    "intents": GATEWAY_INTENTS,
                                    "properties": {
                                        "os": std::env::consts::OS,
                                        "browser": "octos-channels",
                                        "device": "octos-channels"
                                    }
                                }
                            });
                            if ws.send(Message::Text(identify.to_string().into())).await.is_err() {
                                break;
                            }
                            identified = true;
                        }
                        7 | 9 => break, // Reconnect or Invalid Session
                        0 => {
                            let event_type = ev.get("t").and_then(Value::as_str).unwrap_or("");
                            if event_type == "READY" {
                                bot_user_id = ev.pointer("/d/user/id").and_then(Value::as_str).map(str::to_string);
                                info!(bot_id = ?bot_user_id, "discord gateway READY");
                            } else if event_type == "MESSAGE_CREATE" {
                                handle_message_create(
                                    ev.get("d").unwrap_or(&Value::Null),
                                    bot_user_id.as_deref(),
                                    &allow_from,
                                    require_mention_in_guilds,
                                    &inbound_tx,
                                );
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        warn!("discord gateway disconnected; reconnecting in 5s");
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

fn handle_message_create(
    d: &Value,
    bot_user_id: Option<&str>,
    allow_from: &[String],
    require_mention_in_guilds: bool,
    inbound_tx: &mpsc::UnboundedSender<InboundMessage>,
) {
    if d.pointer("/author/bot")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return;
    }
    let sender_id = d
        .pointer("/author/id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let chat_id = d.get("channel_id").and_then(Value::as_str).unwrap_or("");
    let raw_content = d.get("content").and_then(Value::as_str).unwrap_or("");
    if sender_id.is_empty() || chat_id.is_empty() || raw_content.trim().is_empty() {
        return;
    }
    if !is_allowed(allow_from, sender_id, chat_id) {
        return;
    }

    let is_guild = d.get("guild_id").and_then(Value::as_str).is_some();
    let mut text = raw_content.to_string();
    if is_guild && require_mention_in_guilds {
        let Some(bot_id) = bot_user_id else {
            return;
        };
        let mention_a = format!("<@{bot_id}>");
        let mention_b = format!("<@!{bot_id}>");
        if !text.contains(&mention_a) && !text.contains(&mention_b) {
            return;
        }
        text = text
            .replace(&mention_a, "")
            .replace(&mention_b, "")
            .trim()
            .to_string();
    }
    if text.is_empty() {
        return;
    }

    let message_id = d
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let _ = inbound_tx.send(InboundMessage {
        channel: "discord",
        chat_id: chat_id.to_string(),
        sender_id: sender_id.to_string(),
        message_id,
        text,
    });
}
