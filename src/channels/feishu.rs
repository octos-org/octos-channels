use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
use eyre::{Result, bail};
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};
use tracing::{info, warn};

use crate::bridge::{ChannelBridge, InboundMessage, OutboundReply, is_allowed};
use crate::config::FeishuConfig;

struct TokenCache {
    token: String,
    expires_at: Instant,
}

pub struct FeishuBridge {
    http: reqwest::Client,
    api_base: String,
    app_id: String,
    app_secret: String,
    token_cache: Mutex<Option<TokenCache>>,
}

#[derive(Clone)]
struct WebhookState {
    verification_token: String,
    allow_from: Vec<String>,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
}

pub fn build(
    cfg: FeishuConfig,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) -> Result<(Arc<dyn ChannelBridge>, Router)> {
    if cfg.app_id.trim().is_empty() || cfg.app_secret.trim().is_empty() {
        bail!("feishu enabled but app_id/app_secret is empty");
    }
    let api_base = match cfg.region.trim().to_ascii_lowercase().as_str() {
        "global" | "lark" => "https://open.larksuite.com/open-apis".to_string(),
        _ => "https://open.feishu.cn/open-apis".to_string(),
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    let bridge = Arc::new(FeishuBridge {
        http,
        api_base,
        app_id: cfg.app_id.trim().to_string(),
        app_secret: cfg.app_secret.trim().to_string(),
        token_cache: Mutex::new(None),
    });

    let state = WebhookState {
        verification_token: cfg.verification_token.trim().to_string(),
        allow_from: cfg.allow_from,
        inbound_tx,
    };
    let router = Router::new()
        .route("/feishu/events", post(handle_event))
        .with_state(state);
    info!("feishu channel mounted at POST /feishu/events");
    Ok((bridge, router))
}

impl FeishuBridge {
    async fn tenant_token(&self) -> Result<String> {
        let mut cache = self.token_cache.lock().await;
        if let Some(ref entry) = *cache
            && Instant::now() < entry.expires_at
        {
            return Ok(entry.token.clone());
        }
        let resp: Value = self
            .http
            .post(format!(
                "{}/auth/v3/tenant_access_token/internal",
                self.api_base
            ))
            .json(&json!({
                "app_id": self.app_id,
                "app_secret": self.app_secret,
            }))
            .send()
            .await?
            .json()
            .await?;
        let token = resp
            .get("tenant_access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| eyre::eyre!("feishu tenant_access_token missing: {resp}"))?
            .to_string();
        let ttl = resp.get("expire").and_then(Value::as_u64).unwrap_or(7200);
        *cache = Some(TokenCache {
            token: token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl.saturating_sub(120).max(60)),
        });
        Ok(token)
    }
}

#[async_trait]
impl ChannelBridge for FeishuBridge {
    fn name(&self) -> &'static str {
        "feishu"
    }

    fn max_message_chars(&self) -> usize {
        3800
    }

    async fn send(&self, reply: OutboundReply) -> Result<()> {
        let token = self.tenant_token().await?;
        let content = json!({ "text": reply.text }).to_string();
        let (url, body) = if let Some(ref parent_id) = reply.reply_to {
            (
                format!("{}/im/v1/messages/{parent_id}/reply", self.api_base),
                json!({ "msg_type": "text", "content": content }),
            )
        } else {
            (
                format!("{}/im/v1/messages?receive_id_type=chat_id", self.api_base),
                json!({
                    "receive_id": reply.chat_id,
                    "msg_type": "text",
                    "content": content
                }),
            )
        };
        let resp = self
            .http
            .post(url)
            .bearer_auth(token)
            .json(&body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let err = resp.text().await.unwrap_or_default();
            bail!("feishu send failed ({status}): {err}");
        }
        Ok(())
    }
}

async fn handle_event(
    State(state): State<WebhookState>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    // Handle URL verification challenge.
    if body.get("type").and_then(Value::as_str) == Some("url_verification") {
        let challenge = body
            .get("challenge")
            .and_then(Value::as_str)
            .unwrap_or_default();
        return (StatusCode::OK, Json(json!({ "challenge": challenge })));
    }

    // Optional verification token check (v2 schema header.token or v1 token).
    if !state.verification_token.is_empty() {
        let incoming = body
            .pointer("/header/token")
            .or_else(|| body.get("token"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if incoming != state.verification_token {
            warn!("feishu webhook rejected: invalid verification token");
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "invalid token" })),
            );
        }
    }

    if body.pointer("/header/event_type").and_then(Value::as_str) == Some("im.message.receive_v1") {
        let msg = body.pointer("/event/message").unwrap_or(&Value::Null);
        let chat_id = msg.get("chat_id").and_then(Value::as_str).unwrap_or("");
        let message_id = msg.get("message_id").and_then(Value::as_str).unwrap_or("");
        let sender_id = body
            .pointer("/event/sender/sender_id/open_id")
            .and_then(Value::as_str)
            .unwrap_or(chat_id);
        let content_raw = msg.get("content").and_then(Value::as_str).unwrap_or("");
        let text = serde_json::from_str::<Value>(content_raw)
            .ok()
            .and_then(|v| v.get("text").and_then(Value::as_str).map(str::to_string))
            .unwrap_or_default();

        if !chat_id.is_empty()
            && !text.trim().is_empty()
            && is_allowed(&state.allow_from, sender_id, chat_id)
        {
            let _ = state.inbound_tx.send(InboundMessage {
                channel: "feishu",
                chat_id: chat_id.to_string(),
                sender_id: sender_id.to_string(),
                message_id: message_id.to_string(),
                text,
            });
        }
    }

    (StatusCode::OK, Json(json!({ "ok": true })))
}
