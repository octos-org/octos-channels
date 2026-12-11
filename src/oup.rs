use std::time::Duration;

use eyre::{Result, WrapErr, bail};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use url::Url;
use uuid::Uuid;

/// Approval prompt surfaced while an Octos OUP turn is running.
#[derive(Debug, Clone)]
pub struct ApprovalPrompt {
    pub approval_id: String,
    pub tool: String,
    pub summary: String,
}

/// Thin standalone OUP WebSocket JSON-RPC 2.0 client for `octos serve`.
#[derive(Clone)]
pub struct OupClient {
    ws_url: String,
    token: Option<String>,
    turn_timeout: Duration,
}

impl OupClient {
    pub fn new(base_url: &str, token: Option<String>, turn_timeout_secs: u64) -> Result<Self> {
        let ws_url = derive_ws_url(base_url)?;
        Ok(Self {
            ws_url,
            token,
            turn_timeout: Duration::from_secs(turn_timeout_secs.max(10)),
        })
    }

    fn build_request(&self) -> Result<tokio_tungstenite::tungstenite::http::Request<()>> {
        let mut req = self
            .ws_url
            .as_str()
            .into_client_request()
            .wrap_err("invalid OUP WebSocket URL")?;
        if let Some(ref token) = self.token
            && !token.is_empty()
        {
            let value = format!("Bearer {token}")
                .parse()
                .wrap_err("invalid bearer token header")?;
            req.headers_mut().insert("Authorization", value);
        }
        Ok(req)
    }

    /// Execute one conversational turn on `octos serve` over `/api/ui-protocol/ws`.
    /// Streams `message/delta` events and returns the complete assistant reply.
    pub async fn run_turn(
        &self,
        session_id: &str,
        prompt: &str,
        on_approval: Option<mpsc::UnboundedSender<ApprovalPrompt>>,
    ) -> Result<String> {
        let req = self.build_request()?;
        let (mut ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .wrap_err_with(|| format!("failed to connect to Octos OUP at {}", self.ws_url))?;

        let turn_id = Uuid::now_v7().to_string();

        // 1. Open/attach session (best-effort; server may auto-create on turn/start).
        let open_req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "session/open",
            "params": { "session_id": session_id }
        });
        ws.send(Message::Text(open_req.to_string().into())).await?;

        // 2. Start turn.
        let start_req = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "turn/start",
            "params": {
                "session_id": session_id,
                "turn_id": turn_id,
                "input": [{ "kind": "text", "text": prompt }]
            }
        });
        ws.send(Message::Text(start_req.to_string().into())).await?;

        let mut reply = String::new();
        let deadline = tokio::time::Instant::now() + self.turn_timeout;

        loop {
            let next = tokio::time::timeout_at(deadline, ws.next()).await;
            let frame = match next {
                Ok(Some(Ok(msg))) => msg,
                Ok(Some(Err(e))) => bail!("OUP WebSocket error: {e}"),
                Ok(None) => break,
                Err(_) => {
                    let _ = send_interrupt(&mut ws, session_id, &turn_id).await;
                    bail!("turn timed out after {}s", self.turn_timeout.as_secs());
                }
            };

            match frame {
                Message::Text(raw) => {
                    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
                        continue;
                    };

                    // Surface JSON-RPC error for our `turn/start` call (id == 2).
                    if val.get("id").and_then(Value::as_i64) == Some(2)
                        && let Some(err) = val.get("error")
                    {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("turn/start failed");
                        bail!("Octos rejected turn/start: {msg}");
                    }

                    let Some(method) = val.get("method").and_then(Value::as_str) else {
                        continue;
                    };
                    let params = val.get("params").unwrap_or(&Value::Null);
                    let event_turn = params.get("turn_id").and_then(Value::as_str);
                    if event_turn.is_some() && event_turn != Some(turn_id.as_str()) {
                        continue;
                    }

                    match method {
                        "message/delta" => {
                            if let Some(delta) = params.get("text").and_then(Value::as_str) {
                                reply.push_str(delta);
                            }
                        }
                        "approval/requested" => {
                            if let Some(ref tx) = on_approval {
                                let approval_id = params
                                    .get("approval_id")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string();
                                let tool = params
                                    .get("tool")
                                    .or_else(|| params.get("tool_name"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("tool")
                                    .to_string();
                                let summary = params
                                    .get("summary")
                                    .or_else(|| params.get("reason"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("Approval required")
                                    .to_string();
                                let _ = tx.send(ApprovalPrompt {
                                    approval_id,
                                    tool,
                                    summary,
                                });
                            }
                        }
                        "turn/completed" => {
                            if reply.trim().is_empty()
                                && let Some(final_text) = params
                                    .get("content")
                                    .or_else(|| params.get("text"))
                                    .and_then(Value::as_str)
                            {
                                reply.push_str(final_text);
                            }
                            let _ = ws.close(None).await;
                            return Ok(reply);
                        }
                        "turn/error" => {
                            let msg = params
                                .get("message")
                                .or_else(|| params.get("error"))
                                .and_then(Value::as_str)
                                .unwrap_or("unknown turn error");
                            let _ = ws.close(None).await;
                            bail!("turn failed: {msg}");
                        }
                        _ => {}
                    }
                }
                Message::Ping(payload) => {
                    let _ = ws.send(Message::Pong(payload)).await;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }

        if reply.is_empty() {
            bail!("OUP connection closed before turn completed");
        }
        Ok(reply)
    }

    /// Respond to a pending `approval/requested` prompt from IM (`/approve <id>` or `/deny <id>`).
    pub async fn respond_approval(
        &self,
        session_id: &str,
        approval_id: &str,
        decision: &str,
    ) -> Result<()> {
        let req = self.build_request()?;
        let (mut ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .wrap_err("failed to connect to Octos OUP for approval")?;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "approval/respond",
            "params": {
                "session_id": session_id,
                "approval_id": approval_id,
                "decision": decision
            }
        });
        ws.send(Message::Text(payload.to_string().into())).await?;
        if let Ok(Some(Ok(Message::Text(raw)))) =
            tokio::time::timeout(Duration::from_secs(10), ws.next()).await
            && let Ok(val) = serde_json::from_str::<Value>(&raw)
            && let Some(err) = val.get("error")
        {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("approval/respond failed");
            bail!("{msg}");
        }
        let _ = ws.close(None).await;
        Ok(())
    }
}

async fn send_interrupt<S>(ws: &mut S, session_id: &str, turn_id: &str) -> Result<()>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 99,
        "method": "turn/interrupt",
        "params": { "session_id": session_id, "turn_id": turn_id }
    });
    ws.send(Message::Text(payload.to_string().into())).await?;
    Ok(())
}

/// Convert `http(s)://host[:port]` or `ws(s)://...` into `<ws(s)>://host[:port]/api/ui-protocol/ws`.
pub fn derive_ws_url(base: &str) -> Result<String> {
    let mut url = Url::parse(base.trim()).wrap_err_with(|| format!("invalid octos url: {base}"))?;
    match url.scheme() {
        "http" => url
            .set_scheme("ws")
            .map_err(|_| eyre::eyre!("failed to convert http -> ws"))?,
        "https" => url
            .set_scheme("wss")
            .map_err(|_| eyre::eyre!("failed to convert https -> wss"))?,
        "ws" | "wss" => {}
        other => bail!("unsupported octos url scheme: {other}"),
    }
    if url.path() == "/" || url.path().is_empty() {
        url.set_path("/api/ui-protocol/ws");
    }
    Ok(url.to_string())
}

#[cfg(test)]
mod tests {
    use super::derive_ws_url;

    #[test]
    fn derives_ws_urls() {
        assert_eq!(
            derive_ws_url("http://127.0.0.1:8080").unwrap(),
            "ws://127.0.0.1:8080/api/ui-protocol/ws"
        );
        assert_eq!(
            derive_ws_url("https://octos.example.com").unwrap(),
            "wss://octos.example.com/api/ui-protocol/ws"
        );
        assert_eq!(
            derive_ws_url("ws://127.0.0.1:8080/custom/ws").unwrap(),
            "ws://127.0.0.1:8080/custom/ws"
        );
    }
}
