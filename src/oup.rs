use std::time::Duration;

use eyre::{Result, WrapErr, bail};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use url::Url;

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

        let deadline = tokio::time::Instant::now() + self.turn_timeout;

        // 1. Open/attach session and wait for canonical session_id before starting the turn.
        let open_req = json!({
            "jsonrpc": "2.0",
            "id": "1",
            "method": "session/open",
            "params": { "session_id": session_id }
        });
        ws.send(Message::Text(open_req.to_string().into())).await?;

        let mut active_session_id = session_id.to_string();
        loop {
            let frame = match tokio::time::timeout_at(deadline, ws.next()).await {
                Ok(Some(Ok(msg))) => msg,
                Ok(Some(Err(e))) => bail!("OUP WebSocket error during session/open: {e}"),
                Ok(None) => bail!("OUP connection closed during session/open"),
                Err(_) => bail!("session/open timed out"),
            };
            match frame {
                Message::Text(raw) => {
                    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
                        continue;
                    };
                    if !matches_rpc_id(&val, "1") {
                        continue;
                    }
                    if let Some(err) = val.get("error") {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("session/open failed");
                        bail!("Octos rejected session/open: {msg}");
                    }
                    if let Some(sid) = val
                        .pointer("/result/session/session_id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        active_session_id = sid.to_string();
                    }
                    break;
                }
                Message::Ping(payload) => {
                    let _ = ws.send(Message::Pong(payload)).await;
                }
                Message::Close(_) => bail!("OUP connection closed during session/open"),
                _ => {}
            }
        }

        // 2. Start turn (v3-slim OUP expects plain string `input`; server generates `turn_id`).
        let start_req = json!({
            "jsonrpc": "2.0",
            "id": "2",
            "method": "turn/start",
            "params": {
                "session_id": active_session_id,
                "input": prompt
            }
        });
        ws.send(Message::Text(start_req.to_string().into())).await?;

        let mut active_turn_id: Option<String> = None;
        let mut reply = String::new();

        loop {
            let next = tokio::time::timeout_at(deadline, ws.next()).await;
            let frame = match next {
                Ok(Some(Ok(msg))) => msg,
                Ok(Some(Err(e))) => bail!("OUP WebSocket error: {e}"),
                Ok(None) => break,
                Err(_) => {
                    let _ = send_interrupt(&mut ws, &active_session_id, active_turn_id.as_deref())
                        .await;
                    bail!("turn timed out after {}s", self.turn_timeout.as_secs());
                }
            };

            match frame {
                Message::Text(raw) => {
                    let Ok(val) = serde_json::from_str::<Value>(&raw) else {
                        continue;
                    };

                    // Handle JSON-RPC response for our `turn/start` call (id == "2").
                    if matches_rpc_id(&val, "2") {
                        if let Some(err) = val.get("error") {
                            let msg = err
                                .get("message")
                                .and_then(Value::as_str)
                                .unwrap_or("turn/start failed");
                            bail!("Octos rejected turn/start: {msg}");
                        }
                        if let Some(tid) = val
                            .pointer("/result/turn_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            active_turn_id = Some(tid.to_string());
                        }
                        continue;
                    }

                    let Some(method) = val.get("method").and_then(Value::as_str) else {
                        continue;
                    };
                    let params = val.get("params").unwrap_or(&Value::Null);
                    let event_session = params.get("session_id").and_then(Value::as_str);
                    if event_session.is_some() && event_session != Some(active_session_id.as_str())
                    {
                        continue;
                    }
                    let event_turn = params.get("turn_id").and_then(Value::as_str);
                    if let (Some(expected), Some(actual)) = (active_turn_id.as_deref(), event_turn)
                        && actual != expected
                    {
                        continue;
                    }
                    let payload = params.get("payload").unwrap_or(params);

                    match method {
                        "message/delta" => {
                            if let Some(delta) = payload
                                .get("delta")
                                .or_else(|| payload.get("text"))
                                .and_then(Value::as_str)
                            {
                                reply.push_str(delta);
                            }
                        }
                        "approval/requested" => {
                            if let Some(ref tx) = on_approval {
                                let approval_id = payload
                                    .get("request_id")
                                    .or_else(|| payload.get("approval_id"))
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string();
                                let tool = payload
                                    .get("tool_name")
                                    .or_else(|| payload.get("tool"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("tool")
                                    .to_string();
                                let summary = payload
                                    .get("summary")
                                    .or_else(|| payload.get("reason"))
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
                                && let Some(final_text) = payload
                                    .get("content")
                                    .or_else(|| payload.get("text"))
                                    .and_then(Value::as_str)
                            {
                                reply.push_str(final_text);
                            }
                            let _ = ws.close(None).await;
                            return Ok(reply);
                        }
                        "turn/error" => {
                            let msg = payload
                                .get("message")
                                .or_else(|| payload.get("error"))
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
        request_id: &str,
        decision: &str,
    ) -> Result<()> {
        let req = self.build_request()?;
        let (mut ws, _) = tokio_tungstenite::connect_async(req)
            .await
            .wrap_err("failed to connect to Octos OUP for approval")?;
        let normalized_decision = match decision.trim().to_ascii_lowercase().as_str() {
            "approve" | "allow" | "allow_once" => "allow_once",
            "allow_session" | "always" => "allow_session",
            _ => "deny",
        };
        let payload = json!({
            "jsonrpc": "2.0",
            "id": "1",
            "method": "approval/respond",
            "params": {
                "session_id": session_id,
                "request_id": request_id,
                "decision": normalized_decision
            }
        });
        ws.send(Message::Text(payload.to_string().into())).await?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while let Ok(Some(Ok(msg))) = tokio::time::timeout_at(deadline, ws.next()).await {
            if let Message::Text(raw) = msg
                && let Ok(val) = serde_json::from_str::<Value>(&raw)
                && matches_rpc_id(&val, "1")
            {
                if let Some(err) = val.get("error") {
                    let msg = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("approval/respond failed");
                    let _ = ws.close(None).await;
                    bail!("{msg}");
                }
                break;
            }
        }
        let _ = ws.close(None).await;
        Ok(())
    }
}

fn matches_rpc_id(val: &Value, expected: &str) -> bool {
    match val.get("id") {
        Some(Value::String(s)) => s == expected,
        Some(Value::Number(n)) => n.to_string() == expected,
        _ => false,
    }
}

async fn send_interrupt<S>(ws: &mut S, session_id: &str, turn_id: Option<&str>) -> Result<()>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    let payload = json!({
        "jsonrpc": "2.0",
        "id": "99",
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
