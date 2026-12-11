use std::sync::Arc;
use std::time::{Duration, Instant};

use aes::Aes256;
use async_trait::async_trait;
use axum::{
    Router,
    extract::{Query, State},
    http::StatusCode,
    routing::get,
};
use base64::Engine;
use base64::alphabet;
use base64::engine::{GeneralPurpose, GeneralPurposeConfig};
use cbc::cipher::{BlockDecryptMut, KeyIvInit, block_padding::NoPadding};
use eyre::{Result, WrapErr, bail};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, mpsc};
use tracing::{info, warn};

use crate::bridge::{ChannelBridge, InboundMessage, OutboundReply, is_allowed};
use crate::config::WecomConfig;

const WECOM_API: &str = "https://qyapi.weixin.qq.com/cgi-bin";

struct TokenCache {
    token: String,
    expires_at: Instant,
}

pub struct WecomBridge {
    http: reqwest::Client,
    corp_id: String,
    agent_id: u64,
    secret: String,
    robot_webhook_url: Option<String>,
    token_cache: Mutex<Option<TokenCache>>,
}

#[derive(Clone)]
struct CallbackState {
    corp_id: String,
    token: String,
    aes_key: Option<[u8; 32]>,
    allow_from: Vec<String>,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
}

#[derive(Deserialize)]
struct CallbackQuery {
    msg_signature: String,
    timestamp: String,
    nonce: String,
    echostr: Option<String>,
}

pub fn build(
    cfg: WecomConfig,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) -> Result<(Arc<dyn ChannelBridge>, Router)> {
    if cfg.corp_id.trim().is_empty() && cfg.robot_webhook_url.as_deref().unwrap_or("").is_empty() {
        bail!("wecom enabled but neither corp_id/secret nor robot_webhook_url is configured");
    }
    let aes_key = if cfg.encoding_aes_key.trim().is_empty() {
        None
    } else {
        Some(decode_aes_key(cfg.encoding_aes_key.trim())?)
    };
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    let bridge = Arc::new(WecomBridge {
        http,
        corp_id: cfg.corp_id.trim().to_string(),
        agent_id: cfg.agent_id,
        secret: cfg.secret.trim().to_string(),
        robot_webhook_url: cfg.robot_webhook_url.clone(),
        token_cache: Mutex::new(None),
    });

    let state = CallbackState {
        corp_id: cfg.corp_id.trim().to_string(),
        token: cfg.token.trim().to_string(),
        aes_key,
        allow_from: cfg.allow_from,
        inbound_tx,
    };
    let router = Router::new()
        .route(
            "/wecom/callback",
            get(verify_callback).post(receive_callback),
        )
        .with_state(state);
    info!("wecom channel mounted at GET/POST /wecom/callback");
    Ok((bridge, router))
}

impl WecomBridge {
    async fn access_token(&self) -> Result<String> {
        let mut cache = self.token_cache.lock().await;
        if let Some(ref entry) = *cache
            && Instant::now() < entry.expires_at
        {
            return Ok(entry.token.clone());
        }
        let resp: Value = self
            .http
            .get(format!(
                "{WECOM_API}/gettoken?corpid={}&corpsecret={}",
                self.corp_id, self.secret
            ))
            .send()
            .await?
            .json()
            .await?;
        let token = resp
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| eyre::eyre!("wecom access_token missing: {resp}"))?
            .to_string();
        let ttl = resp
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(7200);
        *cache = Some(TokenCache {
            token: token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl.saturating_sub(120).max(60)),
        });
        Ok(token)
    }
}

#[async_trait]
impl ChannelBridge for WecomBridge {
    fn name(&self) -> &'static str {
        "wecom"
    }

    fn max_message_chars(&self) -> usize {
        2000
    }

    async fn send(&self, reply: OutboundReply) -> Result<()> {
        if let Some(ref webhook) = self.robot_webhook_url
            && self.secret.is_empty()
        {
            let resp = self
                .http
                .post(webhook)
                .json(&json!({ "msgtype": "markdown", "markdown": { "content": reply.text } }))
                .send()
                .await?;
            if !resp.status().is_success() {
                bail!("wecom robot webhook failed ({})", resp.status());
            }
            return Ok(());
        }
        let token = self.access_token().await?;
        let body = json!({
            "touser": reply.chat_id,
            "msgtype": "text",
            "agentid": self.agent_id,
            "text": { "content": reply.text }
        });
        let resp: Value = self
            .http
            .post(format!("{WECOM_API}/message/send?access_token={token}"))
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        if resp.get("errcode").and_then(Value::as_i64).unwrap_or(0) != 0 {
            bail!("wecom message/send error: {resp}");
        }
        Ok(())
    }
}

async fn verify_callback(
    State(state): State<CallbackState>,
    Query(q): Query<CallbackQuery>,
) -> (StatusCode, String) {
    let Some(echostr) = q.echostr else {
        return (StatusCode::BAD_REQUEST, "missing echostr".into());
    };
    if !verify_signature(
        &state.token,
        &q.timestamp,
        &q.nonce,
        &echostr,
        &q.msg_signature,
    ) {
        warn!("wecom GET callback signature mismatch");
        return (StatusCode::FORBIDDEN, "invalid signature".into());
    }
    let Some(key) = state.aes_key else {
        return (StatusCode::OK, echostr);
    };
    match decrypt_message(&key, &echostr, &state.corp_id) {
        Ok(plain) => (StatusCode::OK, plain),
        Err(e) => {
            warn!(error = %e, "wecom echostr decrypt failed");
            (StatusCode::BAD_REQUEST, "decrypt failed".into())
        }
    }
}

async fn receive_callback(
    State(state): State<CallbackState>,
    Query(q): Query<CallbackQuery>,
    body: String,
) -> (StatusCode, &'static str) {
    let xml = if let Some(encrypted) = extract_xml_tag(&body, "Encrypt") {
        if !verify_signature(
            &state.token,
            &q.timestamp,
            &q.nonce,
            &encrypted,
            &q.msg_signature,
        ) {
            warn!("wecom POST callback signature mismatch");
            return (StatusCode::FORBIDDEN, "invalid signature");
        }
        let Some(key) = state.aes_key else {
            return (StatusCode::BAD_REQUEST, "missing encoding_aes_key");
        };
        match decrypt_message(&key, &encrypted, &state.corp_id) {
            Ok(plain) => plain,
            Err(e) => {
                warn!(error = %e, "wecom message decrypt failed");
                return (StatusCode::BAD_REQUEST, "decrypt failed");
            }
        }
    } else {
        body
    };

    if extract_xml_tag(&xml, "MsgType").as_deref() == Some("text") {
        let sender = extract_xml_tag(&xml, "FromUserName").unwrap_or_default();
        let text = extract_xml_tag(&xml, "Content").unwrap_or_default();
        let message_id = extract_xml_tag(&xml, "MsgId").unwrap_or_default();
        if !sender.is_empty()
            && !text.trim().is_empty()
            && is_allowed(&state.allow_from, &sender, &sender)
        {
            let _ = state.inbound_tx.send(InboundMessage {
                channel: "wecom",
                chat_id: sender.clone(),
                sender_id: sender,
                message_id,
                text,
            });
        }
    }
    (StatusCode::OK, "success")
}

// ── Minimal WeCom signature, AES-256-CBC decrypt, and XML tag extraction ─────

fn decode_aes_key(encoding_aes_key: &str) -> Result<[u8; 32]> {
    let padded = format!("{encoding_aes_key}=");
    let raw = base64_decode_lenient(&padded).wrap_err("invalid encoding_aes_key base64")?;
    raw.try_into()
        .map_err(|_| eyre::eyre!("encoding_aes_key must decode to 32 bytes"))
}

fn base64_decode_lenient(input: &str) -> Result<Vec<u8>> {
    const LENIENT: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
    );
    let cleaned: String = input.chars().filter(|c| !c.is_whitespace()).collect();
    LENIENT.decode(cleaned).wrap_err("base64 decode failed")
}

fn verify_signature(token: &str, timestamp: &str, nonce: &str, encrypt: &str, sig: &str) -> bool {
    let mut parts = [token, timestamp, nonce, encrypt];
    parts.sort_unstable();
    let joined = parts.concat();
    let digest = sha1(joined.as_bytes());
    let expected: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    expected == sig
}

fn decrypt_message(key: &[u8; 32], encrypted_b64: &str, expected_corp_id: &str) -> Result<String> {
    let mut buf = base64_decode_lenient(encrypted_b64)?;
    if buf.is_empty() || buf.len() % 16 != 0 {
        bail!("ciphertext length not aligned to 16 bytes");
    }
    let iv: [u8; 16] = key[..16].try_into().unwrap();
    let decryptor = cbc::Decryptor::<Aes256>::new(key.into(), &iv.into());
    decryptor
        .decrypt_padded_mut::<NoPadding>(&mut buf)
        .map_err(|_| eyre::eyre!("AES-256-CBC decrypt failed"))?;

    let pad = *buf.last().ok_or_else(|| eyre::eyre!("empty plaintext"))? as usize;
    if pad == 0 || pad > 32 || pad > buf.len() {
        bail!("invalid PKCS#7 padding byte: {pad}");
    }
    if !buf[buf.len() - pad..].iter().all(|&b| b == pad as u8) {
        bail!("invalid PKCS#7 padding bytes");
    }
    let unpadded = &buf[..buf.len() - pad];
    if unpadded.len() < 20 {
        bail!("decrypted payload too short");
    }
    let msg_len = u32::from_be_bytes(unpadded[16..20].try_into().unwrap()) as usize;
    if 20 + msg_len > unpadded.len() {
        bail!("message length exceeds decrypted payload");
    }
    let msg = std::str::from_utf8(&unpadded[20..20 + msg_len])?.to_string();
    let corp = std::str::from_utf8(&unpadded[20 + msg_len..])?;
    if !expected_corp_id.is_empty() && corp != expected_corp_id {
        bail!("corp_id mismatch in decrypted payload");
    }
    Ok(msg)
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    let raw = xml[start..end].trim();
    if let Some(inner) = raw
        .strip_prefix("<![CDATA[")
        .and_then(|s| s.strip_suffix("]]>"))
    {
        Some(inner.to_string())
    } else {
        Some(raw.to_string())
    }
}

fn sha1(data: &[u8]) -> [u8; 20] {
    let (mut h0, mut h1, mut h2, mut h3, mut h4): (u32, u32, u32, u32, u32) =
        (0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0);
    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks(64) {
        let mut w = [0u32; 80];
        for (i, word) in w.iter_mut().take(16).enumerate() {
            *word = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, h) in [h0, h1, h2, h3, h4].into_iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&h.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_cdata_and_plain_xml() {
        let xml = "<xml><MsgType><![CDATA[text]]></MsgType><Content>hello</Content></xml>";
        assert_eq!(extract_xml_tag(xml, "MsgType").as_deref(), Some("text"));
        assert_eq!(extract_xml_tag(xml, "Content").as_deref(), Some("hello"));
    }

    #[test]
    fn sha1_matches_rfc3174_vector() {
        let hex: String = sha1(b"abc").iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex, "a9993e364706816aba3e25717850c26c9cd0d89d");
    }

    #[test]
    fn verify_signature_accepts_valid_and_rejects_tampered() {
        let (token, ts, nonce, enc) = ("my_token", "1700000000", "nonce123", "ENCRYPTED_BODY");
        let mut parts = [token, ts, nonce, enc];
        parts.sort_unstable();
        let valid_sig: String = sha1(parts.concat().as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();

        assert!(verify_signature(token, ts, nonce, enc, &valid_sig));
        assert!(!verify_signature(
            token,
            ts,
            nonce,
            enc,
            "0000000000000000000000000000000000000000"
        ));
        assert!(!verify_signature(
            token,
            "1700000001",
            nonce,
            enc,
            &valid_sig
        ));
        assert!(!verify_signature(token, ts, "other_nonce", enc, &valid_sig));
        assert!(!verify_signature(
            token,
            ts,
            nonce,
            "TAMPERED_BODY",
            &valid_sig
        ));
    }

    fn encrypt_wecom_payload(key: &[u8; 32], msg: &str, corp_id: &str) -> String {
        use cbc::cipher::BlockEncryptMut;
        let mut plain = Vec::new();
        plain.extend_from_slice(&[0x42u8; 16]);
        plain.extend_from_slice(&(msg.len() as u32).to_be_bytes());
        plain.extend_from_slice(msg.as_bytes());
        plain.extend_from_slice(corp_id.as_bytes());
        let rem = plain.len() % 32;
        let pad = 32 - rem;
        plain.resize(plain.len() + pad, pad as u8);

        let iv: [u8; 16] = key[..16].try_into().unwrap();
        let encryptor = cbc::Encryptor::<Aes256>::new(key.into(), &iv.into());
        let len = plain.len();
        encryptor
            .encrypt_padded_mut::<NoPadding>(&mut plain, len)
            .expect("aligned WeCom buffer");
        base64::engine::general_purpose::STANDARD.encode(plain)
    }

    #[test]
    fn aes_cbc_roundtrip_and_malformed_or_wrong_corp_rejected() {
        let key = [0x11u8; 32];
        let corp = "ww1234567890abcdef";
        let xml = "<xml><MsgType><![CDATA[text]]></MsgType><Content><![CDATA[hi]]></Content></xml>";
        let cipher_b64 = encrypt_wecom_payload(&key, xml, corp);

        // Valid roundtrip
        let plain = decrypt_message(&key, &cipher_b64, corp).unwrap();
        assert_eq!(plain, xml);

        // Wrong CorpID rejected
        assert!(decrypt_message(&key, &cipher_b64, "ww_wrong_corp").is_err());

        // Malformed base64 rejected
        assert!(decrypt_message(&key, "%%%not-base64%%%", corp).is_err());

        // Unaligned ciphertext length rejected (not a multiple of 16 bytes)
        let short_b64 = base64::engine::general_purpose::STANDARD.encode([1u8; 15]);
        assert!(decrypt_message(&key, &short_b64, corp).is_err());

        // Empty ciphertext rejected
        assert!(decrypt_message(&key, "", corp).is_err());

        // Wrong key corrupts padding/payload and is rejected
        let wrong_key = [0x22u8; 32];
        assert!(decrypt_message(&wrong_key, &cipher_b64, corp).is_err());

        // Invalid encoding_aes_key length rejected
        assert!(decode_aes_key("too_short").is_err());
    }
}
