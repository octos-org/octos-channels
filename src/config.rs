use std::path::Path;

use eyre::{Result, WrapErr};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub octos: OctosConfig,
    #[serde(default)]
    pub webhook: WebhookConfig,
    #[serde(default)]
    pub telegram: Option<TelegramConfig>,
    #[serde(default)]
    pub discord: Option<DiscordConfig>,
    #[serde(default)]
    pub feishu: Option<FeishuConfig>,
    #[serde(default)]
    pub wecom: Option<WecomConfig>,
    #[serde(default)]
    pub matrix: Option<MatrixConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OctosConfig {
    #[serde(default = "default_octos_url")]
    pub url: String,
    #[serde(default)]
    pub token: Option<String>,
    #[serde(default = "default_session_prefix")]
    pub session_prefix: String,
    #[serde(default = "default_turn_timeout")]
    pub turn_timeout_secs: u64,
}

impl Default for OctosConfig {
    fn default() -> Self {
        Self {
            url: default_octos_url(),
            token: None,
            session_prefix: default_session_prefix(),
            turn_timeout_secs: default_turn_timeout(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookConfig {
    #[serde(default = "default_webhook_bind")]
    pub bind: String,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            bind: default_webhook_bind(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TelegramConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub bot_token: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiscordConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub bot_token: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
    #[serde(default = "default_true")]
    pub require_mention_in_guilds: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeishuConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_feishu_region")]
    pub region: String,
    #[serde(default)]
    pub app_id: String,
    #[serde(default)]
    pub app_secret: String,
    #[serde(default)]
    pub verification_token: String,
    #[serde(default)]
    pub allow_from: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WecomConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub corp_id: String,
    #[serde(default)]
    pub agent_id: u64,
    #[serde(default)]
    pub secret: String,
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub encoding_aes_key: String,
    #[serde(default)]
    pub robot_webhook_url: Option<String>,
    #[serde(default)]
    pub allow_from: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MatrixConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_matrix_homeserver")]
    pub homeserver: String,
    #[serde(default)]
    pub access_token: String,
    #[serde(default = "default_true")]
    pub auto_join: bool,
    #[serde(default = "default_true")]
    pub require_mention_in_rooms: bool,
    #[serde(default)]
    pub allow_from: Vec<String>,
}

fn default_octos_url() -> String {
    "http://127.0.0.1:8080".to_string()
}

fn default_session_prefix() -> String {
    "im".to_string()
}

fn default_turn_timeout() -> u64 {
    300
}

fn default_webhook_bind() -> String {
    "127.0.0.1:8092".to_string()
}

fn default_feishu_region() -> String {
    "cn".to_string()
}

fn default_matrix_homeserver() -> String {
    "https://matrix.org".to_string()
}

fn default_true() -> bool {
    true
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = match path {
            Some(p) if p.exists() => {
                let raw = std::fs::read_to_string(p)
                    .wrap_err_with(|| format!("failed to read config {}", p.display()))?;
                toml::from_str::<Config>(&raw)
                    .wrap_err_with(|| format!("invalid TOML in {}", p.display()))?
            }
            Some(p) => eyre::bail!("config file not found: {}", p.display()),
            None => Config::default(),
        };
        cfg.apply_env_overrides();
        Ok(cfg)
    }

    fn apply_env_overrides(&mut self) {
        if let Some(url) = env_non_empty("OCTOS_URL") {
            self.octos.url = url;
        }
        if self.octos.token.as_deref().unwrap_or("").is_empty() {
            self.octos.token = env_non_empty("OCTOS_TOKEN");
        }
        if let Some(bind) = env_non_empty("OCTOS_CHANNELS_WEBHOOK_BIND") {
            self.webhook.bind = bind;
        }

        if let Some(token) = env_non_empty("TELEGRAM_BOT_TOKEN") {
            let tg = self.telegram.get_or_insert_with(Default::default);
            if tg.bot_token.is_empty() {
                tg.bot_token = token;
            }
            tg.enabled = true;
        }
        if let Some(token) = env_non_empty("DISCORD_BOT_TOKEN") {
            let dc = self.discord.get_or_insert_with(Default::default);
            if dc.bot_token.is_empty() {
                dc.bot_token = token;
            }
            dc.enabled = true;
        }
        if let (Some(app_id), Some(app_secret)) = (
            env_non_empty("FEISHU_APP_ID"),
            env_non_empty("FEISHU_APP_SECRET"),
        ) {
            let fs = self.feishu.get_or_insert_with(Default::default);
            if fs.app_id.is_empty() {
                fs.app_id = app_id;
            }
            if fs.app_secret.is_empty() {
                fs.app_secret = app_secret;
            }
            if fs.verification_token.is_empty()
                && let Some(vt) = env_non_empty("FEISHU_VERIFICATION_TOKEN")
            {
                fs.verification_token = vt;
            }
            fs.enabled = true;
        }
        if let (Some(corp_id), Some(secret)) = (
            env_non_empty("WECOM_CORP_ID"),
            env_non_empty("WECOM_SECRET"),
        ) {
            let wc = self.wecom.get_or_insert_with(Default::default);
            if wc.corp_id.is_empty() {
                wc.corp_id = corp_id;
            }
            if wc.secret.is_empty() {
                wc.secret = secret;
            }
            if wc.agent_id == 0
                && let Some(id) = env_non_empty("WECOM_AGENT_ID").and_then(|s| s.parse().ok())
            {
                wc.agent_id = id;
            }
            if wc.token.is_empty()
                && let Some(t) = env_non_empty("WECOM_TOKEN")
            {
                wc.token = t;
            }
            if wc.encoding_aes_key.is_empty()
                && let Some(k) = env_non_empty("WECOM_ENCODING_AES_KEY")
            {
                wc.encoding_aes_key = k;
            }
            wc.enabled = true;
        }
        if let Some(token) = env_non_empty("MATRIX_ACCESS_TOKEN") {
            let mx = self.matrix.get_or_insert_with(Default::default);
            if mx.access_token.is_empty() {
                mx.access_token = token;
            }
            if let Some(hs) = env_non_empty("MATRIX_HOMESERVER") {
                mx.homeserver = hs;
            }
            mx.enabled = true;
        }
    }
}
