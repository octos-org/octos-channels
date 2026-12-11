mod bridge;
mod channels;
mod config;
mod oup;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use eyre::Result;
use tokio::sync::{Mutex, mpsc};
use tracing::{error, info, warn};

use crate::bridge::{ChannelBridge, DedupCache, InboundMessage, OutboundReply, chunk_message};
use crate::config::Config;
use crate::oup::{ApprovalPrompt, OupClient};

const EXAMPLE_CONFIG: &str = include_str!("../channels.example.toml");

#[derive(Parser)]
#[command(
    name = "octos-channels",
    version,
    about = "Standalone IM channel bridges for Octos (Telegram, Discord, Feishu, WeCom, Matrix)"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Command>,

    /// Path to channels TOML config file (optional if configured via env vars)
    #[arg(short, long, env = "OCTOS_CHANNELS_CONFIG", global = true)]
    config: Option<PathBuf>,

    /// Override Octos server URL (e.g. http://127.0.0.1:8080)
    #[arg(long, env = "OCTOS_URL", global = true)]
    octos_url: Option<String>,

    /// Override Octos bearer token
    #[arg(long, env = "OCTOS_TOKEN", global = true)]
    octos_token: Option<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Start all enabled IM channel bridges (default)
    Run,
    /// Write a starter channels.toml to stdout or --output
    InitConfig {
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "octos_channels=info".into()),
        )
        .init();

    let cli = Cli::parse();
    if let Some(Command::InitConfig { output }) = cli.command {
        match output {
            Some(path) => {
                std::fs::write(&path, EXAMPLE_CONFIG)?;
                println!("Wrote starter config to {}", path.display());
            }
            None => print!("{EXAMPLE_CONFIG}"),
        }
        return Ok(());
    }

    let mut cfg = Config::load(cli.config.as_deref())?;
    if let Some(url) = cli.octos_url {
        cfg.octos.url = url;
    }
    if let Some(token) = cli.octos_token {
        cfg.octos.token = Some(token);
    }

    let oup = OupClient::new(
        &cfg.octos.url,
        cfg.octos.token.clone(),
        cfg.octos.turn_timeout_secs,
    )?;

    let (inbound_tx, inbound_rx) = mpsc::unbounded_channel::<InboundMessage>();
    let bridges = channels::start_enabled(&cfg, inbound_tx).await?;
    if bridges.is_empty() {
        eyre::bail!(
            "no IM channels enabled; pass --config channels.toml or set a channel env var (e.g. TELEGRAM_BOT_TOKEN)"
        );
    }

    info!(
        octos = %cfg.octos.url,
        channels = ?bridges.keys().collect::<Vec<_>>(),
        "octos-channels bridge started"
    );

    run_router(inbound_rx, Arc::new(bridges), oup, cfg.octos.session_prefix).await;
    Ok(())
}

async fn run_router(
    mut rx: mpsc::UnboundedReceiver<InboundMessage>,
    bridges: Arc<HashMap<&'static str, Arc<dyn ChannelBridge>>>,
    oup: OupClient,
    session_prefix: String,
) {
    let dedup = Arc::new(DedupCache::new(2048));
    // Per-chat serial lock + session epoch (for `/new` session resets).
    let chat_locks: Arc<Mutex<HashMap<String, Arc<Mutex<u64>>>>> =
        Arc::new(Mutex::new(HashMap::new()));

    while let Some(msg) = rx.recv().await {
        let dedup_key = format!("{}:{}:{}", msg.channel, msg.chat_id, msg.message_id);
        if !msg.message_id.is_empty() && !dedup.insert_once(dedup_key) {
            continue;
        }
        let Some(bridge) = bridges.get(msg.channel).cloned() else {
            warn!(channel = msg.channel, "no bridge registered for channel");
            continue;
        };

        let chat_key = format!("{}:{}", msg.channel, msg.chat_id);
        let lock = {
            let mut map = chat_locks.lock().await;
            map.entry(chat_key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(0)))
                .clone()
        };

        let oup = oup.clone();
        let prefix = session_prefix.clone();
        tokio::spawn(async move {
            let text = msg.text.trim();
            if text.is_empty() {
                return;
            }

            // Lightweight IM control commands.
            if let Some(rest) = text.strip_prefix("/approve ") {
                let epoch = *lock.lock().await;
                let session_id = session_id_for(&prefix, &chat_key, epoch);
                let reply_text = match oup
                    .respond_approval(&session_id, rest.trim(), "approve")
                    .await
                {
                    Ok(()) => format!("Approved {}", rest.trim()),
                    Err(e) => format!("Approval failed: {e}"),
                };
                send_chunked(bridge.as_ref(), &msg, &reply_text).await;
                return;
            }
            if let Some(rest) = text.strip_prefix("/deny ") {
                let epoch = *lock.lock().await;
                let session_id = session_id_for(&prefix, &chat_key, epoch);
                let reply_text = match oup.respond_approval(&session_id, rest.trim(), "deny").await
                {
                    Ok(()) => format!("Denied {}", rest.trim()),
                    Err(e) => format!("Deny failed: {e}"),
                };
                send_chunked(bridge.as_ref(), &msg, &reply_text).await;
                return;
            }

            let mut epoch_guard = lock.lock().await;
            if text == "/new" || text == "/reset" {
                *epoch_guard += 1;
                send_chunked(bridge.as_ref(), &msg, "Started a fresh Octos session.").await;
                return;
            }

            let session_id = session_id_for(&prefix, &chat_key, *epoch_guard);
            info!(
                channel = msg.channel,
                chat = %msg.chat_id,
                sender = %msg.sender_id,
                session = %session_id,
                "forwarding inbound message to octos"
            );
            bridge.send_typing(&msg.chat_id).await;

            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<ApprovalPrompt>();
            let approval_bridge = bridge.clone();
            let approval_msg = msg.clone();
            let approval_task = tokio::spawn(async move {
                while let Some(ev) = ev_rx.recv().await {
                    let notice = format!(
                        "Approval required for `{}`: {}\nReply `/approve {}` or `/deny {}`.",
                        ev.tool, ev.summary, ev.approval_id, ev.approval_id
                    );
                    send_chunked(approval_bridge.as_ref(), &approval_msg, &notice).await;
                }
            });

            let reply = match oup.run_turn(&session_id, text, Some(ev_tx)).await {
                Ok(content) if !content.trim().is_empty() => content,
                Ok(_) => "(no response)".to_string(),
                Err(e) => {
                    error!(session = %session_id, error = %e, "Octos turn failed");
                    format!("Error: {e}")
                }
            };
            approval_task.abort();
            send_chunked(bridge.as_ref(), &msg, &reply).await;
        });
    }
}

fn session_id_for(prefix: &str, chat_key: &str, epoch: u64) -> String {
    if epoch == 0 {
        format!("{prefix}:{chat_key}")
    } else {
        format!("{prefix}:{chat_key}:s{epoch}")
    }
}

async fn send_chunked(bridge: &dyn ChannelBridge, inbound: &InboundMessage, text: &str) {
    let chunks = chunk_message(text, bridge.max_message_chars());
    for (idx, chunk) in chunks.into_iter().enumerate() {
        let reply = OutboundReply {
            chat_id: inbound.chat_id.clone(),
            reply_to: if idx == 0 && !inbound.message_id.is_empty() {
                Some(inbound.message_id.clone())
            } else {
                None
            },
            text: chunk,
        };
        if let Err(e) = bridge.send(reply).await {
            error!(
                channel = bridge.name(),
                chat = %inbound.chat_id,
                error = %e,
                "failed to deliver IM reply"
            );
            break;
        }
    }
}
