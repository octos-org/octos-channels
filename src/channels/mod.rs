pub mod discord;
pub mod feishu;
pub mod matrix;
pub mod telegram;
pub mod wecom;

use std::collections::HashMap;
use std::sync::Arc;

use axum::{Router, routing::get};
use eyre::{Result, WrapErr};
use tokio::sync::mpsc;
use tracing::{error, info};

use crate::bridge::{ChannelBridge, InboundMessage};
use crate::config::Config;

/// Start all channels marked `enabled = true` in config and return their outbound bridges.
pub async fn start_enabled(
    cfg: &Config,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
) -> Result<HashMap<&'static str, Arc<dyn ChannelBridge>>> {
    let mut bridges: HashMap<&'static str, Arc<dyn ChannelBridge>> = HashMap::new();
    let mut webhook_router: Option<Router> = None;

    if let Some(ref tg) = cfg.telegram
        && tg.enabled
    {
        let bridge = telegram::start(tg.clone(), inbound_tx.clone())?;
        bridges.insert(bridge.name(), bridge);
    }

    if let Some(ref dc) = cfg.discord
        && dc.enabled
    {
        let bridge = discord::start(dc.clone(), inbound_tx.clone())?;
        bridges.insert(bridge.name(), bridge);
    }

    if let Some(ref fs) = cfg.feishu
        && fs.enabled
    {
        let (bridge, routes) = feishu::build(fs.clone(), inbound_tx.clone())?;
        bridges.insert(bridge.name(), bridge);
        webhook_router = Some(merge_router(webhook_router, routes));
    }

    if let Some(ref wc) = cfg.wecom
        && wc.enabled
    {
        let (bridge, routes) = wecom::build(wc.clone(), inbound_tx.clone())?;
        bridges.insert(bridge.name(), bridge);
        webhook_router = Some(merge_router(webhook_router, routes));
    }

    if let Some(ref mx) = cfg.matrix
        && mx.enabled
    {
        let bridge = matrix::start(mx.clone(), inbound_tx).await?;
        bridges.insert(bridge.name(), bridge);
    }

    if let Some(router) = webhook_router {
        let app = router.route("/health", get(|| async { "ok" }));
        let listener = tokio::net::TcpListener::bind(&cfg.webhook.bind)
            .await
            .wrap_err_with(|| format!("failed to bind webhook listener on {}", cfg.webhook.bind))?;
        info!(bind = %cfg.webhook.bind, "IM webhook server listening");
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, app).await {
                error!(error = %e, "webhook server exited");
            }
        });
    }

    Ok(bridges)
}

fn merge_router(existing: Option<Router>, next: Router) -> Router {
    match existing {
        Some(base) => base.merge(next),
        None => next,
    }
}
