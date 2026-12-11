# octos-channels

Standalone IM channel bridges for [Octos](https://github.com/octos-org/octos) supporting **Telegram**, **Discord**, **Feishu / Lark**, **WeCom (Enterprise WeChat)**, and **Matrix**.

- **Zero coupling to `octos-server` / `octos-agent`**: connects to any running `octos serve` instance over the standard Octos UI Protocol WebSocket (`/api/ui-protocol/ws`).
- **On-demand channel selection**: enable only the IM platforms you use via `channels.toml` or environment variables.
- **Built-in IM controls**: `/new` (reset session), `/approve <id>` & `/deny <id>` (tool approvals), sender/chat allowlists, deduplication, and UTF-8-safe message chunking.

## Install

```bash
cargo install --git https://github.com/octos-org/octos-channels
```

## Quick Start

1. Start an Octos server:

```bash
octos serve --port 8080
```

2. Run `octos-channels` with only the channel(s) you need — either via environment variables:

```bash
# Telegram only
OCTOS_URL=http://127.0.0.1:8080 TELEGRAM_BOT_TOKEN=123456:ABC... octos-channels

# Discord only
OCTOS_URL=http://127.0.0.1:8080 DISCORD_BOT_TOKEN=MTIz... octos-channels

# Matrix only
OCTOS_URL=http://127.0.0.1:8080 MATRIX_HOMESERVER=https://matrix.org MATRIX_ACCESS_TOKEN=syt_... octos-channels
```

Or generate and edit a config file:

```bash
octos-channels init-config -o channels.toml
octos-channels --config channels.toml
```

## Per-Channel Configuration Examples

### Telegram (Long Polling — no public URL needed)

```toml
[octos]
url = "http://127.0.0.1:8080"

[telegram]
enabled = true
bot_token = "123456:ABC..."
allow_from = ["123456789"] # optional user/chat allowlist
```

### Discord (Gateway v10 — no public URL needed)

Enable **Message Content Intent** in the Discord Developer Portal.

```toml
[discord]
enabled = true
bot_token = "MTIz..."
require_mention_in_guilds = true
```

### Feishu / Lark (Webhook: `POST /feishu/events`)

```toml
[webhook]
bind = "0.0.0.0:8092"

[feishu]
enabled = true
region = "cn" # or "global" for Lark
app_id = "cli_xxx"
app_secret = "xxx"
verification_token = "xxx"
```

### WeCom (Webhook: `GET/POST /wecom/callback`)

```toml
[webhook]
bind = "0.0.0.0:8092"

[wecom]
enabled = true
corp_id = "wwxxx"
agent_id = 1000002
secret = "xxx"
token = "xxx"
encoding_aes_key = "43-char-aes-key"
```

### Matrix (`/sync` Long Polling — no public URL needed)

```toml
[matrix]
enabled = true
homeserver = "https://matrix.org"
access_token = "syt_..."
auto_join = true
require_mention_in_rooms = true
```

## Connecting to Authenticated `octos serve`

Pass the bearer token via `OCTOS_TOKEN` or `[octos] token = "..."`. Each IM chat maps to an isolated Octos session `<session_prefix>:<channel>:<chat_id>` (send `/new` in chat to start a fresh session).
