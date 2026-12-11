use std::collections::{HashSet, VecDeque};
use std::sync::Mutex;

use async_trait::async_trait;
use eyre::Result;

/// Normalized inbound message from any IM platform.
#[derive(Debug, Clone)]
pub struct InboundMessage {
    pub channel: &'static str,
    pub chat_id: String,
    pub sender_id: String,
    pub message_id: String,
    pub text: String,
}

/// Outbound reply sent back to a specific IM chat.
#[derive(Debug, Clone)]
pub struct OutboundReply {
    pub chat_id: String,
    pub reply_to: Option<String>,
    pub text: String,
}

/// Minimal contract every IM adapter implements.
#[async_trait]
pub trait ChannelBridge: Send + Sync {
    fn name(&self) -> &'static str;
    fn max_message_chars(&self) -> usize {
        4000
    }
    async fn send(&self, reply: OutboundReply) -> Result<()>;
    async fn send_typing(&self, _chat_id: &str) {}
}

/// Bounded FIFO deduplication cache for webhook/polling redeliveries.
pub struct DedupCache {
    cap: usize,
    inner: Mutex<(VecDeque<String>, HashSet<String>)>,
}

impl DedupCache {
    pub fn new(cap: usize) -> Self {
        Self {
            cap: cap.max(1),
            inner: Mutex::new((VecDeque::new(), HashSet::new())),
        }
    }

    /// Returns `true` the first time `key` is seen, `false` if duplicate.
    pub fn insert_once(&self, key: String) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if guard.1.contains(&key) {
            return false;
        }
        if guard.0.len() >= self.cap
            && let Some(oldest) = guard.0.pop_front()
        {
            guard.1.remove(&oldest);
        }
        guard.0.push_back(key.clone());
        guard.1.insert(key);
        true
    }
}

/// Empty allowlist permits all; non-empty matches either `sender_id` or `chat_id`.
pub fn is_allowed(allow_from: &[String], sender_id: &str, chat_id: &str) -> bool {
    allow_from.is_empty()
        || allow_from
            .iter()
            .any(|entry| entry == sender_id || entry == chat_id)
}

/// Split text cleanly on paragraph/line/UTF-8 char boundaries without breaking runes.
pub fn chunk_message(text: &str, max_chars: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    let limit = max_chars.max(64);
    let mut chunks = Vec::new();
    let mut rest = text;
    while rest.chars().count() > limit {
        let byte_limit = rest
            .char_indices()
            .nth(limit)
            .map(|(i, _)| i)
            .unwrap_or(rest.len());
        let slice = &rest[..byte_limit];
        let split_at = slice
            .rfind("\n\n")
            .or_else(|| slice.rfind('\n'))
            .or_else(|| slice.rfind(' '))
            .filter(|&i| i > byte_limit / 3)
            .unwrap_or(byte_limit);
        chunks.push(rest[..split_at].trim_end().to_string());
        rest = rest[split_at..].trim_start();
    }
    if !rest.is_empty() {
        chunks.push(rest.to_string());
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedup_evicts_oldest() {
        let cache = DedupCache::new(2);
        assert!(cache.insert_once("a".into()));
        assert!(!cache.insert_once("a".into()));
        assert!(cache.insert_once("b".into()));
        assert!(cache.insert_once("c".into()));
        assert!(cache.insert_once("a".into()));
    }

    #[test]
    fn chunk_preserves_utf8_and_splits_cleanly() {
        let text = "你好世界\n".repeat(30);
        let chunks = chunk_message(&text, 64);
        assert!(chunks.len() >= 2);
        assert!(chunks.iter().all(|c| c.chars().count() <= 64));
    }

    #[test]
    fn allowlist_matches_sender_or_chat() {
        assert!(is_allowed(&[], "u1", "c1"));
        let list = vec!["u1".to_string()];
        assert!(is_allowed(&list, "u1", "c2"));
        assert!(is_allowed(&list, "u2", "u1"));
        assert!(!is_allowed(&list, "u2", "c2"));
    }
}
