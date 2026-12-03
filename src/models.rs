use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BodyEncoding {
    Utf8,
    Base64,
}

impl Default for BodyEncoding {
    fn default() -> Self {
        Self::Utf8
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookRequest {
    pub seq: u64,
    pub request_id: String,
    pub channel_id: String,
    pub method: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub body: String,
    pub body_encoding: BodyEncoding,
    pub received_at: u64,
    #[serde(default)]
    pub sync_reply: bool,
}

#[derive(Debug, Clone)]
pub struct NewWebhookRequest {
    pub request_id: String,
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub body: String,
    pub body_encoding: BodyEncoding,
    pub received_at: u64,
    pub sync_reply: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookReply {
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default = "default_status")]
    pub status: u16,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub body_encoding: BodyEncoding,
}

fn default_status() -> u16 {
    200
}

#[derive(Debug, Clone, Default)]
pub struct ChannelOptions {
    pub max_requests: Option<u64>,
    pub ttl_ms: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ChannelInfo {
    pub id: String,
    pub created: bool,
    pub total_received: u64,
    pub max_requests: Option<u64>,
    pub expires_at: Option<u64>,
}

#[derive(Debug, Clone, Default)]
pub struct CleanupStats {
    pub removed_requests: usize,
    pub removed_channels: usize,
}
