// SPDX-License-Identifier: Apache-2.0
//! Host-controlled API and local model runtime.
#![forbid(unsafe_code)]

pub mod agent;
pub mod ai;
pub mod client_requests;
pub mod events;
pub mod external;
pub mod external_tools;
pub mod framing;
pub mod protocol;
pub mod wire;
pub mod writer;

/// RPC message-update wire representation. Missing capability metadata on older
/// hosts means snapshot semantics, not this CLI's default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RpcMessageUpdates {
    #[default]
    CompactDeltas,
    Snapshot,
}

impl RpcMessageUpdates {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CompactDeltas => "compact-deltas",
            Self::Snapshot => "snapshot",
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}
mod cache;
mod catalog;
mod config;
mod constraints;
mod exchange;
mod host;
mod journal;
mod search;
mod usage;

pub use config::read_credential;
pub use host::run;

#[derive(Debug)]
pub(crate) struct Error(String);
type Result<T> = std::result::Result<T, Error>;

impl From<String> for Error {
    fn from(s: String) -> Self {
        Self(s)
    }
}
impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}
impl From<serde_json::Error> for Error {
    fn from(_: serde_json::Error) -> Self {
        Self("invalid JSON or unexpected field".into())
    }
}
impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Self("session transaction failed; state not confirmed".into())
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}
