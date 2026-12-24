// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
//! Single-owner bounded stdout writer for the native RPC transport.
use std::io::Write;
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
pub struct RpcWriter {
    sender: tokio::sync::mpsc::Sender<Vec<u8>>,
    failed: CancellationToken,
    mode: crate::RpcMessageUpdates,
    secrets: Vec<crate::config::SecretKey>,
}

pub fn start_rpc_writer<W: Write + Send + 'static>(
    output: W,
    mode: crate::RpcMessageUpdates,
) -> (
    RpcWriter,
    tokio::task::JoinHandle<std::io::Result<()>>,
    CancellationToken,
) {
    start_rpc_writer_with_secrets(output, mode, Vec::new())
}

#[cfg(test)]
pub(crate) fn start_rpc_writer_with_secret<W: Write + Send + 'static>(
    output: W,
    mode: crate::RpcMessageUpdates,
    secret: Option<crate::config::SecretKey>,
) -> (
    RpcWriter,
    tokio::task::JoinHandle<std::io::Result<()>>,
    CancellationToken,
) {
    start_rpc_writer_with_secrets(output, mode, secret.into_iter().collect())
}

pub(crate) fn start_rpc_writer_with_secrets<W: Write + Send + 'static>(
    mut output: W,
    mode: crate::RpcMessageUpdates,
    secrets: Vec<crate::config::SecretKey>,
) -> (
    RpcWriter,
    tokio::task::JoinHandle<std::io::Result<()>>,
    CancellationToken,
) {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
    let failed = CancellationToken::new();
    let failure_signal = failed.clone();
    let runtime = tokio::runtime::Handle::current();
    let task = tokio::task::spawn_blocking(move || {
        let result = (|| {
            loop {
                let line = runtime.block_on(async {
                    tokio::select! {
                        biased;
                        _ = failure_signal.cancelled() => None,
                        line = rx.recv() => line,
                    }
                });
                let Some(line) = line else { break };
                // An OS write already in progress cannot be hard-preempted.
                output.write_all(&line)?;
                output.flush()?;
            }
            if failure_signal.is_cancelled() {
                Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "RPC transport failed",
                ))
            } else {
                output.flush()
            }
        })();
        if result.is_err() {
            failure_signal.cancel();
        }
        result
    });
    (
        RpcWriter {
            sender: tx,
            failed: failed.clone(),
            mode,
            secrets,
        },
        task,
        failed,
    )
}

fn encode_line(value: &serde_json::Value) -> Vec<u8> {
    let mut line = value.to_string().into_bytes();
    line.push(b'\n');
    line
}

impl RpcWriter {
    fn contains_any_secret(&self, value: &serde_json::Value) -> bool {
        self.secrets
            .iter()
            .any(|secret| crate::config::includes_secret(value, secret.as_str()))
    }

    fn encode_checked(&self, value: &serde_json::Value) -> Vec<u8> {
        if self.contains_any_secret(value) {
            let replacement = if value["type"] == "agent_settled" {
                let mut redacted = value.clone();
                redacted["error"] = serde_json::json!("credential material rejected");
                // The rest of `failure` cannot hold provider text.
                if let Some(failure) = redacted["failure"].as_object_mut() {
                    failure.remove("providerCode");
                }
                if self.contains_any_secret(&redacted) {
                    serde_json::json!({"type":"error","error":"credential material rejected"})
                } else {
                    redacted
                }
            } else if value["type"] == "response" {
                crate::protocol::response(
                    None,
                    "invalid",
                    Err("credential material rejected".into()),
                )
            } else {
                serde_json::json!({"type":"error","error":"credential material rejected"})
            };
            return encode_line(&replacement);
        }
        encode_line(value)
    }

    pub fn failure(&self) -> CancellationToken {
        self.failed.clone()
    }

    async fn enqueue(&self, line: Vec<u8>) -> std::io::Result<()> {
        tokio::select! {
            biased;
            _ = self.failed.cancelled() => Err(std::io::Error::new(std::io::ErrorKind::BrokenPipe, "RPC writer failed")),
            result = self.sender.send(line) => result.map_err(|_| {
                self.failed.cancel();
                std::io::Error::new(std::io::ErrorKind::BrokenPipe, "RPC writer closed")
            }),
        }
    }

    /// Only external requests have an enqueue deadline. Ordinary healthy
    /// producers retain backpressure, but all wake on authoritative failure.
    pub async fn write_bounded(&self, value: &serde_json::Value) -> std::io::Result<()> {
        self.write_bounded_timeout(value, std::time::Duration::from_millis(200))
            .await
    }

    pub async fn write_bounded_timeout(
        &self,
        value: &serde_json::Value,
        timeout: std::time::Duration,
    ) -> std::io::Result<()> {
        match tokio::time::timeout(timeout, self.enqueue(self.encode_checked(value))).await {
            Ok(result) => result,
            Err(_) => {
                self.failed.cancel();
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "RPC external request queue stalled",
                ))
            }
        }
    }

    /// Reserve external-request capacity without publishing any bytes. Dropping
    /// this future (or its permit) has no output side effects. The caller can
    /// commit the permit synchronously under its own lifecycle gate.
    pub async fn reserve_bounded(
        &self,
    ) -> std::io::Result<tokio::sync::mpsc::OwnedPermit<Vec<u8>>> {
        let reserve = async {
            tokio::select! {
                biased;
                _ = self.failed.cancelled() => Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe, "RPC writer failed",
                )),
                result = self.sender.clone().reserve_owned() => result.map_err(|_| {
                    self.failed.cancel();
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "RPC writer closed")
                }),
            }
        };
        match tokio::time::timeout(std::time::Duration::from_millis(200), reserve).await {
            Ok(result) => result,
            Err(_) => {
                self.failed.cancel();
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "RPC external request queue stalled",
                ))
            }
        }
    }

    /// RAII closure notification cannot await. Failure to queue is an
    /// authoritative transport failure, not a silently lost notification.
    pub fn try_write_line(&self, value: &serde_json::Value) {
        if !self.failed.is_cancelled() && self.sender.try_send(self.encode_checked(value)).is_err()
        {
            self.failed.cancel();
        }
    }

    /// Non-authoritative progress/update emit: drops on full queue without
    /// killing the transport; only a closed receiver marks stdout failed.
    pub fn try_write_best_effort(&self, value: &serde_json::Value) {
        if self.failed.is_cancelled() {
            return;
        }
        if let Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) =
            self.sender.try_send(self.encode_checked(value))
        {
            self.failed.cancel();
        }
    }
}

pub async fn write_line(out: &RpcWriter, value: &serde_json::Value) {
    let _ = out.enqueue(out.encode_checked(value)).await;
}

pub async fn write_agent_event(out: &RpcWriter, event: &crate::agent::events::AgentEvent) {
    let encoded = super::events::encode(event, out.mode).unwrap_or_else(|_| b"null".to_vec());
    let mut line = if !out.secrets.is_empty() {
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&encoded) {
            if out.contains_any_secret(&value) {
                return write_line(
                    out,
                    &serde_json::json!({"type":"error","error":"credential material rejected"}),
                )
                .await;
            }
        }
        encoded
    } else {
        encoded
    };
    line.push(b'\n');
    let _ = out.enqueue(line).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    include!("external_tools_writer_tests.rs");
}
