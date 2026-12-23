// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
use serde_json::{json, Value};

pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
/// Raise this when a host written for the previous contract would break.
pub const RPC_CONTRACT_VERSION: u32 = 1;
pub const PI_BASELINE: &str = "1.2.0";
pub const MAX_CLIENT_PROMPT_BYTES: usize = 65_536;

/// Identifies this executable. `commit` and `dirty` are null when the build had
/// no git repository, for example from a source archive.
pub fn build_identity() -> Value {
    let commit = env!("PI_RUNTIME_COMMIT");
    let known = !commit.is_empty();
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "target": env!("PI_RUNTIME_TARGET"),
        "commit": known.then_some(commit),
        "dirty": known.then_some(env!("PI_RUNTIME_DIRTY") == "true"),
    })
}

pub fn response(id: Option<Value>, command: &str, result: Result<Option<Value>, String>) -> Value {
    let mut out = json!({
        "type": "response",
        "command": command,
        "success": result.is_ok(),
        // Keep the original remote-client response fields during the RPC
        // protocol transition. New clients use success/data; older clients
        // still require status/result to deserialize the response.
        "status": if result.is_ok() { "ok" } else { "error" },
    });
    if let Some(id) = id {
        out["id"] = id;
    }
    match result {
        Ok(Some(data)) => {
            out["data"] = data.clone();
            out["result"] = data;
        }
        Ok(None) => {}
        Err(error) => out["error"] = json!(error),
    }
    out
}
