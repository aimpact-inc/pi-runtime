// Adapted by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
use serde_json::{json, Value};

pub const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
pub const PI_BASELINE: &str = "1.2.0";
pub const MAX_CLIENT_PROMPT_BYTES: usize = 65_536;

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
