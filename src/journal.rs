// SPDX-License-Identifier: Apache-2.0
//! One host-selected database per conversation. A committed assistant message and
//! its operation reservations are indivisible, including across process death.
use crate::agent::AgentMessage;
use crate::ai::{Content, StopReason};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs::{File, OpenOptions};
use std::path::Path;
use std::sync::Mutex;
use uuid::Uuid;

use crate::{
    constraints::{Snapshot, FLOOR, SNAPSHOT},
    external::valid_tool_name,
    Result,
};

pub(crate) fn id() -> String {
    Uuid::now_v7().to_string()
}

pub(crate) fn digest(args: &Value) -> String {
    let mut value = args.clone();
    value.sort_all_objects();
    crate::sha256_hex(value.to_string().as_bytes())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Operation {
    pub operation_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub arguments: Value,
    pub arguments_sha256: String,
    pub replay_safe: bool,
    pub dispatched: bool,
    /// Whether the model was given this tool. Unknown for a call saved by a
    /// runtime that did not record it.
    #[serde(skip)]
    pub offered: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DiscardedOperation {
    pub operation_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub dispatched: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct DiscardedTurn {
    pub discarded: bool,
    pub turn_id: Option<String>,
    pub operations: Vec<DiscardedOperation>,
    pub unapplied_steers: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct PromptSettlement {
    pub outcome: String,
    pub error: Option<String>,
    pub failure: Option<Value>,
}

#[derive(Clone, Debug)]
pub(crate) enum PromptAdmission {
    Started,
    DuplicateSettled {
        turn_id: String,
        settled: PromptSettlement,
    },
}

#[derive(Clone)]
pub(crate) struct Record {
    pub seq: i64,
    pub message: AgentMessage,
    pub metadata: Value,
}

pub(crate) struct Journal {
    db: Mutex<Connection>,
    /// The last message written before the session changed its model. Provider
    /// data up to here belongs to another endpoint. Zero without a change.
    pub carried_through: i64,
    pub model_changed: bool,
    _lock: File,
}

const SCHEMA: &str = "
PRAGMA journal_mode = DELETE;
PRAGMA synchronous = EXTRA;
PRAGMA trusted_schema = OFF;
PRAGMA temp_store = MEMORY;
CREATE TABLE IF NOT EXISTS binding (id INTEGER PRIMARY KEY CHECK(id = 1), identity TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS carried (id INTEGER PRIMARY KEY CHECK(id = 1), through INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS messages (
  seq INTEGER PRIMARY KEY, body TEXT NOT NULL, metadata TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS summaries (
  seq INTEGER PRIMARY KEY, body TEXT NOT NULL, metadata TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS operations (
  ordinal INTEGER PRIMARY KEY, operation_id TEXT UNIQUE NOT NULL, tool_call TEXT UNIQUE NOT NULL,
  tool TEXT NOT NULL, args TEXT NOT NULL, digest TEXT NOT NULL, safe INTEGER NOT NULL,
  dispatched INTEGER NOT NULL DEFAULT 0, offered INTEGER
);
CREATE TABLE IF NOT EXISTS requests (
  id TEXT PRIMARY KEY, turn TEXT NOT NULL, kind TEXT NOT NULL, usage TEXT
);
CREATE INDEX IF NOT EXISTS by_turn ON requests(turn);
CREATE TABLE IF NOT EXISTS search_grants (
  turn TEXT PRIMARY KEY, digest TEXT NOT NULL, route TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS queue (
  seq INTEGER PRIMARY KEY, id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS turn_state (
  id INTEGER PRIMARY KEY CHECK(id=1), turn TEXT, paused INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS prompt_requests (
  request_id TEXT PRIMARY KEY,
  turn_id TEXT UNIQUE NOT NULL,
  digest TEXT NOT NULL,
  outcome TEXT,
  error TEXT,
  failure TEXT
);
INSERT OR IGNORE INTO turn_state (id) VALUES (1);
";

impl Operation {
    pub(crate) fn is_search(&self) -> bool {
        matches!(self.tool_name.as_str(), "web_search" | "web_read")
    }

    /// The model invented this tool, so no host can ever have run the call.
    /// Without a record, only a name that no host can register proves it.
    pub(crate) fn never_offered(&self) -> bool {
        !self.dispatched
            && !self
                .offered
                .unwrap_or_else(|| valid_tool_name(&self.tool_name))
    }
}

fn db_error(_: rusqlite::Error) -> String {
    "session transaction failed; operation state not confirmed".into()
}

/// Continue the conversation on another endpoint. The messages stay as they
/// are. Only the place where the previous endpoint ends is recorded.
fn rebind(db: &mut Connection, binding: &str) -> Result<()> {
    let tx = db.transaction().map_err(db_error)?;
    if tx.prepare("SELECT 1 FROM operations LIMIT 1")?.exists([])? {
        return Err("cannot change the model while tool operations are pending; reopen with the previous model and resolve them".into());
    }
    let unfinished: bool =
        tx.query_row("SELECT turn IS NOT NULL FROM turn_state", [], |r| r.get(0))?;
    if unfinished {
        return Err("cannot change the model during an unfinished turn; reopen with the previous model and resume it".into());
    }
    tx.execute("UPDATE binding SET identity=? WHERE id=1", [binding])?;
    tx.execute(
        "INSERT OR REPLACE INTO carried SELECT 1, COALESCE(MAX(seq),0) FROM messages",
        [],
    )?;
    tx.commit().map_err(db_error)?;
    Ok(())
}

impl Journal {
    pub(crate) fn open(
        dir: &Path,
        session: &str,
        binding: &str,
        allow_change: bool,
    ) -> Result<Self> {
        if !dir.is_absolute()
            || session.is_empty()
            || session.len() > 128
            || !session
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        {
            return Err(
                "sessionDir must be absolute and sessionId must be a plain identifier".into(),
            );
        }
        std::fs::create_dir_all(dir).map_err(|_| "cannot create sessionDir")?;
        let root = dir
            .canonicalize()
            .map_err(|_| "cannot resolve sessionDir")?;
        let lock_path = root.join(format!("session-{session}.lock"));
        if lock_path.symlink_metadata().is_ok_and(|m| !m.is_file()) {
            return Err("invalid session lock".into());
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options
            .open(&lock_path)
            .map_err(|_| "cannot open session lock")?;
        lock.try_lock().map_err(|_| "session already in use")?;
        let path = root.join(format!("session-{session}.sqlite3"));
        if !path.exists() {
            options
                .create_new(true)
                .open(&path)
                .map_err(|_| "cannot create session")?;
        }
        let mut db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(db_error)?;
        db.execute_batch(SCHEMA).map_err(db_error)?;
        db.execute("INSERT OR IGNORE INTO binding VALUES (1,?1)", [binding])
            .map_err(db_error)?;
        let prior: String = db
            .query_row("SELECT identity FROM binding WHERE id=1", [], |r| r.get(0))
            .map_err(db_error)?;
        let model_changed = prior != binding;
        if model_changed {
            if !allow_change {
                return Err("session belongs to a different host or model endpoint; set allowModelChange to continue it here".into());
            }
            rebind(&mut db, binding)?;
        }
        let carried_through = db
            .query_row("SELECT through FROM carried WHERE id=1", [], |r| r.get(0))
            .optional()
            .map_err(db_error)?
            .unwrap_or(0);
        // Sessions from before this column keep NULL for their saved calls.
        let recorded = db
            .prepare("SELECT 1 FROM pragma_table_info('operations') WHERE name='offered'")
            .and_then(|mut stmt| stmt.exists([]))
            .map_err(db_error)?;
        if !recorded {
            db.execute_batch("ALTER TABLE operations ADD COLUMN offered INTEGER")
                .map_err(db_error)?;
        }
        Ok(Self {
            db: Mutex::new(db),
            carried_through,
            model_changed,
            _lock: lock,
        })
    }

    pub(crate) fn transaction<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut db = self.db.lock().map_err(|_| "session writer unavailable")?;
        let tx = db.transaction().map_err(db_error)?;
        let value = f(&tx)?;
        tx.commit().map_err(db_error)?;
        Ok(value)
    }

    pub(crate) fn history(&self) -> Result<Vec<Record>> {
        self.transaction(|tx| {
            // Out-of-order results are durable immediately. Expose them only when
            // earlier slots are full so recovering a call cannot insert a row
            // before a message that a host has already read.
            let mut stmt = tx.prepare(
                "SELECT seq, body, metadata FROM messages WHERE active=1
                 AND NOT EXISTS (SELECT 1 FROM operations WHERE ordinal < messages.seq)
                 UNION ALL SELECT seq,body,metadata FROM summaries ORDER BY seq",
            )?;
            let mut rows = stmt.query([])?;
            let mut history = Vec::new();
            while let Some(r) = rows.next()? {
                history.push(Record {
                    seq: r.get(0)?,
                    message: serde_json::from_str(&r.get::<_, String>(1)?)?,
                    metadata: serde_json::from_str(&r.get::<_, String>(2)?)?,
                });
            }
            Ok(history)
        })
    }

    pub(crate) fn pending(&self) -> Result<Vec<Operation>> {
        self.transaction(|tx| {
            let mut stmt = tx.prepare(
                "SELECT operation_id, tool_call, tool, args, digest, safe, dispatched, offered FROM operations ORDER BY ordinal"
            )?;
            let mut rows = stmt.query([])?;
            let mut ops = Vec::new();
            while let Some(row) = rows.next()? {
                let op = Operation {
                    operation_id: row.get(0)?, tool_call_id: row.get(1)?, tool_name: row.get(2)?,
                    arguments: serde_json::from_str(&row.get::<_,String>(3)?)?,
                    arguments_sha256: row.get(4)?, replay_safe: row.get(5)?, dispatched: row.get(6)?,
                    offered: row.get(7)?,
                };
                if digest(&op.arguments) != op.arguments_sha256 {
                    return Err("operation argument digest mismatch".into());
                }
                ops.push(op);
            }
            Ok(ops)
        })
    }

    pub(crate) fn pending_call(
        &self,
        call_id: &str,
        name: &str,
        args: &Value,
    ) -> Result<Operation> {
        self.pending()?
            .into_iter()
            .find(|op| op.tool_call_id == call_id)
            .filter(|op| op.tool_name == name && op.arguments_sha256 == digest(args))
            .ok_or_else(|| "tool does not match the pending operation".into())
    }

    pub(crate) fn reserve_dispatch(&self, op: &Operation) -> Result<()> {
        self.transaction(|tx| Self::mark_dispatched(tx, op))
    }

    pub(crate) fn mark_dispatched(tx: &Transaction<'_>, op: &Operation) -> Result<()> {
        let changed = tx.execute(
            "UPDATE operations SET dispatched=1 WHERE operation_id=? AND tool=? AND digest=? AND dispatched=0",
            params![op.operation_id, op.tool_name, op.arguments_sha256],
        )?;
        if changed != 1 {
            return Err("operation is not authorized for dispatch".into());
        }
        Ok(())
    }

    pub(crate) fn authorize_replay(&self, op: &Operation) -> Result<()> {
        self.transaction(|tx| {
            let changed = tx.execute(
                "UPDATE operations SET dispatched=0 WHERE operation_id=? AND tool=? AND digest=?",
                params![op.operation_id, op.tool_name, op.arguments_sha256],
            )?;
            if changed != 1 {
                return Err("no matching pending operation".into());
            }
            Ok(())
        })
    }

    /// `replay_safe` answers for each tool the model was given, and `None` for
    /// any other name.
    pub(crate) fn append(
        &self,
        message: &AgentMessage,
        metadata: &Value,
        replay_safe: impl Fn(&str) -> Option<bool>,
        queued_id: Option<&str>,
    ) -> Result<()> {
        self.transaction(|tx| {
            if let Some(qid) = queued_id {
                if tx.execute("DELETE FROM queue WHERE id=?", [qid])? != 1 {
                    return Err("queued input already consumed".into());
                }
            }
            // An operation's ordinal is the place its result takes in the history.
            // Results are committed as they arrive and still read in model order.
            let mut seq: Option<i64> = None;
            let mut calls = vec![];
            match message {
                AgentMessage::Assistant(a) if !matches!(a.stop_reason, StopReason::Aborted|StopReason::Error|StopReason::Length) => {
                    if tx.prepare("SELECT 1 FROM operations LIMIT 1")?.exists([])? {
                        return Err("unresolved tool operation".into());
                    }
                    calls.extend(a.content.iter().filter_map(|block| match block {
                        Content::ToolCall(call) => Some(call),
                        _ => None,
                    }));
                }
                AgentMessage::ToolResult(r) => {
                    seq = tx.query_row("DELETE FROM operations WHERE tool_call=? AND tool=? RETURNING ordinal",
                        params![r.tool_call_id,r.tool_name], |row| row.get(0)).optional()?;
                    if seq.is_none() {
                        return Err("unexpected tool result".into());
                    }
                }
                _ => {}
            }
            tx.execute("INSERT INTO messages(seq,body,metadata) VALUES (?,?,?)",
                params![seq,serde_json::to_string(message)?,serde_json::to_string(metadata)?])?;
            for (ordinal, call) in (tx.last_insert_rowid() + 1..).zip(calls) {
                let safe = replay_safe(&call.name);
                tx.execute("INSERT INTO operations(ordinal, operation_id, tool_call, tool, args, digest, safe, offered) VALUES (?,?,?,?,?,?,?,?)",
                    params![ordinal,id(),call.id,call.name,serde_json::to_string(&call.arguments)?,digest(&call.arguments),safe.unwrap_or(false),safe.is_some()])?;
            }
            Ok(())
        })
    }

    /// A compaction can shorten the provider prefix by retiring old
    /// projections even when all stored messages still need to be visible.
    pub(crate) fn compact_constraint_projection(&self, floor: i64) -> Result<()> {
        self.transaction(|tx| {
            Self::check_compaction(tx)?;
            Self::retire_old_constraint_projections(tx, floor)
        })
    }

    fn check_compaction(tx: &Transaction<'_>) -> Result<()> {
        if tx.prepare("SELECT 1 FROM operations LIMIT 1")?.exists([])? {
            return Err("cannot compact unresolved operations".into());
        }
        Ok(())
    }

    fn retire_old_constraint_projections(tx: &Transaction<'_>, floor: i64) -> Result<()> {
        // The latest snapshot remains active. When compaction removes an
        // earlier cutoff row, this update carries its cutoff forward.
        let changed = tx.execute(
            "UPDATE messages SET metadata=json_set(metadata, ?, ?)
             WHERE active=1 AND seq=? AND json_type(metadata, ?)='object'",
            params![format!("$.{FLOOR}"), floor, floor, format!("$.{SNAPSHOT}")],
        )?;
        if changed != 1 {
            return Err("compaction lost the latest constraintSnapshot".into());
        }
        Ok(())
    }

    pub(crate) fn compact(
        &self,
        from: i64,
        through: i64,
        summary: &AgentMessage,
        metadata: &Value,
        constraint_floor: Option<i64>,
    ) -> Result<()> {
        self.transaction(|tx| {
            Self::check_compaction(tx)?;
            let changed = tx.execute(
                "UPDATE messages SET active=0 WHERE active=1 AND seq BETWEEN ? AND ?",
                [from, through],
            )?;
            tx.execute(
                "DELETE FROM summaries WHERE seq BETWEEN ? AND ?",
                [from, through],
            )?;
            if changed == 0 {
                return Err("no history to compact".into());
            }
            tx.execute(
                "INSERT INTO summaries(body,metadata,seq) VALUES (?,?,?)",
                params![
                    serde_json::to_string(summary)?,
                    serde_json::to_string(metadata)?,
                    through
                ],
            )?;
            if let Some(floor) = constraint_floor {
                Self::retire_old_constraint_projections(tx, floor)?;
            }
            Ok(())
        })
    }

    pub(crate) fn active_turn(&self) -> Result<Option<String>> {
        self.transaction(|tx| {
            Ok(tx.query_row("SELECT turn FROM turn_state WHERE id=1", [], |r| r.get(0))?)
        })
    }

    pub(crate) fn check_search_grant(
        &self,
        turn: &str,
        search: Option<&crate::search::SearchConfig>,
    ) -> Result<()> {
        let expected = search.map(|s| digest(&serde_json::json!(s)));
        self.transaction(|tx| {
            let stored: Option<String> = tx
                .query_row(
                    "SELECT digest FROM search_grants WHERE turn=?",
                    [turn],
                    |row| row.get(0),
                )
                .optional()?;
            if expected != stored {
                return Err("resume requires the original search grant and limit".into());
            }
            Ok(())
        })
    }

    // Commit the opening input with its turn before the controller receives
    // acceptance. A queued prompt can never disappear between these writes.
    // When `request_id` is supplied, duplicate retries with matching content
    // return the prior settled outcome (or fail closed if still unfinished),
    // and content mismatches always fail closed.
    pub(crate) fn admit_prompt(
        &self,
        turn: &str,
        content: crate::ai::UserContent,
        queued: Option<&str>,
        request_id: Option<&str>,
        config: &crate::config::Config,
        snapshot: Option<Snapshot>,
    ) -> Result<PromptAdmission> {
        let content_digest = if request_id.is_some() {
            let body = serde_json::to_value(&content)?;
            let digest_input = match &snapshot {
                Some(snapshot) => serde_json::json!({"content":body,"constraintSnapshot":snapshot}),
                None => body,
            };
            Some(digest(&digest_input))
        } else {
            None
        };
        let user = AgentMessage::User(crate::ai::UserMessage {
            role: crate::ai::types::UserRole,
            content,
            timestamp: crate::now_ms(),
        });
        self.transaction(|tx| {
            if let (Some(req_id), Some(expected_digest)) = (request_id, content_digest.as_deref()) {
                type Row = (String, String, Option<String>, Option<String>, Option<String>);
                let existing: Option<Row> = tx
                    .query_row(
                        "SELECT turn_id, digest, outcome, error, failure FROM prompt_requests WHERE request_id=?",
                        [req_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                    )
                    .optional()?;
                if let Some((turn_id, stored_digest, outcome, error, raw_failure)) = existing {
                    if stored_digest != expected_digest {
                        return Err("requestId already used with different prompt content".into());
                    }
                    let Some(outcome) = outcome else {
                        return Err(
                            "interrupted turn for requestId must be resolved or resumed via resume_pending"
                                .into(),
                        );
                    };
                    let failure = raw_failure
                        .as_deref()
                        .map(serde_json::from_str::<Value>)
                        .transpose()?;
                    return Ok(PromptAdmission::DuplicateSettled {
                        turn_id,
                        settled: PromptSettlement {
                            outcome,
                            error,
                            failure,
                        },
                    });
                }
            }
            let mut metadata = serde_json::json!({"turnId":turn});
            if let Some(snapshot) = snapshot {
                let prior: Option<i64> = tx
                    .query_row(
                        "SELECT json_extract(metadata, ?)
                         FROM messages WHERE json_type(metadata, ?) IS NOT NULL
                         ORDER BY seq DESC LIMIT 1",
                        params![format!("$.{SNAPSHOT}.revision"), format!("$.{SNAPSHOT}")],
                        |r| r.get(0),
                    )
                    .optional()?;
                if prior.is_some_and(|revision| snapshot.revision() <= revision) {
                    return Err("constraintSnapshot revision must advance".into());
                }
                metadata[SNAPSHOT] = serde_json::to_value(snapshot)?;
            }
            if tx.execute(
                "UPDATE turn_state SET turn=? WHERE id=1 AND turn IS NULL",
                [turn],
            )? != 1
            {
                return Err("interrupted turn must be resolved first".into());
            }
            if let Some(search) = &config.search {
                tx.execute(
                    "INSERT INTO search_grants(turn,digest,route) VALUES (?,?,?)",
                    params![
                        turn,
                        digest(&serde_json::json!(search)),
                        serde_json::to_string(&search.route(config))?
                    ],
                )?;
            }
            if let Some(qid) = queued {
                if tx.execute("DELETE FROM queue WHERE id=? AND kind='followUp'", [qid])? != 1 {
                    return Err("follow-up is no longer queued".into());
                }
            }
            tx.execute(
                "INSERT INTO messages(body,metadata) VALUES (?,?)",
                params![
                    serde_json::to_string(&user)?,
                    metadata.to_string()
                ],
            )?;
            if let (Some(req_id), Some(expected_digest)) = (request_id, content_digest.as_deref()) {
                tx.execute(
                    "INSERT INTO prompt_requests(request_id, turn_id, digest) VALUES (?,?,?)",
                    params![req_id, turn, expected_digest],
                )?;
            }
            Ok(PromptAdmission::Started)
        })
    }

    pub(crate) fn settle(
        &self,
        turn: &str,
        paused: bool,
        outcome: &str,
        error: Option<&str>,
        failure: Option<&Value>,
    ) -> Result<()> {
        let failure_json = failure.map(serde_json::to_string).transpose()?;
        self.transaction(|tx| {
            let has_ops = tx.prepare("SELECT 1 FROM operations LIMIT 1")?.exists([])?;
            let trailing_paused = tx
                .query_row(
                    "SELECT metadata FROM messages WHERE active=1 ORDER BY seq DESC LIMIT 1",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                .is_some_and(|meta| meta["paused"] == true);
            let keep_turn = has_ops || trailing_paused;
            tx.execute(
                "UPDATE turn_state SET paused=paused OR ?, turn=CASE WHEN ? THEN turn ELSE NULL END WHERE turn=?",
                params![paused, keep_turn, turn],
            )?;
            if !keep_turn {
                tx.execute(
                    "UPDATE prompt_requests SET outcome=?1, error=?2, failure=?3 WHERE turn_id=?4 AND outcome IS NULL",
                    params![outcome, error, failure_json, turn],
                )?;
            }
            Ok(())
        })
    }

    pub(crate) fn pause(&self, paused: bool) -> Result<()> {
        self.transaction(|tx| {
            tx.execute("UPDATE turn_state SET paused=?", [paused])?;
            Ok(())
        })
    }

    pub(crate) fn paused(&self) -> Result<bool> {
        self.transaction(|tx| Ok(tx.query_row("SELECT paused FROM turn_state", [], |r| r.get(0))?))
    }

    pub(crate) fn enqueue(&self, kind: &str, content: &crate::ai::UserContent) -> Result<String> {
        let body = serde_json::to_string(content)?;
        self.transaction(|tx| {
            let entry = id();
            tx.execute(
                "INSERT INTO queue(id,kind,body) VALUES(?,?,?)",
                params![entry, kind, body],
            )?;
            Ok(entry)
        })
    }

    pub(crate) fn next_queued(
        &self,
        kind: &str,
    ) -> Result<Option<(String, crate::ai::UserContent)>> {
        self.transaction(|tx| {
            let row: Option<(String, String)> = tx
                .query_row(
                    "SELECT id,body FROM queue WHERE kind=? ORDER BY seq LIMIT 1",
                    [kind],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            row.map(|(id, body)| Ok((id, serde_json::from_str(&body)?)))
                .transpose()
        })
    }

    pub(crate) fn cancel_queued(&self, entry: &str) -> Result<bool> {
        self.transaction(|tx| Ok(tx.execute("DELETE FROM queue WHERE id=?", [entry])? == 1))
    }

    pub(crate) fn discard_turn(
        &self,
        expected_turn: Option<&str>,
        build_result: impl Fn(&Operation, Option<&str>) -> (AgentMessage, Value),
    ) -> Result<DiscardedTurn> {
        self.transaction(|tx| {
            let active_turn: Option<String> =
                tx.query_row("SELECT turn FROM turn_state WHERE id=1", [], |r| r.get(0))?;
            if let (Some(expected), Some(active)) = (expected_turn, active_turn.as_deref()) {
                if expected != active {
                    return Err("turnId does not match interrupted turn".into());
                }
            }
            let mut stmt = tx.prepare(
                "SELECT ordinal, operation_id, tool_call, tool, args, digest, safe, dispatched, offered
                 FROM operations ORDER BY ordinal",
            )?;
            let mut rows = stmt.query([])?;
            let mut pending = Vec::new();
            while let Some(row) = rows.next()? {
                let ordinal: i64 = row.get(0)?;
                let op = Operation {
                    operation_id: row.get(1)?,
                    tool_call_id: row.get(2)?,
                    tool_name: row.get(3)?,
                    arguments: serde_json::from_str(&row.get::<_, String>(4)?)?,
                    arguments_sha256: row.get(5)?,
                    replay_safe: row.get(6)?,
                    dispatched: row.get(7)?,
                    offered: row.get(8)?,
                };
                if digest(&op.arguments) != op.arguments_sha256 {
                    return Err("operation argument digest mismatch".into());
                }
                pending.push((ordinal, op));
            }
            drop(rows);
            drop(stmt);

            if active_turn.is_none() && pending.is_empty() {
                return Ok(DiscardedTurn {
                    discarded: false,
                    turn_id: None,
                    operations: Vec::new(),
                    unapplied_steers: Vec::new(),
                });
            }

            let mut discarded_ops = Vec::with_capacity(pending.len());
            for (ordinal, op) in pending {
                tx.execute("DELETE FROM operations WHERE ordinal=?", [ordinal])?;
                let (message, metadata) = build_result(&op, active_turn.as_deref());
                tx.execute(
                    "INSERT INTO messages(seq,body,metadata) VALUES (?,?,?)",
                    params![
                        ordinal,
                        serde_json::to_string(&message)?,
                        serde_json::to_string(&metadata)?
                    ],
                )?;
                discarded_ops.push(DiscardedOperation {
                    operation_id: op.operation_id,
                    tool_call_id: op.tool_call_id,
                    tool_name: op.tool_name,
                    dispatched: op.dispatched,
                });
            }

            // Clear a trailing paused server-tool continuation marker so later
            // settle() calls cannot re-detect this discarded turn as unfinished.
            if let Some((seq, raw_meta)) = tx
                .query_row(
                    "SELECT seq, metadata FROM messages WHERE active=1 ORDER BY seq DESC LIMIT 1",
                    [],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?
            {
                if let Ok(mut meta) = serde_json::from_str::<Value>(&raw_meta) {
                    if meta["paused"] == true {
                        if let Some(obj) = meta.as_object_mut() {
                            obj.remove("paused");
                            obj.insert("discarded".into(), Value::Bool(true));
                        }
                        tx.execute(
                            "UPDATE messages SET metadata=? WHERE seq=?",
                            params![serde_json::to_string(&meta)?, seq],
                        )?;
                    }
                }
            }

            let mut steer_stmt =
                tx.prepare("SELECT id FROM queue WHERE kind='steer' ORDER BY seq")?;
            let mut steer_rows = steer_stmt.query([])?;
            let mut unapplied_steers = Vec::new();
            while let Some(row) = steer_rows.next()? {
                unapplied_steers.push(row.get::<_, String>(0)?);
            }
            drop(steer_rows);
            drop(steer_stmt);
            if !unapplied_steers.is_empty() {
                tx.execute("DELETE FROM queue WHERE kind='steer'", [])?;
            }

            if let Some(turn_id) = active_turn.as_deref() {
                tx.execute(
                    "UPDATE prompt_requests SET outcome='discarded', error=NULL, failure=NULL WHERE turn_id=? AND outcome IS NULL",
                    [turn_id],
                )?;
            }

            tx.execute("UPDATE turn_state SET turn=NULL WHERE id=1", [])?;

            Ok(DiscardedTurn {
                discarded: true,
                turn_id: active_turn,
                operations: discarded_ops,
                unapplied_steers,
            })
        })
    }
}
