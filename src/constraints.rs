// SPDX-License-Identifier: Apache-2.0
//! Structured constraints are supplied by the host and committed with the opening prompt.
use crate::{
    ai::{Content, UserContent},
    Result,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub(crate) const SNAPSHOT: &str = "constraintSnapshot";
pub(crate) const FLOOR: &str = "constraintProjectionFrom";
const MAX_REVISION: i64 = (1 << 53) - 1;
const MAX_ENTRIES: usize = 32;
const MAX_ENCODED_BYTES: usize = 4096;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    revision: i64,
    entries: Vec<Entry>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    value: String,
}

impl Snapshot {
    pub(crate) fn parse(value: &serde_json::Value) -> Result<Self> {
        let mut snapshot: Self =
            serde_json::from_value(value.clone()).map_err(|_| "invalid constraintSnapshot")?;
        if !(1..=MAX_REVISION).contains(&snapshot.revision) {
            return Err("constraintSnapshot revision must be a positive safe integer".into());
        }
        if snapshot.entries.len() > MAX_ENTRIES {
            return Err("constraintSnapshot has more than 32 entries".into());
        }
        let mut keys = BTreeSet::new();
        for entry in &snapshot.entries {
            if entry.key.is_empty()
                || entry.key.len() > 64
                || !entry
                    .key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
                || entry.value.trim().is_empty()
            {
                return Err("invalid constraintSnapshot entry".into());
            }
            if !keys.insert(&entry.key) {
                return Err("duplicate constraintSnapshot key".into());
            }
        }
        if serde_json::to_vec(&snapshot)?.len() > MAX_ENCODED_BYTES {
            return Err("constraintSnapshot exceeds 4096 encoded bytes".into());
        }
        snapshot
            .entries
            .sort_unstable_by(|left, right| left.key.cmp(&right.key));
        Ok(snapshot)
    }

    pub(crate) fn revision(&self) -> i64 {
        self.revision
    }

    pub(crate) fn project(&self, content: &mut UserContent) -> Result<()> {
        let snapshot = format!(
            "[Host constraint snapshot. This complete revision supersedes all earlier snapshots. An empty list clears them.]\n{}",
            serde_json::to_string(self)?,
        );
        match content {
            UserContent::Text(text) => {
                text.push_str("\n\n");
                text.push_str(&snapshot);
            }
            UserContent::Blocks(blocks) => blocks.push(Content::text(snapshot)),
        }
        Ok(())
    }
}
