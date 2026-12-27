// SPDX-License-Identifier: Apache-2.0

use crate::agent::events::ToolLoopPattern;
use crate::ai::{ToolCall, ToolResultMessage};
use sha2::{Digest, Sha256};

const THRESHOLD: u8 = 20;
type Fingerprint = [u8; 32];

/// Only the last two fingerprints can participate in an uninterrupted repeat
/// or an A/B cycle. Both streaks use constant memory regardless of run length.
#[derive(Default)]
pub(super) struct RepeatMonitor {
    last: Option<Fingerprint>,
    penultimate: Option<Fingerprint>,
    repeated: u8,
    alternating: u8,
}

impl RepeatMonitor {
    pub(super) fn observe(
        &mut self,
        call: &ToolCall,
        result: &ToolResultMessage,
    ) -> Option<(ToolLoopPattern, u8)> {
        let mut arguments = call.arguments.clone();
        arguments.sort_all_objects();
        let mut writer = DigestWriter(Sha256::new());
        let receipt = (&call.name, arguments, result.is_error, &result.content);
        serde_json::to_writer(&mut writer, &receipt).ok()?;
        let key = Some(writer.0.finalize().into());

        let (repeated, alternating) = if self.last == key {
            (self.repeated.saturating_add(1), 1)
        } else if self.penultimate == key {
            (1, self.alternating.saturating_add(1))
        } else {
            (1, 1 + u8::from(self.last.is_some()))
        };
        self.penultimate = self.last;
        self.last = key;
        self.repeated = repeated;
        self.alternating = alternating;

        match (repeated, alternating) {
            (THRESHOLD, _) => Some((ToolLoopPattern::Repeated, THRESHOLD)),
            (_, THRESHOLD) => Some((ToolLoopPattern::Alternating, THRESHOLD)),
            _ => None,
        }
    }
}

// Hash large content blocks without a second result-sized serialization buffer.
struct DigestWriter(Sha256);

impl std::io::Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
