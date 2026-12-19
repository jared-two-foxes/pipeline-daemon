//! A retained input can be acknowledged even when the workload later fails.
use crate::{DispatchId, Version};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};

pub const PREFIX: &str = "pipeline-input-receipt ";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: Version,
    dispatch_id: DispatchId,
    nonce: String,
    id: u64,
}

/// The caller owns the pending IDs and commits consumption to durable storage.
pub struct Receipts<'a> {
    pub dispatch_id: &'a DispatchId,
    pub nonce: &'a str,
}

impl Receipts<'_> {
    pub fn send(&self, id: u64, mut sink: impl Write) -> io::Result<()> {
        let receipt = Receipt {
            version: Version::V1,
            dispatch_id: self.dispatch_id.clone(),
            nonce: self.nonce.to_owned(),
            id,
        };
        // Separate the receipt from partial tool output in a single small write.
        let mut frame = format!("\n{PREFIX}").into_bytes();
        serde_json::to_writer(&mut frame, &receipt)?;
        frame.push(b'\n');
        sink.write_all(&frame)
    }

    pub fn verify(&self, line: &str, pending: &[u64]) -> Option<u64> {
        if self.nonce.is_empty() || line.len() > 512 {
            return None;
        }
        let receipt: Receipt = serde_json::from_str(line.strip_prefix(PREFIX)?).ok()?;
        (receipt.dispatch_id == *self.dispatch_id
            && receipt.nonce == self.nonce
            && pending.contains(&receipt.id))
        .then_some(receipt.id)
    }
}

#[test]
fn only_current_pending_inputs_are_accepted() {
    let id = "a".repeat(32).try_into().unwrap();
    let nonce = "b".repeat(32);
    let receipts = Receipts {
        dispatch_id: &id,
        nonce: &nonce,
    };
    let mut bytes = Vec::new();
    receipts.send(7, &mut bytes).unwrap();
    let frame = String::from_utf8(bytes).unwrap();
    let line = frame.trim();
    assert_eq!(receipts.verify(line, &[7, 8]), Some(7));
    assert_eq!(receipts.verify(line, &[8]), None);
    for bad in [
        line.replace(&"a".repeat(32), &"c".repeat(32)),
        line.replace(&nonce, "wrong"),
        line.replace("\"version\":\"1\"", "\"version\":\"2\""),
        line.replace("\"id\":7", "\"id\":7,\"extra\":1"),
        format!("{PREFIX}{{"),
        format!("{line}{}", " ".repeat(512)),
    ] {
        assert_eq!(receipts.verify(&bad, &[7]), None);
    }
}
