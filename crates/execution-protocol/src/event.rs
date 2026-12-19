//! Best-effort observations on the existing stderr stream. Never a verdict.
use crate::{DispatchId, Version};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{cell::Cell, io::Write, num::NonZeroU64};

pub const PREFIX: &str = "pipeline-event ";
const MAX_FRAME: usize = 2048;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Producer {
    Supervisor,
    Worker,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionEvent<T> {
    pub version: Version,
    pub dispatch_id: DispatchId,
    pub producer: Producer,
    pub sequence: NonZeroU64,
    pub observation: T,
}

/// One writer per process and dispatch. A dropped frame can leave a gap.
pub struct EventWriter {
    dispatch_id: DispatchId,
    producer: Producer,
    sequence: Cell<u64>,
}

impl EventWriter {
    pub fn new(dispatch_id: DispatchId, producer: Producer) -> Self {
        Self {
            dispatch_id,
            producer,
            sequence: Cell::new(0),
        }
    }

    pub fn emit(&self, observation: impl Serialize, mut sink: impl Write) {
        let Some(next) = self.sequence.get().checked_add(1) else {
            return;
        };
        self.sequence.set(next);
        let event = ExecutionEvent {
            version: Version::V1,
            dispatch_id: self.dispatch_id.clone(),
            producer: self.producer,
            sequence: NonZeroU64::new(next).unwrap(),
            observation,
        };
        // Terminate any partial subprocess line before the frame.
        let mut frame = format!("\n{PREFIX}").into_bytes();
        if serde_json::to_writer(&mut frame, &event).is_ok() && frame.len() < MAX_FRAME {
            frame.push(b'\n');
            let _ = sink.write_all(&frame);
        }
    }
}

/// Independent sequence spaces let a supervisor continue after the worker exits.
pub struct EventReader<'a> {
    dispatch_id: &'a DispatchId,
    supervisor: u64,
    worker: u64,
}

impl<'a> EventReader<'a> {
    pub fn new(dispatch_id: &'a DispatchId) -> Self {
        Self {
            dispatch_id,
            supervisor: 0,
            worker: 0,
        }
    }

    pub fn accept<T: DeserializeOwned>(&mut self, line: &str) -> Option<T> {
        if line.len() > MAX_FRAME {
            return None;
        }
        let event: ExecutionEvent<T> = serde_json::from_str(line.strip_prefix(PREFIX)?).ok()?;
        let last = match event.producer {
            Producer::Supervisor => &mut self.supervisor,
            Producer::Worker => &mut self.worker,
        };
        if &event.dispatch_id != self.dispatch_id || event.sequence.get() <= *last {
            return None;
        }
        *last = event.sequence.get();
        Some(event.observation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(writer: &EventWriter, n: u32) -> String {
        let mut bytes = Vec::new();
        writer.emit(n, &mut bytes);
        String::from_utf8(bytes).unwrap().trim().to_string()
    }

    #[test]
    fn rejects_stale_frames_without_blocking_other_producers_or_later_frames() {
        let id: DispatchId = "a".repeat(32).try_into().unwrap();
        let mut reader = EventReader::new(&id);
        let worker = EventWriter::new(id.clone(), Producer::Worker);
        let supervisor = EventWriter::new(id.clone(), Producer::Supervisor);
        let first = frame(&worker, 1);
        let second = frame(&worker, 2);
        for bad in [
            first.replace(&"a".repeat(32), &"b".repeat(32)),
            first.replace("\"version\":\"1\"", "\"version\":\"2\""),
            first.replace("\"sequence\":1", "\"sequence\":0"),
            format!("{first}{}", " ".repeat(MAX_FRAME)),
            format!("{PREFIX}{{"),
        ] {
            assert_eq!(reader.accept::<u32>(&bad), None);
        }
        assert_eq!(reader.accept::<u32>(&second), Some(2));
        assert_eq!(reader.accept::<u32>(&first), None);
        assert_eq!(reader.accept::<u32>(&second), None);
        assert_eq!(reader.accept::<u32>(&frame(&supervisor, 3)), Some(3));
        assert_eq!(reader.accept::<u32>(&frame(&worker, 4)), Some(4));
    }
}
