//! Synchronous local execution transport. Queue policy stays with the caller.
use execution_protocol::{event, receipt, ExecutionRequest, ExecutionResult, RESULT_ENV};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    io::{BufRead, BufReader, Write},
    os::unix::process::CommandExt,
    path::Path,
    process::{Command, Stdio},
    thread,
};

#[derive(Debug)]
pub enum DispatchError {
    NotStarted(String),
    Unconfirmed(String),
}
impl From<String> for DispatchError {
    fn from(reason: String) -> Self {
        Self::Unconfirmed(reason)
    }
}
impl From<&str> for DispatchError {
    fn from(reason: &str) -> Self {
        Self::Unconfirmed(reason.into())
    }
}

pub struct Supervisor<'a> {
    pub cancel: Option<&'a Path>,
    pub worker: &'a Path,
    pub remove_env: &'a [&'a str],
}

pub enum Message<'a, O> {
    Event(O),
    Diagnostic(&'a str),
}

pub struct Response<T> {
    pub report: ExecutionResult<T>,
    pub code: Option<i32>,
    pub acknowledged: bool,
}

impl Supervisor<'_> {
    /// Drain both output streams while writing stdin. Only stderr carries protocol
    /// frames. Return true from acknowledge only after durable consumption.
    pub fn dispatch<O: DeserializeOwned, T: DeserializeOwned>(
        &self,
        request: &ExecutionRequest<impl Serialize, impl Serialize>,
        nonce: &str,
        mut pending: Vec<u64>,
        stdout_hint: impl FnMut(&str) + Send,
        mut observe: impl FnMut(Message<'_, O>),
        mut acknowledge: impl FnMut(u64) -> bool,
    ) -> Result<Response<T>, DispatchError> {
        let bytes = request
            .encode()
            .map_err(|_| "Could not prepare execution request")?;
        let directory = tempfile::tempdir().map_err(|_| {
            DispatchError::NotStarted("Cannot allocate execution result directory".into())
        })?;
        let result_path = directory.path().join("result.json");
        let mut command = Command::new(self.worker);
        command.arg("dispatch").env_remove("PIPELINE_CANCEL_FILE");
        if let Some(marker) = self.cancel {
            command.env("PIPELINE_CANCEL_FILE", marker);
        }
        for name in self.remove_env {
            command.env_remove(name);
        }
        // Let the supervisor finish cleanup on daemon shutdown.
        let mut child = command
            .process_group(0)
            .env(RESULT_ENV, &result_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| DispatchError::NotStarted(format!("Starting worker: {error}")))?;
        let mut stdin = child.stdin.take().expect("piped request");
        let stderr = child.stderr.take().expect("piped stderr");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut events = event::EventReader::new(&request.dispatch_id);
        let receipts = receipt::Receipts {
            dispatch_id: &request.dispatch_id,
            nonce,
        };
        let status = thread::scope(|scope| {
            let sender = scope.spawn(move || stdin.write_all(&bytes));
            scope.spawn(move || forward(stdout, std::io::stdout(), stdout_hint));
            forward(stderr, std::io::stderr(), |line| {
                if line.starts_with(receipt::PREFIX) {
                    if let Some(id) = receipts.verify(line, &pending) {
                        if acknowledge(id) {
                            pending.retain(|value| *value != id);
                        }
                    }
                } else if line.starts_with(event::PREFIX) {
                    if let Some(event) = events.accept(line) {
                        observe(Message::Event(event));
                    }
                } else {
                    observe(Message::Diagnostic(line));
                }
            });
            let status = child.wait();
            if !matches!(sender.join(), Ok(Ok(()))) {
                return Err("Execution request pipe closed before dispatch finished".to_owned());
            }
            status.map_err(|error| format!("Waiting for worker: {error}"))
        })?;
        let report = ExecutionResult::read(&result_path)
            .map_err(|_| "Missing or invalid supervisor result")?;
        if report.dispatch_id.as_ref() != Some(&request.dispatch_id) {
            return Err("Mismatched execution result".into());
        }
        Ok(Response {
            report,
            code: status.code(),
            acknowledged: pending.is_empty(),
        })
    }
}

// Forward both pipes concurrently, including binary or oversized output.
// Bound inspection independently of the raw bytes forwarded.
fn forward(reader: impl std::io::Read, mut writer: impl Write, mut inspect: impl FnMut(&str)) {
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    const LIMIT: usize = 64 * 1024;
    loop {
        let bytes = match reader.fill_buf() {
            Ok([]) => break,
            Ok(bytes) => bytes,
            // Shutdown stops new dispatches but the current worker still needs its pipe.
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => break,
        };
        let _ = writer.write_all(bytes);
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            line.extend_from_slice(&part[..part.len().min(LIMIT - line.len())]);
            if part.ends_with(b"\n") {
                if line.len() < LIMIT {
                    inspect(String::from_utf8_lossy(&line).trim_end());
                }
                line.clear();
            }
        }
        let count = bytes.len();
        reader.consume(count);
    }
    if !line.is_empty() && line.len() < LIMIT {
        inspect(&String::from_utf8_lossy(&line));
    }
}

#[test]
fn forwarding_preserves_partial_input_requests_across_interrupts() {
    use std::io::{self, ErrorKind, Read};

    struct InterruptedReader(u8);
    impl Read for InterruptedReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0 += 1;
            match self.0 {
                1 => (&b"needs-in"[..]).read(buf),
                2 | 3 => Err(ErrorKind::Interrupted.into()),
                4 => (&b"put: \"Which tenant?\"\nfinished\n"[..]).read(buf),
                _ => Ok(0),
            }
        }
    }

    let mut output = Vec::new();
    let mut lines = Vec::new();
    forward(InterruptedReader(0), &mut output, |line| {
        lines.push(line.to_owned())
    });
    assert_eq!(output, b"needs-input: \"Which tenant?\"\nfinished\n");
    assert_eq!(lines, ["needs-input: \"Which tenant?\"", "finished"]);
}

#[test]
fn rejects_missing_and_stale_reports_even_after_successful_exit() {
    use execution_protocol::{ExecutionPolicy, Version, WorkspaceSpec};
    use std::{fs, os::unix::fs::PermissionsExt};
    let dir = tempfile::tempdir().unwrap();
    let worker = dir.path().join("worker");
    let client = Supervisor {
        cancel: None,
        worker: &worker,
        remove_env: &[],
    };
    let request = ExecutionRequest {
        version: Version::V1,
        dispatch_id: "a".repeat(32).try_into().unwrap(),
        workspace: WorkspaceSpec {
            id: None,
            repository: "owner/repo".into(),
            base: "main".into(),
        },
        policy: ExecutionPolicy {
            timeout_seconds: 60,
        },
        environment: (),
        workload: (),
    };
    for (script, reason) in [
        ("exit 0", "Missing or invalid supervisor result"),
        (
            r#"echo '{"version":"1","dispatch_id":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","outcome":"not_started","cleanup":"complete"}' > "$PIPELINE_EXECUTION_RESULT""#,
            "Mismatched execution result",
        ),
    ] {
        fs::write(&worker, format!("#!/bin/sh\ncat >/dev/null\n{script}\n")).unwrap();
        fs::set_permissions(&worker, fs::Permissions::from_mode(0o755)).unwrap();
        let result = client.dispatch::<(), ()>(&request, "", vec![], |_| {}, |_| {}, |_| false);
        assert!(matches!(result,Err(DispatchError::Unconfirmed(message)) if message==reason));
    }
}
