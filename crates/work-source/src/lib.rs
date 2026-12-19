//! Resolve a source reference on the host. Only the captured text crosses into execution.
use anyhow::{ensure, Context, Result};
use serde::Deserialize;
use std::{env, fs, io::Read, os::unix::fs::OpenOptionsExt, path::Path, time::Duration};
use work_source_protocol::{lookup, Requirements, Source, MAX_REQUIREMENTS_BYTES};

pub const SOURCE_ENV: &[&str] = &["LINEAR_API_KEY", "PIPELINE_TEXT_SOURCE_DIR"];

pub fn capture(source: &str, reference: &str) -> Result<Requirements> {
    let source = lookup(source)?;
    source.validate_reference(reference)?;
    match source {
        Source::Linear => capture_linear(reference),
        Source::Text => {
            let directory = env::var_os("PIPELINE_TEXT_SOURCE_DIR")
                .filter(|value| !value.is_empty())
                .context(
                    "Set PIPELINE_TEXT_SOURCE_DIR to the directory of requirement documents",
                )?;
            read_document(Path::new(&directory), reference)
        }
    }
}

fn capture_linear(reference: &str) -> Result<Requirements> {
    let key = env::var("LINEAR_API_KEY")
        .ok()
        .context("Set LINEAR_API_KEY for Linear capture")?;
    ensure!(
        !key.trim().is_empty(),
        "Set LINEAR_API_KEY for Linear capture"
    );
    fetch_issue("https://api.linear.app/graphql", key.trim(), reference)
}

fn fetch_issue(endpoint: &str, key: &str, reference: &str) -> Result<Requirements> {
    let body = serde_json::json!({
        "query": "query WorkSource($id: String!) { issue(id: $id) { identifier title description } }",
        "variables": {"id": reference}
    });
    let response = ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(20))
        .redirects(0)
        .build()
        .post(endpoint)
        .set("Authorization", key)
        .set("Content-Type", "application/json")
        .send_string(&body.to_string())
        .map_err(|_| {
            anyhow::anyhow!("Linear request failed. Check connectivity and issue access")
        })?;
    ensure!(response.status() == 200, "Unexpected Linear response");
    linear_issue(reference, response.into_reader())
}

fn linear_issue(reference: &str, reader: impl Read) -> Result<Requirements> {
    #[derive(Deserialize)]
    struct Issue {
        identifier: String,
        title: String,
        description: Option<String>,
    }
    #[derive(Deserialize)]
    struct Data {
        issue: Issue,
    }
    #[derive(Deserialize)]
    struct Response {
        data: Data,
        errors: Option<Vec<serde_json::Value>>,
    }
    // Bound the escaped wire representation separately from the normalized problem.
    const LIMIT: u64 = 512 * 1024;
    let mut bytes = Vec::new();
    reader
        .take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| anyhow::anyhow!("Reading Linear response failed"))?;
    ensure!(bytes.len() as u64 <= LIMIT, "Linear response too large");
    let response: Response = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow::anyhow!("Linear issue unavailable or malformed"))?;
    ensure!(
        response.errors.is_none_or(|e| e.is_empty()),
        "Linear returned errors"
    );
    let issue = response.data.issue;
    ensure!(
        issue.identifier == reference && !issue.title.trim().is_empty(),
        "Linear returned a different or untitled issue"
    );
    let description = issue.description.unwrap_or_default();
    Requirements::try_from(
        format!("{}\n\n{}", issue.title.trim(), description.trim())
            .trim()
            .to_owned(),
    )
    .map_err(anyhow::Error::msg)
}

fn read_document(directory: &Path, reference: &str) -> Result<Requirements> {
    Source::Text.validate_reference(reference)?;
    let path = directory.join(format!("{reference}.md"));
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .context("Cannot open requirements document")?;
    ensure!(
        file.metadata()?.is_file(),
        "Requirements document must be a regular file"
    );
    let mut bytes = Vec::new();
    // One byte past the limit detects an oversized document instead of truncating it.
    file.take(MAX_REQUIREMENTS_BYTES + 1)
        .read_to_end(&mut bytes)
        .context("Reading requirements document")?;
    ensure!(
        bytes.len() as u64 <= MAX_REQUIREMENTS_BYTES,
        "Requirements document is larger than 64 KiB"
    );
    let text = String::from_utf8(bytes).context("Requirements document must be UTF-8")?;
    Requirements::try_from(text.trim().to_owned()).map_err(anyhow::Error::msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn text_requirements_are_read_from_the_source_directory() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("cache-spec.md"), "Add a cache.\n").unwrap();
        assert_eq!(
            read_document(directory.path(), "cache-spec")
                .unwrap()
                .as_str(),
            "Add a cache."
        );
        assert!(read_document(directory.path(), "missing").is_err());
    }

    #[test]
    fn oversized_requirements_are_rejected_not_truncated() {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("big.md"), "x".repeat(64 * 1024 + 1)).unwrap();
        assert!(read_document(directory.path(), "big").is_err());
    }

    #[test]
    fn text_requirements_refuse_symlinks() {
        let directory = tempfile::tempdir().unwrap();
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), "secret").unwrap();
        std::os::unix::fs::symlink(outside.path(), directory.path().join("linked.md")).unwrap();
        assert!(read_document(directory.path(), "linked").is_err());
    }

    #[test]
    fn linear_normalizes_only_the_matching_issue_and_rejects_partial_results() {
        let mut reply = serde_json::json!({"data":{"issue":{"identifier":"SA-1","title":" Build fixtures ","description":" Choose UTC "}}});
        let parse = |value: &serde_json::Value| linear_issue("SA-1", value.to_string().as_bytes());
        assert_eq!(
            parse(&reply).unwrap().as_str(),
            "Build fixtures\n\nChoose UTC"
        );
        reply["data"]["issue"]["description"] = serde_json::Value::Null;
        assert_eq!(parse(&reply).unwrap().as_str(), "Build fixtures");
        reply["errors"] = serde_json::json!([{"message":"private error"}]);
        assert!(!format!("{:?}", parse(&reply).unwrap_err()).contains("private error"));
        reply["errors"] = serde_json::json!([]);
        reply["data"]["issue"]["identifier"] = serde_json::json!("SA-2");
        assert!(parse(&reply).is_err());
        assert!(linear_issue("SA-1", &b"{}"[..]).is_err());
        assert!(linear_issue("SA-1", &vec![0; 512 * 1024 + 1][..]).is_err());
    }
}

#[test]
fn fetches_linear_by_variable_and_keeps_the_key_out_of_the_problem() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        thread,
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/graphql", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut input = BufReader::new(&socket);
        let headers: Vec<String> = input
            .by_ref()
            .lines()
            .map(Result::unwrap)
            .take_while(|l| !l.is_empty())
            .collect();
        assert!(headers[0].starts_with("POST /graphql "));
        assert!(headers
            .iter()
            .any(|h| h.eq_ignore_ascii_case("Authorization: private-key")));
        let size = headers
            .iter()
            .find_map(|h| {
                h.to_lowercase()
                    .strip_prefix("content-length: ")
                    .map(|v| v.parse::<usize>().unwrap())
            })
            .unwrap();
        let mut body = vec![0; size];
        input.read_exact(&mut body).unwrap();
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(request["variables"]["id"], "SA-7");
        let reply =
            r#"{"data":{"issue":{"identifier":"SA-7","title":"Title","description":"Details"}}}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{reply}",
            reply.len()
        )
        .unwrap();
    });
    let captured = fetch_issue(&endpoint, "private-key", "SA-7").unwrap();
    server.join().unwrap();
    assert_eq!(captured.as_str(), "Title\n\nDetails");
}
