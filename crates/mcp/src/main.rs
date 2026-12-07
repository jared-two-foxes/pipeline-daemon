//! A Model Context Protocol server that exposes the pipeline daemon's REST API as tools.
//!
//! It speaks JSON-RPC over stdin and stdout, one message per line. Configure it with
//! `PIPELINE_API_URL` (https, or http to a loopback address) and `PIPELINE_API_TOKEN`.
//! `submit_job` and `add_feedback` only reach the API when the caller passes `confirm: true`,
//! so the assistant has to show the user the details first.

mod tools;

use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};

const PROTOCOL_VERSION: &str = "2025-06-18";

/// Connection settings for the daemon's REST API.
#[derive(Clone)]
pub struct Config {
    pub base: String,
    pub token: String,
}

impl Config {
    /// Checks the URL and token. Plain HTTP is allowed only for loopback addresses, so the
    /// bearer token is never sent in the clear to another host.
    pub fn parse(url: Option<String>, token: Option<String>) -> Result<Self> {
        let url = url.context("Set PIPELINE_API_URL to the daemon's API base URL")?;
        let token = token.context("Set PIPELINE_API_TOKEN to the daemon's API token")?;
        ensure_token(&token)?;
        let base = url.trim_end_matches('/').to_owned();
        if let Some(rest) = base.strip_prefix("https://") {
            ensure!(!rest.is_empty(), "PIPELINE_API_URL has no host");
        } else if let Some(rest) = base.strip_prefix("http://") {
            let host = if let Some(bracketed) = rest.strip_prefix('[') {
                bracketed.split(']').next().unwrap_or_default()
            } else {
                rest.split(['/', ':']).next().unwrap_or_default()
            };
            if !matches!(host, "127.0.0.1" | "localhost" | "::1") {
                bail!("Plain http is allowed only for loopback addresses; use https for remote hosts");
            }
        } else {
            bail!("PIPELINE_API_URL must start with https:// or http://");
        }
        Ok(Self { base, token })
    }
}

fn ensure_token(token: &str) -> Result<()> {
    if !(32..=256).contains(&token.len()) {
        bail!("PIPELINE_API_TOKEN must be 32–256 characters");
    }
    Ok(())
}


fn main() -> Result<()> {
    let config = Config::parse(
        std::env::var("PIPELINE_API_URL").ok(),
        std::env::var("PIPELINE_API_TOKEN").ok(),
    )?;
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    for line in stdin.lock().lines() {
        let line = line.context("Reading MCP input")?;
        if line.trim().is_empty() {
            continue;
        }
        if let Some(response) = handle(&config, &line) {
            writeln!(stdout, "{response}").context("Writing MCP output")?;
            stdout.flush()?;
        }
    }
    Ok(())
}

/// Handles one JSON-RPC message. Notifications, which have no `id`, get no response.
pub fn handle(config: &Config, line: &str) -> Option<Value> {
    let request: Value = match serde_json::from_str(line) {
        Ok(request) => request,
        Err(_) => return Some(error_response(Value::Null, -32700, "Parse error")),
    };
    let id = request.get("id")?.clone();
    let params = request.get("params").cloned().unwrap_or(Value::Null);
    let result = match request["method"].as_str().unwrap_or_default() {
        "initialize" => json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "pipeline-mcp", "version": env!("CARGO_PKG_VERSION") },
            "instructions": "Operate the ticket pipeline daemon. submit_job and add_feedback need confirm: true, and only after the user agrees to the details.",
        }),
        "ping" => json!({}),
        "tools/list" => json!({ "tools": tools::definitions() }),
        "tools/call" => {
            let name = params["name"].as_str().unwrap_or_default();
            let arguments = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            let (text, is_error) = match tools::call(config, name, &arguments) {
                Ok(text) => (text, false),
                Err(error) => (format!("{error:#}"), true),
            };
            json!({ "content": [{ "type": "text", "text": text }], "isError": is_error })
        }
        _ => return Some(error_response(id, -32601, "Method not found")),
    };
    Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        // A closed loopback port: any accidental HTTP call fails instead of reaching a daemon.
        Config { base: "http://127.0.0.1:9".into(), token: "t".repeat(40) }
    }

    #[test]
    fn initialize_advertises_tools() {
        let reply = handle(&config(), r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#).unwrap();
        assert_eq!(reply["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert!(reply["result"]["capabilities"]["tools"].is_object());
    }

    #[test]
    fn notifications_get_no_reply() {
        assert!(handle(&config(), r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#).is_none());
    }

    #[test]
    fn tools_list_names_every_tool() {
        let reply = handle(&config(), r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#).unwrap();
        let names: Vec<&str> = reply["result"]["tools"].as_array().unwrap()
            .iter().map(|tool| tool["name"].as_str().unwrap()).collect();
        for expected in ["submit_job", "list_jobs", "get_job", "answer_job", "add_feedback",
            "get_feedback", "requeue_job", "list_events"] {
            assert!(names.contains(&expected), "missing {expected}");
        }
    }

    #[test]
    fn submit_without_confirmation_does_not_call_the_api() {
        let arguments = json!({ "repository": "owner/repo", "base": "main", "reference": "SA-1" });
        let params = json!({ "name": "submit_job", "arguments": arguments });
        let line = json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": params });
        let reply = handle(&config(), &line.to_string()).unwrap();
        assert_eq!(reply["result"]["isError"], false);
        assert!(reply["result"]["content"][0]["text"].as_str().unwrap().contains("Not submitted"));
    }

    #[test]
    fn unknown_tools_are_reported_as_errors() {
        let params = json!({ "name": "nope", "arguments": {} });
        let line = json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": params });
        let reply = handle(&config(), &line.to_string()).unwrap();
        assert_eq!(reply["result"]["isError"], true);
    }

    #[test]
    fn plain_http_is_limited_to_loopback() {
        let token = Some("t".repeat(40));
        assert!(Config::parse(Some("http://127.0.0.1:8787".into()), token.clone()).is_ok());
        assert!(Config::parse(Some("http://localhost:8787/".into()), token.clone()).is_ok());
        assert!(Config::parse(Some("http://example.com".into()), token.clone()).is_err());
        assert!(Config::parse(Some("https://pipeline.example.com".into()), token.clone()).is_ok());
        assert!(Config::parse(Some("ftp://x".into()), token).is_err());
    }

    #[test]
    fn short_tokens_are_refused() {
        assert!(Config::parse(Some("https://x.example".into()), Some("short".into())).is_err());
    }
}
