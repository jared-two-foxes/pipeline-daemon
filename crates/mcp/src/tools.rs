//! The tools the assistant can call, and how each maps to the daemon's REST API.

use crate::Config;
use anyhow::{bail, Context, Result};
use serde_json::{json, Map, Value};
use std::time::Duration;

/// Tool descriptions sent in `tools/list`.
pub fn definitions() -> Value {
    json!([
        tool("submit_job",
            "Queue a ticket for the daemon, which designs, implements, and opens a draft pull request. \
             Ask the user to confirm the repository, base, and reference first, then call again with confirm: true.",
            json!({
                "repository": string("GitHub repository as OWNER/REPO."),
                "base": string("Base branch the pull request targets."),
                "reference": string("Unit of work, such as a Linear ID (SA-123) or a text reference."),
                "source": { "type": "string", "enum": ["linear", "text"], "description": "Work source. Defaults to linear." },
                "confirm": { "type": "boolean", "description": "Set true only after the user agrees to these details." },
            }),
            &["repository", "base", "reference"]),
        tool("list_jobs",
            "List jobs, optionally only those in one state such as awaiting_input, awaiting_review, or blocked.",
            json!({ "state": string("Job state to filter by.") }),
            &[]),
        tool("get_job",
            "Show one job: its state, the question if it is awaiting input, its pull request, and its revision count.",
            json!({ "id": integer("Job ID.") }),
            &["id"]),
        tool("answer_job",
            "Answer the question a job is waiting on, which requeues the job.",
            json!({ "id": integer("Job ID."), "answer": string("The answer, as the user gave it.") }),
            &["id", "answer"]),
        tool("add_feedback",
            "Send feedback on a job's open pull request, which starts a revision run. \
             Ask the user to confirm the text first, then call again with confirm: true.",
            json!({
                "id": integer("Job ID."),
                "feedback": string("Feedback text, as the user wrote it."),
                "confirm": { "type": "boolean", "description": "Set true only after the user agrees to this text." },
            }),
            &["id", "feedback"]),
        tool("get_feedback",
            "Show feedback waiting for a job's next run, and the review items already handled.",
            json!({ "id": integer("Job ID.") }),
            &["id"]),
        tool("requeue_job",
            "Requeue a blocked job after it has been inspected. Other states are refused.",
            json!({ "id": integer("Job ID.") }),
            &["id"]),
        tool("list_events",
            "Read notification events after a cursor, oldest first. Keep the returned next value as the cursor for the next call.",
            json!({
                "after": integer("Return events with an ID after this one. Use 0 for the start."),
                "limit": integer("Most events to return, 1–500."),
            }),
            &[]),
    ])
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": { "type": "object", "properties": properties, "required": required },
    })
}

fn string(description: &str) -> Value {
    json!({ "type": "string", "description": description })
}

fn integer(description: &str) -> Value {
    json!({ "type": "integer", "description": description })
}

/// Runs a tool. The error text is returned to the assistant, so it must not contain secrets.
pub fn call(config: &Config, name: &str, arguments: &Value) -> Result<String> {
    match name {
        "submit_job" => {
            let mut body = Map::new();
            body.insert("repository".into(), text(arguments, "repository")?.into());
            body.insert("base".into(), text(arguments, "base")?.into());
            body.insert("ticket".into(), text(arguments, "reference")?.into());
            if let Some(source) = arguments.get("source").and_then(Value::as_str) {
                body.insert("source".into(), source.into());
            }
            if !confirmed(arguments) {
                return Ok(preview("Not submitted yet.", &Value::Object(body)));
            }
            post(config, "/v1/jobs", &Value::Object(body))
        }
        "list_jobs" => {
            let path = match arguments.get("state").and_then(Value::as_str) {
                Some(state) => {
                    if !state.bytes().all(|byte| byte.is_ascii_lowercase() || byte == b'_') {
                        bail!("state must be a job state name such as awaiting_input");
                    }
                    format!("/v1/jobs?state={state}")
                }
                None => "/v1/jobs".into(),
            };
            get(config, &path)
        }
        "get_job" => get(config, &format!("/v1/jobs/{}", id(arguments)?)),
        "answer_job" => {
            let body = json!({ "answer": text(arguments, "answer")? });
            post(config, &format!("/v1/jobs/{}/answer", id(arguments)?), &body)
        }
        "add_feedback" => {
            let feedback = text(arguments, "feedback")?;
            let path = format!("/v1/jobs/{}/feedback", id(arguments)?);
            if !confirmed(arguments) {
                return Ok(preview("Feedback not sent yet.", &json!({ "id": id(arguments)?, "feedback": feedback })));
            }
            post(config, &path, &json!({ "feedback": feedback }))
        }
        "get_feedback" => get(config, &format!("/v1/jobs/{}/feedback", id(arguments)?)),
        "requeue_job" => post(config, &format!("/v1/jobs/{}/requeue", id(arguments)?), &json!({})),
        "list_events" => {
            let after = arguments.get("after").and_then(Value::as_u64).unwrap_or(0);
            let limit = arguments.get("limit").and_then(Value::as_u64).unwrap_or(100);
            get(config, &format!("/v1/events?after={after}&limit={limit}"))
        }
        _ => bail!("Unknown tool {name}"),
    }
}

fn confirmed(arguments: &Value) -> bool {
    arguments.get("confirm").and_then(Value::as_bool).unwrap_or(false)
}

fn preview(heading: &str, details: &Value) -> String {
    format!(
        "{heading} Show these details to the user. Call again with confirm: true only after they agree.\n{}",
        serde_json::to_string_pretty(details).unwrap_or_default()
    )
}

fn text<'a>(arguments: &'a Value, key: &str) -> Result<&'a str> {
    arguments
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .with_context(|| format!("{key} is required"))
}

fn id(arguments: &Value) -> Result<u64> {
    arguments.get("id").and_then(Value::as_u64).context("id is required and must be a whole number")
}

fn get(config: &Config, path: &str) -> Result<String> {
    let response = agent()
        .get(&format!("{}{path}", config.base))
        .set("Authorization", &format!("Bearer {}", config.token))
        .call();
    read(response)
}

fn post(config: &Config, path: &str, body: &Value) -> Result<String> {
    let response = agent()
        .post(&format!("{}{path}", config.base))
        .set("Authorization", &format!("Bearer {}", config.token))
        .set("Content-Type", "application/json")
        .send_string(&body.to_string());
    read(response)
}

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new().timeout(Duration::from_secs(15)).build()
}

/// Returns the response body, or the API's error message for a refused request.
fn read(response: std::result::Result<ureq::Response, ureq::Error>) -> Result<String> {
    match response {
        Ok(response) => {
            let value: Value = serde_json::from_reader(response.into_reader()).context("Reading the API response")?;
            Ok(serde_json::to_string_pretty(&value)?)
        }
        Err(ureq::Error::Status(code, response)) => {
            let message = serde_json::from_reader::<_, Value>(response.into_reader())
                .ok()
                .and_then(|value| value["error"].as_str().map(str::to_owned))
                .unwrap_or_else(|| "request failed".into());
            bail!("The daemon refused the request ({code}): {message}")
        }
        Err(error) => Err(error).context("Could not reach the daemon"),
    }
}
