#![cfg(unix)]
use serde_json::json;
use std::{env, fs, os::unix::fs::PermissionsExt, process::Command};

#[test]
fn successful_execution_requires_unambiguous_discovery_when_publishing() {
    let open = json!({"number":7,"html_url":"url","state":"open","base":{"ref":"main"},
        "head":{"ref":"ticket-worker/fixture","sha":"abc","repo":{"full_name":"owner/repo"}}});
    let mut closed = open.clone();
    closed["state"] = json!("closed");
    let mut merged = closed.clone();
    merged["merged_at"] = json!("2026-01-01T00:00:00Z");
    for (publish, response, expected, number) in [
        ("1", json!([open]), "awaiting_review", Some(7)),
        ("1", json!([closed]), "done", Some(7)),
        ("1", json!([merged]), "done", Some(7)),
        ("1", json!([open, closed]), "blocked", None),
        ("1", json!([]), "blocked", None),
        ("1", json!(null), "blocked", None),
        ("0", json!([]), "done", None),
        ("0", json!([open]), "awaiting_review", Some(7)),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        fs::write(dir.join("fixture.md"), "Create a fixture").unwrap();
        for (name, script) in [
            (
                "worker",
                r#"#!/usr/bin/env python3
import json,sys,os
request=json.load(sys.stdin)
with open(os.environ["PIPELINE_EXECUTION_RESULT"],"w") as file:
    json.dump(dict(version="1", dispatch_id=request["dispatch_id"], cleanup="complete",
        outcome=dict(reported=dict(type="completed", data=dict(head="abc")))), file)
"#,
            ),
            (
                "gh",
                r#"#!/bin/sh
case "$*" in
  "api --paginate -X GET repos/owner/repo/pulls -f state=all -f head=owner:ticket-worker/fixture -f base=main") cat response ;;
  *) exit 1 ;;
esac
"#,
            ),
        ] {
            let path = dir.join(name);
            fs::write(&path, script).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::write(dir.join("response"), response.to_string()).unwrap();
        let run = |args: &[&str]| {
            let out = Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"))
                .args(args)
                .current_dir(dir)
                .env(
                    "PATH",
                    format!("{}:{}", dir.display(), env::var("PATH").unwrap()),
                )
                .env("PIPELINE_DAEMON_STATE", dir.join("queue"))
                .env("LINEAR_TICKET_WORKER", dir.join("worker"))
                .env("PIPELINE_TEXT_SOURCE_DIR", dir)
                .env("PIPELINE_PUBLISH", publish)
                .env_remove("PIPELINE_SLACK_WEBHOOK_URL")
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
            out.stdout
        };
        run(&["submit", "owner/repo", "main", "fixture", "--source", "text"]);
        run(&["run", "--once"]);
        let status: serde_json::Value = serde_json::from_slice(&run(&["status", "1"])).unwrap();
        assert_eq!(status[0]["state"], expected, "{status}");
        assert_eq!(status[0]["pull_number"], json!(number));
    }
}
