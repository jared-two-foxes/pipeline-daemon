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
        ("1", json!([open]), "done", Some(7)),
        ("1", json!([closed]), "done", Some(7)),
        ("1", json!([merged]), "done", Some(7)),
        ("1", json!([open, closed]), "blocked", None),
        ("1", json!([]), "blocked", None),
        ("1", json!(null), "blocked", None),
        ("0", json!([]), "done", None),
        ("0", json!([open]), "done", None),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        fs::write(dir.join("fixture.md"), "Create a fixture").unwrap();
        for (name, script) in [
            (
                "worker",
                r#"#!/usr/bin/env python3
import json,sys,os,hashlib,subprocess,pathlib
if sys.argv[1]=="export":
    workspace,base,evidence=json.load(sys.stdin)
    artifact=json.loads(pathlib.Path("retry-artifact").read_text())
    assert sys.argv[4]==artifact["dispatch_id"] and artifact["head"]==evidence["head"]
    print(json.dumps(artifact))
    sys.exit(0)
assert sys.argv[1:] == ["dispatch"]
assert not pathlib.Path("retry-artifact").exists()
pathlib.Path("before-handoff").write_bytes(pathlib.Path("queue/queue.json").read_bytes())
def git(*args):
    return subprocess.check_output(["git","-c","user.name=test","-c","user.email=test@example.org",*args]).decode().strip()
branch="ticket-worker/fixture"
git("init","-b",branch)
git("commit","--allow-empty","-m","base")
baseline=git("rev-parse","HEAD")
git("commit","--allow-empty","-m","change")
head=git("rev-parse","HEAD")
git("bundle","create","source.bundle","refs/heads/"+branch)
git("init","--bare","remote")
bundle=pathlib.Path("source.bundle").read_bytes()
def digest(data):
    return hashlib.sha256(data).hexdigest()

request=json.load(sys.stdin)
dispatch=request["dispatch_id"]
validation=dict(ticket="fixture",branch=branch,head=head,baseline=baseline,status="checked",
    evidence="fixture",checks=[dict(name="test",exitCode=0)])
manifest=json.dumps(dict(repository="owner/repo",base="main",dispatch_id=dispatch,created_at=1,
    validation=validation,bundle_sha256=digest(bundle))).encode()
artifact=dict(id=digest(manifest),dispatch_id=dispatch,head=head)
root=pathlib.Path("artifacts")/artifact["id"]
root.mkdir(parents=True)
(root/"manifest.json").write_bytes(manifest)
(root/"checked.bundle").write_bytes(bundle)
for name in ["response","open"]:
    path=pathlib.Path(name)
    path.write_text(path.read_text().replace("abc",head))
with open(os.environ["PIPELINE_EXECUTION_RESULT"],"w") as file:
    if pathlib.Path("fail-export").exists():
        pathlib.Path("retry-artifact").write_text(json.dumps(artifact))
        json.dump(dict(version="1",dispatch_id=dispatch,cleanup="complete",incident="export",
            outcome=dict(reported=dict(type="completed",data=validation))),file)
        sys.exit(1)
    json.dump(dict(version="1", dispatch_id=request["dispatch_id"], cleanup="complete",
        outcome=dict(reported=dict(type="completed", data=validation)),artifact=artifact), file)
"#,
            ),
            (
                "gh",
                r#"#!/bin/sh
case "$*" in
  "api --paginate -X GET repos/owner/repo/pulls -f state=all -f head=owner:ticket-worker/fixture -f base=main") cat response ;;
  "pr create "*) test -e allow || exit 1; cp open response ;;
  *) exit 1 ;;
esac
"#,
            ),
        ] {
            let path = dir.join(name);
            fs::write(&path, script).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::write(dir.join("open"), json!([open]).to_string()).unwrap();
        fs::write(dir.join("response"), response.to_string()).unwrap();
        let run = |args: &[&str]| {
            let out = Command::new(env!("CARGO_BIN_EXE_pipeline-daemon"))
                .args(args)
                .current_dir(dir)
                .env(
                    "PATH",
                    format!("{}:{}", dir.display(), env::var("PATH").unwrap()),
                )
                .env("TICKET_WORKER_STATE", dir)
                .env("GIT_CONFIG_COUNT", "1")
                .env(
                    "GIT_CONFIG_KEY_0",
                    format!("url.{}.insteadOf", dir.join("remote").display()),
                )
                .env("GIT_CONFIG_VALUE_0", "https://github.com/owner/repo.git")
                .env("GIT_ALLOW_PROTOCOL", "file")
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
        run(&[
            "submit",
            "owner/repo",
            "main",
            "fixture",
            "--source",
            "text",
        ]);
        let export_retry = publish == "0" && response == json!([open]);
        if export_retry {
            fs::write(dir.join("fail-export"), "").unwrap();
        }
        run(&["run", "--once"]);
        if export_retry {
            let queued: serde_json::Value = serde_json::from_slice(&run(&["status", "1"])).unwrap();
            assert_eq!(queued[0]["state"], "queued", "{queued}");
            let path = dir.join("queue/queue.json");
            let mut saved: serde_json::Value =
                serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            saved["jobs"][0]["retry_at"] = json!(0);
            fs::write(path, serde_json::to_vec(&saved).unwrap()).unwrap();
            run(&["run", "--once"]);
        }
        let status: serde_json::Value = serde_json::from_slice(&run(&["status", "1"])).unwrap();
        assert_eq!(status[0]["state"], expected, "{status}");
        assert_eq!(status[0]["pull_number"], json!(number));
        if publish == "1" && response == json!([open]) {
            assert_eq!(status[0]["monitoring"], true);
            run(&["feedback", "1", "fix it"]);
            let rows: serde_json::Value = serde_json::from_slice(&run(&["status"])).unwrap();
            assert_eq!(rows[0]["outputs"], status[0]["outputs"]);
            assert_eq!(rows[0]["state"], "done");
            assert_eq!(rows[1]["parent_job"], 1);
            assert_eq!(rows[1]["delivery_id"], rows[0]["delivery_id"]);
            assert_eq!(rows[1]["workspace_id"], rows[0]["workspace_id"]);
            assert_eq!(rows[1]["outputs"], json!([]));
        }
        let output = &status[0]["outputs"][0];
        assert_eq!(output["pending"], expected == "blocked");
        let id = output["execution_id"].as_str().unwrap();
        let inspect =
            || serde_json::from_slice::<serde_json::Value>(&run(&["execution", id])).unwrap();
        let record = inspect();
        assert_eq!(record["status"]["state"], "completed");
        assert_eq!(record["attempts"].as_array().unwrap().len(), 1);
        assert_eq!(record["status"]["artifact"], output["artifact"]);
        if publish == "0" && response == json!([]) {
            // Simulate losing the daemon after the service persisted completion but
            // before the queue committed the output. Only the execution record survives.
            fs::copy(dir.join("before-handoff"), dir.join("queue/queue.json")).unwrap();
            fs::remove_file(dir.join("worker")).unwrap();
            fs::remove_file(dir.join("fixture.md")).unwrap();
            run(&["run", "--once"]);
            let resumed: serde_json::Value =
                serde_json::from_slice(&run(&["status", "1"])).unwrap();
            assert_eq!(resumed[0]["state"], "done", "{resumed}");
            assert_eq!(resumed[0]["outputs"][0], *output);
            assert_eq!(inspect(), record);
        }
        if publish == "1" && response == json!([]) {
            let artifact = &output["artifact"];
            let head = artifact["head"].as_str().unwrap();
            let pushed =
                fs::read_to_string(dir.join("remote/refs/heads/ticket-worker/fixture")).unwrap();
            assert_eq!(pushed.trim(), head);
            for name in ["worker", "fixture.md", "source.bundle"] {
                fs::remove_file(dir.join(name)).unwrap();
            }
            fs::remove_dir_all(dir.join(".git")).unwrap();
            fs::write(dir.join("allow"), "").unwrap();
            let retry = || {
                run(&["requeue", "1"]);
                run(&["run", "--once"]);
                serde_json::from_slice::<serde_json::Value>(&run(&["status", "1"])).unwrap()
            };
            let bundle = dir
                .join("artifacts")
                .join(artifact["id"].as_str().unwrap())
                .join("checked.bundle");
            let original = fs::read(&bundle).unwrap();
            fs::write(&bundle, "corrupt").unwrap();
            assert_eq!(retry()[0]["state"], "blocked");
            assert_eq!(fs::read_to_string(dir.join("response")).unwrap(), "[]");
            fs::write(&bundle, original).unwrap();
            let resumed = retry();
            assert_eq!(resumed[0]["state"], "done", "{resumed}");
            let saved = &resumed[0]["outputs"][0];
            assert_eq!(saved["artifact"], *artifact);
            assert_eq!(saved["pending"], false);
            assert_eq!(saved["receipt"]["head"], head);
            assert_eq!(saved["receipt"]["number"], 7);
        }
    }
}
