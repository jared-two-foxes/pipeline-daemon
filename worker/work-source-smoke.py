"""Exercise API admission, capture and resume with a local Git repo and fake Docker runner."""
import http.client
import json
import os
from pathlib import Path
import secrets
import time
import subprocess
import tempfile


def exercise(root):
    binaries = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "debug"
    env = dict(PATH=os.environ["PATH"], HOME=str(root), PIPELINE_DAEMON_STATE=str(root / "queue"))
    token = secrets.token_hex(24)
    api_env = dict(env, PIPELINE_API_TOKEN=token, PIPELINE_API_BIND="127.0.0.1:0",
                   PIPELINE_API_TARGETS="owner/repo@main")
    app = subprocess.Popen([binaries / "pipeline-api"], cwd=root, env=api_env,
                           stderr=subprocess.PIPE, text=True)
    try:
        address = app.stderr.readline().strip().split()[-1]

        def call(path, data=None):
            conn = http.client.HTTPConnection(address, timeout=5)
            try:
                conn.request("POST" if data is not None else "GET", "/v1/jobs" + path,
                             json.dumps(data) if data else None,
                             {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
                response = conn.getresponse()
                assert response.status in (200, 202), response.status
                return json.load(response)
            finally:
                conn.close()

        job = call("", dict(repository="owner/repo", base="main", source="text", ticket="fixture", publish=False))
        assert job["state"] == "queued"
        document = root / "fixture.md"
        document.write_text("Private UTC fixtures")
        work = root / "jobs/owner/repo/fixture"
        repo = work / "repo"
        repo.mkdir(parents=True)
        subprocess.run(["git", "init", "-q", "-b", "ticket-worker/fixture"], cwd=repo, check=True)
        subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test@example.org",
                        "-c", "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "base"],
                       cwd=repo, check=True)
        baseline = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
        (work / "job.json").write_text(json.dumps(dict(
            workspace_id=call("/1")["workspace_id"], repository="owner/repo", base="main", branch="ticket-worker/fixture",
            ticket="fixture", baseline=baseline, requirements=document.read_text())))
        runner = root / "timeout"
        runner.write_text("""#!/usr/bin/env python3
import json, os, sys, subprocess
from pathlib import Path
assert 'PIPELINE_TEXT_SOURCE_DIR' not in os.environ
assert sys.argv[-1] == 'invoke'
request = json.load(sys.stdin)
with open('requests', 'a') as output:
    print(json.dumps(request), file=output)
work = Path("jobs/owner/repo/fixture")
repo = work / "repo"
edit = repo / "fixture.txt"
delivery = request["workload"]["delivery_pipeline"]
decisions = delivery["input"]["decisions"]
if not decisions["pending"]:
    edit.write_text("partial implementation")
    outcome = dict(type="needs_input", data="Which tenant?")
    code = 75
else:
    assert edit.read_text() == "partial implementation"
    edit.write_text(decisions["pending"][0]["answer"])
    def git(*args):
        return subprocess.check_output(["git", "-c", "user.name=test", "-c",
            "user.email=test@example.org", *args], cwd=repo, text=True).strip()
    git("add", "fixture.txt")
    git("commit", "-qm", "implement")
    git("bundle", "create", "../checked.bundle", "refs/heads/" + delivery["branch"])
    evidence = dict(ticket="fixture", branch=delivery["branch"], head=git("rev-parse", "HEAD"),
        baseline=delivery["baseline"], status="checked", evidence="fixture",
        checks=[dict(name="test", exitCode=0)])
    outcome = dict(type="completed", data=evidence)
    print("pipeline-input-receipt", json.dumps(dict(version="1", dispatch_id=request["dispatch_id"],
        nonce=decisions["nonce"], id=decisions["pending"][0]["id"])), file=sys.stderr)
    code = 0
result = dict(version='1', dispatch_id=request['dispatch_id'], cleanup='pending',
              outcome=dict(reported=outcome))
(work / "execution.json").write_text(json.dumps(result))
sys.exit(code)
""")
        runner.chmod(0o755)
        daemon_env = dict(env, PATH=f"{root}:{env['PATH']}", TICKET_WORKER_STATE=str(root / "jobs"),
                          PIPELINE_TEXT_SOURCE_DIR=str(root), IMPLEMENTATION_MODEL="test",
                          PIPELINE_PUBLISH="1")
        for attempt in range(2):
            subprocess.run([binaries / "pipeline-daemon", "run", "--once"],
                           env=daemon_env, cwd=root, check=True, timeout=15)
            status = call("/1")
            assert status["state"] == ("awaiting_input" if not attempt else "queued"), status
            assert "Private UTC fixtures" not in json.dumps(status)
            execution_id = status["execution"]["id"]
            record = json.loads(subprocess.check_output(
                [binaries / "pipeline-daemon", "execution", execution_id],
                env=daemon_env, cwd=root, timeout=15))
            assert record["status"]["state"] == ("awaiting_input" if not attempt else "export_pending"), record
            assert len(record["attempts"]) == attempt + 1
            assert record["request"]["workspace_id"] == status["workspace_id"]
            assert record["attempts"][-1]["release"] == "released"
            assert not (work.parent / "fixture.lock").exists()
            assert "Private UTC fixtures" not in json.dumps(record)
            assert "Use one tenant" not in json.dumps(record)
            if attempt == 0:
                first_execution = execution_id
                document.unlink()
                call("/1/answer", dict(decision_id=status["pending_input"], answer="Use one tenant"))
                # Fail only the storage step, after the checked bundle is produced.
                (root / "jobs/artifacts").touch()
        (root / "jobs/artifacts").unlink()
        runner.unlink()
        time.sleep(max(0, status["retry_at"] - time.time() + 0.05))
        subprocess.run([binaries / "pipeline-daemon", "run", "--once"],
                       env=daemon_env, cwd=root, check=True, timeout=15)
        final = call("/1")
        assert final["state"] == "done" and not final["pending_decision_ids"], final
        assert final["delivery_id"] == 1
        artifact = final["outputs"][0]["artifact"]
        assert artifact["dispatch_id"] == record["attempts"][-1]["dispatch_id"]
        work.rename(root / "retired-checkout")
        bundle = root / "jobs/artifacts" / artifact["id"] / "checked.bundle"
        subprocess.run(["git", "clone", "-q", "-b", "ticket-worker/fixture", str(bundle), "restored"],
                       cwd=root, check=True)
        assert (root / "restored/fixture.txt").read_text() == "Use one tenant"
        assert execution_id == first_execution
        requests = [json.loads(line) for line in (root / "requests").read_text().splitlines()]
        assert len(requests) == 2 and requests[0]["dispatch_id"] != requests[1]["dispatch_id"]
        inputs = [r["workload"]["delivery_pipeline"]["input"] for r in requests]
        assert all(i["requirements"] == "Private UTC fixtures" for i in inputs)
        assert inputs[1]["decisions"]["pending"][0]["answer"] == "Use one tenant"
        # Run the real supervisor and simulate the container engine's stop protocol.
        call("", dict(repository="owner/repo", base="main", source="text", ticket="cancel"))
        (root / "cancel.md").write_text("Cancel the fixture")
        active = root / "jobs/owner/repo/cancel"
        active.mkdir()
        (root / "retired-checkout/repo").rename(active / "repo")
        subprocess.run(["git", "branch", "-m", "ticket-worker/cancel"], cwd=active / "repo", check=True)
        (active / "job.json").write_text(json.dumps(dict(
            workspace_id=call("/2")["workspace_id"], repository="owner/repo", base="main",
            branch="ticket-worker/cancel", ticket="cancel", baseline=baseline,
            requirements="Cancel the fixture")))
        runner.write_text("""#!/usr/bin/env python3
import sys, pathlib, time
args=sys.argv
stopped=pathlib.Path("stopped")
if "rm" in args:
    assert args[-1]=="a"*64
    stopped.touch()
    sys.exit(0)
assert "--cidfile" in args
sys.stdin.read()
pathlib.Path(args[args.index("--cidfile")+1]).write_text("a"*64)
for _ in range(500):
    if stopped.exists(): sys.exit(137)
    time.sleep(.01)
sys.exit(2)
""")
        runner.chmod(0o755)
        with subprocess.Popen([binaries / "pipeline-daemon", "run", "--once"],
                              env=daemon_env, cwd=root) as daemon:
            for _ in range(500):
                if (active.parent / "cancel.lock/cid").is_file():
                    break
                assert daemon.poll() is None
                time.sleep(.01)
            assert call("/2/cancel", {})["cancel_requested"]
            assert daemon.wait(timeout=10) == 0
        assert (root / "stopped").is_file()
        assert not (active.parent / "cancel.lock").exists()
        assert call("/2")["state"] == "cancelled"
    finally:
        app.terminate()
        app.wait(timeout=5)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
