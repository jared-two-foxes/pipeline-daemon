"""Exercise API admission, capture and resume with a local Git repo and fake Docker runner."""
import http.client
import json
import os
from pathlib import Path
import secrets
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
                conn.request("POST" if data else "GET", "/v1/jobs" + path,
                             json.dumps(data) if data else None,
                             {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
                response = conn.getresponse()
                assert response.status in (200, 202), response.status
                return json.load(response)
            finally:
                conn.close()

        job = call("", dict(repository="owner/repo", base="main", source="text", ticket="fixture"))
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
import json, os, sys
assert 'PIPELINE_TEXT_SOURCE_DIR' not in os.environ
assert sys.argv[-1] == 'invoke'
request = json.load(sys.stdin)
with open('requests', 'a') as output:
    print(json.dumps(request), file=output)
result = dict(version='1', dispatch_id=request['dispatch_id'], cleanup='pending',
              outcome=dict(reported=dict(type='needs_input', data='Which tenant?')))
with open('jobs/owner/repo/fixture/execution.json','w') as output:
    json.dump(result, output)
sys.exit(75)
""")
        runner.chmod(0o755)
        daemon_env = dict(env, PATH=f"{root}:{env['PATH']}", TICKET_WORKER_STATE=str(root / "jobs"),
                          PIPELINE_TEXT_SOURCE_DIR=str(root), IMPLEMENTATION_MODEL="test",
                          PIPELINE_PUBLISH="0")
        for attempt in range(2):
            subprocess.run([binaries / "pipeline-daemon", "run", "--once"],
                           env=daemon_env, cwd=root, check=True, timeout=15)
            status = call("/1")
            assert status["state"] == "awaiting_input", status
            assert "Private UTC fixtures" not in json.dumps(status)
            execution_id = status["execution"]["id"]
            record = json.loads(subprocess.check_output(
                [binaries / "pipeline-daemon", "execution", execution_id],
                env=daemon_env, cwd=root, timeout=15))
            assert record["status"]["state"] == "awaiting_input"
            assert len(record["attempts"]) == attempt + 1
            assert record["request"]["workspace_id"] == status["workspace_id"]
            assert record["attempts"][-1]["release"] == "released"
            assert not (work.parent / "fixture.lock").exists()
            assert "Private UTC fixtures" not in json.dumps(record)
            assert "Use one tenant" not in json.dumps(record)
            if attempt == 0:
                first_execution = execution_id
                document.unlink()
                call("/1/answer", dict(answer="Use one tenant"))
        assert execution_id == first_execution
        requests = [json.loads(line) for line in (root / "requests").read_text().splitlines()]
        assert len(requests) == 2 and requests[0]["dispatch_id"] != requests[1]["dispatch_id"]
        inputs = [r["workload"]["delivery_pipeline"]["input"] for r in requests]
        assert all(i["requirements"] == "Private UTC fixtures" for i in inputs)
        assert inputs[1]["decisions"]["pending"][0]["answer"] == "Use one tenant"
    finally:
        app.terminate()
        app.wait(timeout=5)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory))
