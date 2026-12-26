"""Run inside the worker image with its actual Scaffold and evidence adapter."""

import hashlib
import json
from pathlib import Path
import subprocess
import tempfile


CONTEXT = "  Worker smoke: café 雪\nExact context with trailing whitespace. \n"
DESIGN_REF = "sha256:" + hashlib.sha256(CONTEXT.encode("utf-8")).hexdigest()


def git(repo, *args):
    return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()


def fixture(repo, feature, context=CONTEXT, reference="sha256:context"):
    git(repo, "init", "-q", "-b", "worker-smoke")
    git(repo, "-c", "user.name=Smoke", "-c", "user.email=smoke@example.test",
        "commit", "--allow-empty", "-qm", "Baseline")
    return json.dumps({
        "id": feature,
        "title": "Smoke test",
        "objective": "Exercise the worker image's Scaffold initialization",
        "context": context,
        "requirements": [{"id": feature + ".AC1", "text": "Retain the exact context"}],
        "design_ref": reference,
        "branch": "worker-smoke",
        "baseline": git(repo, "rev-parse", "HEAD"),
    }).encode("utf-8")


def assert_summary(repo, feature, reference):
    data = json.loads(subprocess.check_output(
        ["scaffold", "feature", "summary", "--feature=" + feature], cwd=repo,
    ))
    assert data["summary"]["id"] == feature
    assert data["summary"]["design_ref"] == reference
    assert data["summary"]["phase"] == "design"


def verify(repo, feature):
    assert_summary(repo, feature, DESIGN_REF)
    stored = json.loads(subprocess.check_output(
        ["scaffold", "list", "--feature", feature], cwd=repo,
    ))["feature"]
    assert stored["design_ref"] == DESIGN_REF
    assert stored["context"] == CONTEXT
    state = json.loads(subprocess.check_output(
        ["node", "/opt/delivery/verification.mjs", "step", feature, "worker-smoke", git(repo, "rev-parse", "HEAD")], cwd=repo,
    ))
    assert state["stage"] == "prepare" and state["skill"] == "init-feature"


with tempfile.TemporaryDirectory() as root:
    repo = Path(root)
    raw = fixture(repo, "SMOKE-1")
    subprocess.run(
        ["scaffold", "feature", "init", "--feature", "SMOKE-1", "--input", "-"],
        cwd=repo, input=raw, stdout=subprocess.DEVNULL, check=True,
    )
    verify(repo, "SMOKE-1")
    result = subprocess.run(
        ["node", "/opt/delivery/verification.mjs", "run", "SMOKE-1", "worker-smoke",
         git(repo, "rev-parse", "HEAD"), "unused"], cwd=repo, input=b"", capture_output=True,
    )
    assert result.returncode != 0, result.stdout
    reports = [json.loads(line.removeprefix(b"Delivery metrics ")) for line in result.stderr.splitlines()
               if line.startswith(b"Delivery metrics ")]
    assert len(reports) == 1 and reports[0]["schema"] == "delivery.metrics/v1", result.stderr
    assert reports[0]["result"] == "handoff" and reports[0]["sessions"] == 0
    assert reports[0]["processes"]["scaffold"] > 0
    assert b'"kind":"handoff"' in result.stderr and b'"kind":"prepare-design"' in result.stderr, result.stderr

with tempfile.TemporaryDirectory() as root:
    repo = Path(root)
    raw = fixture(repo, "SMOKE-2")
    path = repo / "init request.json"
    path.write_bytes(raw)
    subprocess.run(
        ["scaffold", "init", "--feature=SMOKE-2", "--input=" + str(path)],
        cwd=repo, stdout=subprocess.DEVNULL, check=True,
    )
    assert path.read_bytes() == raw
    verify(repo, "SMOKE-2")

with tempfile.TemporaryDirectory() as root:
    repo = Path(root)
    raw = fixture(repo, "SMOKE-3", reference=DESIGN_REF)
    subprocess.run(
        ["scaffold", "init", "--feature=SMOKE-3", "--input", "-"],
        cwd=repo, input=raw, stdout=subprocess.DEVNULL, check=True,
    )
    verify(repo, "SMOKE-3")

with tempfile.TemporaryDirectory() as root:
    repo = Path(root)
    explicit = "sha256:" + "f" * 64
    raw = fixture(repo, "SMOKE-4", reference=explicit)
    subprocess.run(
        ["scaffold", "init", "--feature=SMOKE-4", "--input", "-"],
        cwd=repo, input=raw, stdout=subprocess.DEVNULL, check=True,
    )
    assert_summary(repo, "SMOKE-4", explicit)
    result = subprocess.run(
        ["node", "/opt/delivery/verification.mjs", "step", "SMOKE-4", "worker-smoke", git(repo, "rev-parse", "HEAD")],
        cwd=repo, capture_output=True,
    )
    assert result.returncode != 0
    assert b"Approved design digest mismatch" in result.stderr

for context, malformed in [(" \n", False), ("private input\0", False), ("", True)]:
    with tempfile.TemporaryDirectory() as root:
        repo = Path(root)
        raw = fixture(repo, "SMOKE-5", context=context)
        if malformed:
            raw = b'{"context": "private input'
        result = subprocess.run(
            ["scaffold", "init", "--feature=SMOKE-5", "--input", "-"],
            cwd=repo, input=raw, capture_output=True,
        )
        assert result.returncode == 1
        expected = (
            b"Could not read Scaffold init input as UTF-8 JSON" if malformed
            else b"requires a nonempty Scaffold design context"
        )
        assert expected in result.stderr
        assert b"private input" not in result.stderr
        assert not (repo / ".scaffold").exists()

print("Worker Scaffold initialization smoke: 7 cases passed")
