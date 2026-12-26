"""Use the real daemon with isolated Git, Docker and supervisor fixtures."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class Ticket(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.bin = self.root / "target/release"
        self.bin.mkdir(parents=True)
        shutil.copytree(ROOT / "integration", self.root / "integration")
        daemon = Path(os.getenv("TEST_DAEMON", ROOT / "target/debug/pipeline-daemon"))
        (self.bin / "pipeline-daemon").symlink_to(daemon.resolve())
        self.program("git", 'if [ "$1" = ls-remote ]; then echo "123 refs/heads/main"; else exec /usr/bin/git "$@"; fi')
        self.program("docker", """
if [ "$1" = image ]; then echo sha256:fixture; exit; fi
for arg do
  case "$arg" in type=bind,src=*)
    dir=${arg#type=bind,src=}
    printf ok > "${dir%,dst=/job}/probe"; exit;;
  esac
done
exit 1
""")
        self.program("linear-ticket-worker", """
id=$(python3 -c 'import sys,json; print(json.load(sys.stdin)["dispatch_id"])')
echo 'Delivery metrics {"schema":"delivery.metrics/v1","sessions":1}' >&2
echo 'Delivery metrics bogus' >&2
echo 'private log' >&2
printf 'pipeline-event {"version":"1","dispatch_id":"%s","producer":"worker","sequence":1,"observation":{"checkpoint":"design_prepared"}}\\n' "$id" >&2
printf '{"version":"1","dispatch_id":"%s","outcome":{"reported":{"type":"needs_input","data":"Which tenant?"}},"cleanup":"complete"}' "$id" > "$PIPELINE_EXECUTION_RESULT"
exit 75
""")
        (self.root / "fixture.md").write_text("Build a tenant")
        self.env = dict(PATH=f"{self.bin}:{os.environ['PATH']}", HOME=str(self.root),
                        PIPELINE_TEXT_SOURCE_DIR=str(self.root), PIPELINE_PUBLISH="1",
                        IMPLEMENTATION_MODEL="openai/test", REVIEW_MODEL="openai/test",
                        OPENAI_API_KEY="unused", INTEGRATION_MIN_FREE_MB="0")

    def program(self, name, body):
        path = self.bin / name
        path.write_text("#!/bin/sh\nset -eu\n" + body)
        path.chmod(0o700)

    def invoke(self, *extra):
        result = subprocess.run(["./integration/run-ticket.sh", "--repo", "owner/repo",
                                 "--ticket", "fixture", "--source", "text", "--config",
                                 "integration/configs/rust.yml", *extra],
                                cwd=self.root, env=self.env, capture_output=True, text=True)
        path = Path(result.stdout.strip())
        self.assertTrue(path.is_file(), result.stderr)
        self.assertEqual(path.parent.stat().st_mode & 0o077, 0)
        return result.returncode, path.parent, json.loads(path.read_text())

    def test_isolation_and_pause(self):
        code, first, report = self.invoke("--preflight-only")
        self.assertTrue(report["success"], report)
        self.assertEqual(code, 0)
        self.assertFalse((first / "queue").exists())
        code, run, report = self.invoke()
        self.assertNotEqual(first, run)
        self.assertEqual(code, 1, report)
        self.assertEqual(report["state"], "awaiting_input", (run / "daemon.log").read_text())
        self.assertEqual(report["metrics"], [{"schema": "delivery.metrics/v1", "sessions": 1}])
        self.assertEqual(report["attempt_history"][0]["last_checkpoint"], "design prepared")
        self.assertFalse(json.loads((run / "status.json").read_text())[0]["publish_requested"])
        self.assertNotIn("private log", json.dumps(report))
        self.assertIn("private log", (run / "daemon.log").read_text())

    def test_storage_and_mount_fail_before_submission(self):
        self.env["INTEGRATION_MIN_FREE_MB"] = "999999999999"
        code, _, report = self.invoke()
        self.assertEqual(code, 2)
        self.assertIn("MiB free", report["error"])
        self.env["INTEGRATION_MIN_FREE_MB"] = "0"
        self.program("docker", 'if [ "$1" = image ]; then echo sha256:test; else exit 1; fi')
        code, run, report = self.invoke()
        self.assertEqual(code, 2)
        self.assertIn("docker preflight", report["error"])
        self.assertFalse((run / "queue").exists())

    def test_missing_key_stops_before_submit(self):
        del self.env["OPENAI_API_KEY"]
        code, run, report = self.invoke()
        self.assertEqual(code, 2)
        self.assertIn("OPENAI_API_KEY", report["error"])
        self.assertFalse((run / "queue").exists())

    def test_verified_status_and_exit_code_required(self):
        (self.bin / "pipeline-daemon").unlink()
        self.program("pipeline-daemon", """
case "$1" in
  submit) echo 17;;
  run) exit "$RUN_CODE";;
  status) echo '[{"id":17,"state":"done"}]';;
esac
""")
        for value in (0, 1):
            self.env["RUN_CODE"] = str(value)
            code, _, report = self.invoke()
            self.assertEqual(code, value)
            self.assertEqual(report["success"], value == 0)


if __name__ == "__main__":
    unittest.main()
