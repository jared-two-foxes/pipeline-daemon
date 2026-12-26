"""Run one isolated, implementation-only ticket through the public daemon CLI."""
import argparse
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/release"
PROVIDERS = {
    "anthropic": ("ANTHROPIC_API_KEY", "api.anthropic.com"),
    "openai": ("OPENAI_API_KEY", "api.openai.com"),
    "opencode": ("OPENCODE_API_KEY", "opencode.ai"),
}


def storage(path):
    minimum = int(os.getenv("INTEGRATION_MIN_FREE_MB", "2048"))
    free = shutil.disk_usage(path).free // 2**20
    if free < minimum:
        raise ValueError(f"Only {free} MiB free at {path}, need {minimum} MiB")


def models(env):
    hosts = set()
    for name in ("IMPLEMENTATION_MODEL", "REVIEW_MODEL"):
        provider, _, model = env.get(name, "").partition("/")
        if provider not in PROVIDERS or not model.strip():
            raise ValueError(f"Set {name} to a supported provider/model")
        key, host = PROVIDERS[provider]
        if not env.get(key, "").strip():
            raise ValueError(f"Missing {key}")
        hosts.add(host)
    return sorted(hosts)


def preflight(args, run, env, log):
    storage(run)
    for name in ("pipeline-daemon", "linear-ticket-worker"):
        if not os.access(BIN / name, os.X_OK):
            raise ValueError(f"Missing {name}. Run integration/setup.sh")
    if not args.config.is_file():
        raise ValueError("Missing worker config")
    hosts = models(env)
    if args.source == "linear":
        if not env.get("LINEAR_API_KEY"):
            raise ValueError("Missing LINEAR_API_KEY")
        linear = subprocess.run(["curl", "-sS", "--max-time", "15", "-o", os.devnull, "-w", "%{http_code}",
                        "https://api.linear.app/graphql"], check=True, stderr=log,
                                 text=True, stdout=subprocess.PIPE)
        if linear.stdout not in ("200", "400", "405"):
            raise ValueError(f"Linear endpoint returned HTTP {linear.stdout}")
    else:
        directory = env.get("PIPELINE_TEXT_SOURCE_DIR")
        if not directory or not (Path(directory) / (args.ticket + ".md")).is_file():
            raise ValueError("Missing text ticket in PIPELINE_TEXT_SOURCE_DIR")
        env["PIPELINE_TEXT_SOURCE_DIR"] = str(Path(directory).resolve())

    def check(*cmd):
        return subprocess.run(cmd, env=env, check=True, timeout=60,
                              stdout=subprocess.PIPE, stderr=log, text=True).stdout.strip()

    check("git", "check-ref-format", "refs/heads/" + args.base)
    ref = check("git", "ls-remote", "--exit-code", "--heads",
                "https://github.com/" + args.repo + ".git", "refs/heads/" + args.base)
    image = check("docker", "image", "inspect", "--format", "{{.Id}}", env["TICKET_WORKER_IMAGE"])
    env["TICKET_WORKER_IMAGE"] = image
    # Exercise the worker's actual UID and bind mount. Never pass keys to the probe.
    with tempfile.TemporaryDirectory(dir=run) as probe:
        check("docker", "run", "--rm", "--pull=never", "--cap-drop=ALL",
              "--security-opt=no-new-privileges", "--user", f"{os.getuid()}:{os.getgid()}",
              "--mount", f"type=bind,src={probe},dst=/job", "--entrypoint", "node", image,
              "-e", """
                require('node:fs').writeFileSync('/job/probe', 'ok');
                Promise.all(process.argv.slice(1).map(async host => {
                  const r = await fetch('https://' + host, {
                    method: 'HEAD', signal: AbortSignal.timeout(15000), redirect: 'manual'
                  });
                  if (r.status >= 500) throw Error(host + ' unavailable');
                })).catch(e => { console.error(e); process.exitCode = 1; });
              """, *hosts)
        if (Path(probe) / "probe").read_text() != "ok":
            raise ValueError("Worker bind mount failed")
    return {"observed_base": ref.split()[0], "image": image}


def metrics(path):
    # Worker output is diagnostic only. Ignore unrelated and malformed records.
    with path.open(errors="replace") as lines:
        for line in lines:
            if line.startswith("Delivery metrics "):
                try:
                    data = json.loads(line[len("Delivery metrics "):])
                except ValueError:
                    continue
                if isinstance(data, dict) and data.get("schema") == "delivery.metrics/v1":
                    yield data


def execute(args, run):
    start = time.monotonic()
    report = dict(schema="integration/v1", repo=args.repo, base=args.base,
                  ticket=args.ticket, source=args.source, phase="preflight", success=False,
                  implementation_model=os.getenv("IMPLEMENTATION_MODEL"),
                  review_model=os.getenv("REVIEW_MODEL"))
    env = dict(os.environ, PIPELINE_DAEMON_STATE=str(run / "queue"),
               TICKET_WORKER_STATE=str(run / "jobs"), PIPELINE_PUBLISH="0",
               LINEAR_TICKET_WORKER=str(BIN / "linear-ticket-worker"),
               TICKET_WORKER_IMAGE=os.getenv("TICKET_WORKER_IMAGE", "linear-ticket-worker:integration"),
               GIT_TERMINAL_PROMPT="0")
    env.pop("PIPELINE_SLACK_WEBHOOK_URL", None)
    log_path = run / "daemon.log"
    try:
        with log_path.open("w") as log:
            report.update(preflight(args, run, env, log))
            if args.preflight_only:
                report["success"] = True
                return 0

            def daemon(*cmd, output=subprocess.PIPE):
                report["phase"] = cmd[0]
                return subprocess.run([BIN / "pipeline-daemon", *cmd], cwd=run, env=env,
                                      stdout=output, stderr=log, text=True)

            submitted = daemon("submit", args.repo, args.base, args.ticket, "--source",
                               args.source, "--config", str(args.config.resolve()), "--publish", "false")
            job = submitted.stdout.strip()
            if submitted.returncode or not job.isdecimal():
                raise ValueError("Submission failed")
            report["job_id"] = int(job)
            before = time.monotonic()
            report["exit_code"] = daemon("run", "--once", output=log).returncode
            report["run_seconds"] = round(time.monotonic() - before, 3)
            response = daemon("status", job)
            (run / "status.json").write_text(response.stdout)
            if response.returncode:
                raise ValueError("Status lookup failed")
            rows = json.loads(response.stdout)
            if not isinstance(rows, list) or len(rows) != 1 or rows[0]["id"] != int(job):
                raise ValueError("Unexpected daemon status")
            row = rows[0]
            for key in ("state", "attempts", "attempt_history", "outputs", "detail", "pending_input"):
                report[key] = row.get(key)
            report["success"] = report["exit_code"] == 0 and row["state"] == "done"
            report["phase"] = "finished"
            return 0 if report["success"] else 1
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        if isinstance(error, subprocess.SubprocessError):
            report["error"] = f"{error.cmd[0]} preflight failed. Inspect daemon.log"
        else:
            report["error"] = str(error)
        return 2
    finally:
        report["elapsed_seconds"] = round(time.monotonic() - start, 3)
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        report["host_child_cpu_seconds"] = round(usage.ru_utime + usage.ru_stime, 3)
        report["metrics"] = list(metrics(log_path)) if log_path.exists() else []
        report["log_bytes"] = log_path.stat().st_size if log_path.exists() else 0
        (run / "report.json").write_text(json.dumps(report, indent=2) + "\n")
        print(run / "report.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--base", default="main")
    parser.add_argument("--ticket", required=True)
    parser.add_argument("--source", choices=["linear", "text"], default="linear")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--results", type=Path, default=Path.home() / ".pipeline-integration")
    parser.add_argument("--preflight-only", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]+/[a-zA-Z0-9_.-]+", args.repo) or not re.fullmatch(
            r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", args.ticket):
        parser.error("Expected OWNER/REPO and a single ticket reference")
    os.umask(0o077)
    args.results.mkdir(parents=True, exist_ok=True)
    return execute(args, Path(tempfile.mkdtemp(prefix="ticket-", dir=args.results.resolve())))


if __name__ == "__main__":
    if sys.argv[1:] == ["--check-storage"]:
        try:
            storage(ROOT)
        except ValueError as error:
            sys.exit(str(error))
    else:
        sys.exit(main())
