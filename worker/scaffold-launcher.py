#!/opt/scaffold/bin/python
"""Normalize the delivery adapter's design shorthand for direct Scaffold init calls."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def init_options(args):
    if args[:1] == ["init"]:
        prefix = args[:1]
    elif args[:2] == ["feature", "init"]:
        prefix = args[:2]
    else:
        return None

    # Let Scaffold handle help, incomplete invocations and unknown options.
    parser = argparse.ArgumentParser(add_help=False, exit_on_error=False)
    parser.add_argument("--feature")
    parser.add_argument("--input")
    try:
        opts, extras = parser.parse_known_args(args[len(prefix):])
    except argparse.ArgumentError:
        return None
    if extras or opts.feature is None or opts.input is None:
        return None
    return prefix, opts


def error(message):
    print(json.dumps({"schema_version": 3, "error": message}), file=sys.stderr)
    return 1


def main(args):
    scaffold = str(Path(__file__).with_name("scaffold-real"))
    parsed = init_options(args)
    if parsed is None:
        os.execv(scaffold, [scaffold, *args])

    prefix, opts = parsed
    try:
        raw = sys.stdin.buffer.read() if opts.input == "-" else Path(opts.input).read_bytes()
        payload = json.loads(raw.decode("utf-8"))
    except (OSError, ValueError):
        return error("Could not read Scaffold init input as UTF-8 JSON")

    if isinstance(payload, dict) and payload.get("design_ref") == "sha256:context":
        context = payload.get("context")
        if not isinstance(context, str) or not context.strip() or "\0" in context:
            return error("sha256:context requires a nonempty Scaffold design context")
        try:
            digest = hashlib.sha256(context.encode("utf-8")).hexdigest()
        except UnicodeError:
            return error("Scaffold design context must be valid UTF-8")
        payload["design_ref"] = "sha256:" + digest
        raw = json.dumps(payload).encode("utf-8")

    # Use stdin for the payload already read above; never modify the original file.
    return subprocess.run(
        [scaffold, *prefix, "--feature=" + opts.feature, "--input", "-"],
        input=raw,
        check=False,
    ).returncode


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
