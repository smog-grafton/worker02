"""Create or extend one worker's private configuration.

    python -m app.localtyde.provision worker03 --monitor-url https://worker03.example.com
    python -m app.localtyde.provision merge --current current.json --add private/worker03/coordinator-token-hash.json

Secrets go to owner-only files and never to the terminal. Running it again
keeps every existing value unless you ask for --rotate.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import sys
from pathlib import Path

from dotenv import dotenv_values

from app.localtyde.auth import valid_hash
from app.localtyde.settings import WORKER_ID, foreign_path

ROOT = Path(__file__).resolve().parents[2]
TEMPLATE = ROOT / ".env.example"
PLACEHOLDER = "replace-me"
TOKENS = "TELESCOPE_EXTERNAL_WORKER_TOKEN_HASHES"


def write_private(path: Path, text: str) -> None:
    """Owner-only from the first byte, and never half written."""
    for folder in reversed([path.parent, *path.parent.parents]):
        if not folder.exists():
            folder.mkdir(mode=0o700)
    partial = path.with_name(f".{path.name}.{os.getpid()}.part")
    descriptor = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.replace(partial, path)


def fingerprint(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def render(values: dict[str, str]) -> str:
    """Fill the tracked template, so its comments document the private file too."""
    lines, seen = [], set()
    for line in TEMPLATE.read_text(encoding="utf-8").splitlines():
        match = re.match(r"#?([A-Z][A-Z0-9_]*)=", line)
        if match and match[1] in values and match[1] not in seen:
            seen.add(match[1])
            line = f"{match[1]}={values[match[1]]}"
        lines.append(line)
    extra = [f"{name}={value}" for name, value in values.items() if name not in seen]
    return "\n".join(lines + ([""] + extra if extra else [])) + "\n"


def provision(worker_id: str, output: Path, private: Path, *, monitor_url: str | None = None, rotate: bool = False,
              rotate_password: bool = False) -> dict:
    if not WORKER_ID.fullmatch(worker_id):
        raise SystemExit("Use letters, numbers, dots, dashes or underscores for the worker ID.")
    current = {key: value for key, value in dotenv_values(output, encoding="utf-8-sig").items()
               if value is not None} if output.is_file() else {}
    owner = (current.get("LOCALTYDE_WORKER_ID") or "").strip()
    if owner and owner != worker_id:
        raise SystemExit(f"{output} belongs to {owner}. Choose another --output so its credentials are kept.")
    template = {key: value or "" for key, value in dotenv_values(TEMPLATE).items()}
    values = {key: current.get(key) or value for key, value in template.items()}
    values["LOCALTYDE_WORKER_ID"] = worker_id
    if monitor_url:
        if not re.fullmatch(r"https://[A-Za-z0-9.-]+", monitor_url.rstrip("/")):
            raise SystemExit("The monitor URL must look like https://worker03.example.com")
        values["LOCALTYDE_MONITOR_URL"] = monitor_url.rstrip("/")
    elif values["LOCALTYDE_MONITOR_URL"] == template["LOCALTYDE_MONITOR_URL"]:
        values["LOCALTYDE_MONITOR_URL"] = ""
    for name, value in values.items():
        if name.endswith(("_HOME", "_DIR", "_ROOT", "_BINARY", "_PATH", "_DB")) and foreign_path(value, "linux"):
            raise SystemExit(f"{name} in {output} is not a Linux path.")

    def missing(name):
        return values.get(name, "") in ("", PLACEHOLDER)

    created = []
    if rotate or missing("LOCALTYDE_WORKER_TOKEN"):
        values["LOCALTYDE_WORKER_TOKEN"] = secrets.token_urlsafe(48)
        created.append("worker token")
    if rotate or len(values.get("LOCALTYDE_MONITOR_SESSION_SECRET", "")) < 32:
        values["LOCALTYDE_MONITOR_SESSION_SECRET"] = secrets.token_urlsafe(48)
        created.append("session secret")
    folder = private / worker_id
    old_hash = current.get("LOCALTYDE_MONITOR_PASSWORD_HASH")
    if rotate or rotate_password or not (values["LOCALTYDE_MONITOR_PASSWORD"] or valid_hash(old_hash)):
        password = values["LOCALTYDE_MONITOR_PASSWORD"] = secrets.token_urlsafe(18)
        write_private(folder / "monitor-login.txt",
                      f"Monitor: {values['LOCALTYDE_MONITOR_URL'] or '(set LOCALTYDE_MONITOR_URL)'}\n"
                      f"Username: {values['LOCALTYDE_MONITOR_USERNAME']}\nPassword: {password}\n")
        created.append("monitor password")
    elif not values["LOCALTYDE_MONITOR_PASSWORD"]:
        values["LOCALTYDE_MONITOR_PASSWORD_HASH"] = old_hash
    write_private(output, render(values))
    write_private(folder / "coordinator-token-hash.json",
                  json.dumps({worker_id: fingerprint(values["LOCALTYDE_WORKER_TOKEN"])}, indent=2) + "\n")
    return {"worker_id": worker_id, "created": created, "import_file": output,
            "coordinator_delta": folder / "coordinator-token-hash.json", "login_file": folder / "monitor-login.txt"}


def merge(current: dict, addition: dict, *, replace: bool = False) -> dict:
    """Add one worker to the coordinator's map without losing any other."""
    for name, tokens in (("current", current), ("new", addition)):
        if not isinstance(tokens, dict) or not all(
                WORKER_ID.fullmatch(key) and isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)
                for key, value in tokens.items()):
            raise SystemExit(f"The {name} map must be a JSON object of worker IDs and SHA-256 digests.")
    for name, value in addition.items():
        if current.get(name) not in (None, value) and not replace:
            raise SystemExit(f"{name} already has a different token. Use --replace only if you rotated it on purpose.")
        if value in [other for key, other in current.items() if key != name]:
            raise SystemExit(f"{name} shares a token with another worker. Provision it again with --rotate.")
    return {**current, **addition}


def main(argv: list[str] | None = None) -> None:
    argv = sys.argv[1:] if argv is None else argv
    parser = argparse.ArgumentParser(prog="provision", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    if argv[:1] == ["merge"]:
        parser.add_argument("merge")
        parser.add_argument("--current", required=True, help=f"File with the live {TOKENS} JSON, or - for standard input")
        parser.add_argument("--add", required=True, type=Path)
        parser.add_argument("--output", type=Path, default=ROOT / "private" / "coordinator-token-hashes.merged.json")
        parser.add_argument("--replace", action="store_true")
        args = parser.parse_args(argv)
        text = sys.stdin.read() if args.current == "-" else Path(args.current).read_text(encoding="utf-8-sig")
        result = merge(json.loads(text), json.loads(args.add.read_text(encoding="utf-8")), replace=args.replace)
        write_private(args.output, json.dumps(result, separators=(",", ":")) + "\n")
        print(f"Merged map for: {', '.join(result)}\nSaved to {args.output}. Use its one line as {TOKENS}.")
        return
    parser.add_argument("worker_id")
    parser.add_argument("--output", type=Path, help="Import file. Defaults to private/<worker>/worker.env")
    parser.add_argument("--private", type=Path, default=ROOT / "private")
    parser.add_argument("--monitor-url")
    parser.add_argument("--rotate", action="store_true", help="Replace the token, session secret and password")
    parser.add_argument("--rotate-password", action="store_true", help="Replace only the monitor password")
    args = parser.parse_args(argv)
    result = provision(args.worker_id, args.output or args.private / args.worker_id / "worker.env", args.private,
                       monitor_url=args.monitor_url, rotate=args.rotate, rotate_password=args.rotate_password)
    print(f"{result['worker_id']}: {'created ' + ', '.join(result['created']) if result['created'] else 'kept every existing credential'}")
    print(f"  Import into the host:      {result['import_file']}")
    print(f"  Add to the coordinator:    {result['coordinator_delta']}  (merge into {TOKENS}, keep every other entry)")
    print(f"  Monitor sign-in:           {result['login_file']}")


if __name__ == "__main__":
    main()
