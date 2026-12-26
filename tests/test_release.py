"""This repository is public. Nothing private or machine-specific may be tracked."""
from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PRIVATE_FILE = re.compile(r"(^|/)(env\.local|\.env(?!\.example$).*|[^/]*\.(env|session|enc|key|pem|p12|db|sqlite3?|log|tgz)|"
                          r"private/.*|[^/]*prod-env[^/]*|[^/]*\.session[^/]*)$", re.I)
SECRETS = {
    "private key": r"-----BEGIN [A-Z ]*PRIVATE KEY",
    "cloud access key": r"\b(AKIA|ASIA)[A-Z0-9]{16}\b",
    "GitHub token": r"\bgh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}",
    "Telegram bot token": r"\b\d{8,10}:AA[A-Za-z0-9_-]{30,}",
    "assigned secret": r"(?m)^\s*(?:export )?[A-Z0-9_]*(?:TOKEN|SECRET|PASSWORD|API_HASH|ACCESS_KEY|_KEY|PASSWORD_HASH)[A-Z0-9_]*=(?!\s*$|replace-me|\"?\$|<|xxx)[^\s#]{6,}",
    "long hexadecimal secret": r"\b(?=[0-9a-f]*[a-f])(?=[0-9a-f]*\d)[0-9a-f]{32}\b",
    "developer path": r"/Users/(?!someone)[a-z]|/Applications/XAMPP/xampp[f]iles|C:\\\\?Users\\\\?(?!x\b)[A-Za-z]",
}


def tracked() -> list[str]:
    git = shutil.which("git")
    if not git or not (ROOT / ".git").exists():
        pytest.skip("Not a Git checkout")
    names = subprocess.run([git, "ls-files", "-z", "--cached"], cwd=ROOT, capture_output=True, check=True).stdout.decode()
    return [name for name in names.split("\0") if name]


def test_no_private_file_is_tracked():
    assert not [name for name in tracked() if PRIVATE_FILE.search(name)]


def test_no_secret_or_developer_path_is_tracked():
    found = []
    for name in tracked():
        path = ROOT / name
        if not path.is_file() or path.suffix == ".woff2":
            continue
        text = path.read_text(encoding="utf-8")
        found += [f"{name}: {kind}" for kind, pattern in SECRETS.items() if re.search(pattern, text)]
    assert not found


def test_the_patterns_catch_real_shapes():
    for name in ("env.local", "x/.env", ".env.production", "a.session", "deploy/a.session.enc", "private/w/worker.env", "teletyde-prod-env.md"):
        assert PRIVATE_FILE.search(name), name
    assert not PRIVATE_FILE.search(".env.example")
    for text in ("LOCALTYDE_WORKER_TOKEN=abcdefghijk", "AKIA" + "A" * 16, "TG_API_HASH=" + "0a" * 16):
        assert any(re.search(pattern, text) for pattern in SECRETS.values()), text


def test_image_copies_only_named_worker_files():
    copies = " ".join(re.findall(r"^COPY ((?:.*\\\n)*.*)$", (ROOT / "Dockerfile").read_text(), re.M)).replace("\\\n", " ").split()
    sources = [item for item in copies if not item.startswith("./")]
    assert all(item == "requirements.txt" or item == "app/localtyde" or re.fullmatch(r"app/\w+\.py", item) for item in sources)
    allowed = {line[1:] for line in (ROOT / ".dockerignore").read_text().splitlines() if line.startswith("!")}
    assert {item for item in sources if item != "app/localtyde"} | {"app/localtyde/**"} == allowed


def test_template_names_every_setting_the_worker_reads():
    code = "\n".join(path.read_text() for path in (ROOT / "app/localtyde").glob("*.py"))
    read = set(re.findall(r"""(?:_int|_bool|_path|_binary|getenv)\(\s*"([A-Z][A-Z0-9_]+)\"""", code))
    template = set(re.findall(r"(?m)^#?([A-Z][A-Z0-9_]+)=", (ROOT / ".env.example").read_text()))
    documented = (ROOT / "docs/configuration.md").read_text()
    assert template <= read | {"LOCALTYDE_WORKER_TOKEN"}, "The template offers a setting nothing reads"
    assert not {name for name in read if name not in documented and name not in {"LOCALAPPDATA", "WINDIR"}}
