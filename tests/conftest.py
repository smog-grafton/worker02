"""Tests never read this machine's private configuration or reach a real service."""
import os
import tempfile

for name in [name for name in os.environ if name.startswith(("LOCALTYDE_", "TG_"))]:
    del os.environ[name]
os.environ.update(LOCALTYDE_ENV_FILE="", LOCALTYDE_WORKER_ID="test-worker",
                  LOCALTYDE_DATA_ROOT=tempfile.mkdtemp(prefix="tydeworker-tests-"),
                  LOCALTYDE_COORDINATOR_URL="https://coordinator.invalid")
