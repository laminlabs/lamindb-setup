"""Run the merge tests on Postgres. The hub-prod job runs them on SQLite."""

import os
import subprocess
import sys
from pathlib import Path

from laminci.db import setup_local_test_postgres


def test_merge_on_postgres(tmp_path):
    container = "pgmerge"
    db = setup_local_test_postgres(name=container)
    env = {k: v for k, v in os.environ.items() if not k.startswith("LAMIN")}
    env["LAMIN_SETTINGS_DIR"] = str(tmp_path)
    test_file = Path(__file__).parents[1] / "hub-prod" / "test_merge.py"
    try:
        for command in (
            ["lamin", "init", "--storage", "./storage", "--db", db],
            [sys.executable, "-m", "pytest", "--noconftest", str(test_file)],
        ):
            subprocess.run(command, cwd=tmp_path, env=env, check=True)
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", container], check=True)
