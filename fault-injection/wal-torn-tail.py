#!/usr/bin/env python3
"""Run the WAL torn-tail recovery test without touching host networking."""
from pathlib import Path
import subprocess

root = Path(__file__).resolve().parents[1]
subprocess.run(
    ["cargo", "test", "-p", "orbit-consensus", "wal_recovers_records_and_truncates_torn_tail"],
    cwd=root,
    check=True,
)
