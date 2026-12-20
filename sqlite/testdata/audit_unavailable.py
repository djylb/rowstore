#!/usr/bin/env python3
"""Run the unavailable-driver resource regression on the current host.

This replaces only driver.go's availability declarations via Go's overlay.
It does not simulate a MIPS ABI, kernel or SQLite implementation.
"""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parent.parent,
                    help="directory containing sqlite/go.mod and driver.go")
args = parser.parse_args()
repo = args.repo.resolve()
fixture = repo / "testdata" / "audit_driver_unavailable.go.txt"
if not (repo / "driver.go").is_file() or not fixture.is_file():
    parser.error("--repo must contain driver.go and the audit fixture under testdata")
with tempfile.TemporaryDirectory(prefix="rowstore-audit-overlay-") as directory:
    overlay = Path(directory) / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(repo / "driver.go"): str(fixture)}}))
    command = ["go", "test", "-overlay", str(overlay), "-timeout", "120s", "-run",
               "^TestAuditUnavailableDriverDoesNotAcquireResources$", "."]
    print("Testing unavailable-driver cleanup with a host overlay", flush=True)
    raise SystemExit(subprocess.call(command, cwd=repo))
