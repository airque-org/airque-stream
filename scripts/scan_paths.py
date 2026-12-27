"""Fail when a tracked file carries a machine path, a bucket name or a private workspace name."""
import re
import subprocess
import sys
from pathlib import Path

# Written in pieces so that this file does not match itself.
PATTERNS = ["/ro" + "ot/", "/ho" + "me/", "gs:" + "//", r"[A-Z]:\\\\?Users", "War" + "-Room",
            "\u6211\u7684\u5185\u9601", "Open" + "Sky", "BEGIN [A-Z ]*PRIVATE " + "KEY", r"gh[pousr]_[A-Za-z0-9]{30,}"]
ROOT = Path(__file__).resolve().parents[1]

files = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout.decode()
bad = []
for name in filter(None, files.split("\0")):
    if name.endswith((".gz", ".parquet", ".tar")) or ".tar." in name or name.endswith(".jsonl"):
        bad.append(f"{name}: data file")
        continue
    text = (ROOT / name).read_text(encoding="utf-8", errors="replace")
    bad += [f"{name}: {pattern}" for pattern in PATTERNS if re.search(pattern, name + "\n" + text)]
print("\n".join(bad) or "path scan: clean")
sys.exit(bool(bad))
