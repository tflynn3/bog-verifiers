# Sourced by the publisher and streamed with O2 worker probes.
bog84_check_density() {
    python3 -B - "$1" <<'PY'
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

try:
    if os.geteuid() == 0:
        os.setgroups([])
        os.setgid(65532)
        os.setuid(65532)
    root = Path(sys.argv[1]).resolve(strict=True)
    if not shutil.which("sha256sum"):
        raise ValueError("requires sha256sum on PATH")
    for name in ("SHA256SUMS", "density.json", "density.ndjson", "prefix-3.zst", "prefix-19.zst"):
        entry = root / name
        if not entry.is_file() or not os.access(entry, os.R_OK):
            raise ValueError(f"missing or unreadable file: {entry}")
    clp = root / "clp"
    if not clp.is_dir() or not os.access(clp, os.R_OK | os.X_OK):
        raise ValueError(f"missing or unreadable directory: {clp}")
    entries = (root / "SHA256SUMS").read_text(encoding="ascii").splitlines()
    names = sorted(re.findall(r"^[0-9a-f]{64}  ([^/\n]+)$", "\n".join(entries), re.MULTILINE))
    if len(entries) != 4 or names != ["density.json", "density.ndjson", "prefix-19.zst", "prefix-3.zst"]:
        raise ValueError("SHA256SUMS must cover all four frozen density files exactly once")
    subprocess.run(["sha256sum", "-c", "SHA256SUMS"], cwd=root, timeout=6, check=True)
except (OSError, ValueError, subprocess.SubprocessError) as exc:
    sys.exit(f"O2/J3 density bundle: {exc}")
PY
}
