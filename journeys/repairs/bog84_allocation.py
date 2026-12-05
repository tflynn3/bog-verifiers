"""Run frozen O1/J1 with a complete du sample during file reclamation."""

import os
from pathlib import Path
import runpy
import subprocess
import sys
import time


def allocated(directory, timeout=3):
    command = ["du", "-s", "-B1", str(directory)]
    env = dict(os.environ, LC_ALL="C")
    deadline = time.monotonic() + timeout
    while True:
        result = subprocess.run(command, capture_output=True, env=env,
                                timeout=max(0, deadline - time.monotonic()))
        if result.returncode == 0:
            return int(result.stdout.split()[0])
        error = result.stderr.decode(errors="replace").strip()
        # A checkpoint or reclaim can unlink a descendant during du's walk.
        # Discard the partial total and take a complete sample within the same budget.
        lines = error.splitlines()
        if (result.returncode != 1 or not lines or not directory.is_dir()
                or not all(f"{directory}/" in line and line.endswith(": No such file or directory")
                           for line in lines)
                or time.monotonic() >= deadline):
            raise RuntimeError(f"du failed with exit {result.returncode} for {directory}: {error}")


if __name__ == "__main__":
    script = Path(sys.argv[1])
    sys.path.insert(0, str(script.parent))
    import archive

    archive.allocated = allocated
    sys.argv = sys.argv[1:]
    runpy.run_path(str(script), run_name="__main__")
