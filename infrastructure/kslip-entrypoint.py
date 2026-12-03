"""Translate kslip Job inputs to the Slipway verifier contract."""

import os
import sys
from pathlib import Path


if __name__ == "__main__":
    env = os.environ.copy()
    for name, value in os.environ.items():
        if name.startswith("KSLIP_"):
            env.setdefault("SLIPWAY_" + name.removeprefix("KSLIP_"), value)
    entrypoint = str(Path(__file__).with_name("verify.sh"))
    os.execve(entrypoint, [entrypoint, *sys.argv[1:]], env)
