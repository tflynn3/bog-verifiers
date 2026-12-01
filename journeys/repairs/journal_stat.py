"""Run the frozen 4.3 journal journeys with the standard stat comparison API."""

import importlib.util
import os
from pathlib import Path
import runpy
import sys


def run(script, args):
    helper = script.with_name("journal.py")
    source = helper.read_text(encoding="utf-8")
    invalid_call = "path.stat().samestat(previous)"
    if source.count(invalid_call) != 1:
        raise RuntimeError(f"expected one frozen stat comparison in {helper}")

    # Load the original helper with only the call corrected. samestat compares
    # device and inode, preserving the in-place append check.
    sys.path[:0] = [str(script.parent), str(script.parent.parent)]
    spec = importlib.util.spec_from_file_location("journal", helper)
    module = importlib.util.module_from_spec(spec)
    module.samestat = os.path.samestat
    source = source.replace(invalid_call, "samestat(path.stat(), previous)")
    exec(compile(source, str(helper), "exec"), module.__dict__)
    sys.modules[spec.name] = module

    sys.argv = [str(script), *args]
    runpy.run_path(str(script), run_name="__main__")


if __name__ == "__main__":
    run(Path(sys.argv[1]), sys.argv[2:])
