"""Build the exact zstd comparators specified for bog/8.1/O1/J1."""

import runpy
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

FROZEN_FIXTURE = Path(__file__).resolve().parents[1] / "journeys" / "8.1" / "fixture.py"
ODD_SUFFIX = " odd=Å\t0X00ff \n".encode("utf-8")


def corrected_lines(lines):
    for line in lines:
        # The release specifies two trailing spaces on the odd system rows.
        yield line[:-1] + b" \n" if line.endswith(ODD_SUFFIX) else line


def build(directory, zstd):
    fixture = runpy.run_path(str(FROZEN_FIXTURE))
    prefixes = fixture["PREFIXES"]
    archive = fixture["archive"]
    directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as scratch:
        source = Path(scratch) / "bog-8.1.log"
        with source.open("wb") as output:
            for count, line in enumerate(corrected_lines(fixture["lines"]()), 1):
                output.write(line)
                if count in prefixes:
                    output.flush()
                    size = output.tell()
                    if size != prefixes[count]:
                        raise RuntimeError(f"{count}-row fixture expected {prefixes[count]} raw bytes; observed {size}")
                    subprocess.run([zstd, "-q", "-19", "-T1", str(source),
                                    "-o", str(archive(directory, count))], check=True)


if __name__ == "__main__":
    build(Path(sys.argv[1]), sys.argv[2])
