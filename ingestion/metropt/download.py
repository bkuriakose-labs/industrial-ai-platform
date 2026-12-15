"""Download and verify the MetroPT-3 dataset: ``python -m ingestion.metropt.download``.

MetroPT-3 (UCI id 791, CC BY 4.0) holds sensor readings from the air compressor of a metro
train in Porto, February to September 2020. The archive is checked against a known SHA-256 so
every run works on exactly the same data, then extracted next to it.
"""

from __future__ import annotations

import argparse
import hashlib
import shutil
import urllib.request
import zipfile
from pathlib import Path

URL = "https://archive.ics.uci.edu/static/public/791/metropt+3+dataset.zip"
SHA256 = "aab991a970e58210de853bb8078ce0e63abb4d9412fdc5c79792dae3d8e1721a"
ARCHIVE = "metropt3.zip"
CSV = "MetroPT3(AirCompressor).csv"
DEFAULT_DIR = Path("data/raw")


class ChecksumError(RuntimeError):
    pass


def sha256_of(path: Path, chunk: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        while block := f.read(chunk):
            digest.update(block)
    return digest.hexdigest()


def verify(path: Path, expected: str = SHA256) -> None:
    actual = sha256_of(path)
    if actual != expected:
        raise ChecksumError(f"{path} has SHA-256 {actual}, expected {expected}")


def fetch(target_dir: Path = DEFAULT_DIR, url: str = URL, expected: str = SHA256) -> Path:
    """The extracted CSV, downloading and verifying the archive only if needed."""
    target_dir.mkdir(parents=True, exist_ok=True)
    archive = target_dir / ARCHIVE
    if not archive.exists():
        partial = archive.with_suffix(".part")
        with urllib.request.urlopen(url, timeout=60) as resp, partial.open("wb") as out:
            shutil.copyfileobj(resp, out)
        partial.replace(archive)
    verify(archive, expected)

    csv = target_dir / CSV
    if not csv.exists():
        with zipfile.ZipFile(archive) as z:
            z.extractall(target_dir)
    return csv


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Download and verify MetroPT-3.")
    p.add_argument("--dir", type=Path, default=DEFAULT_DIR)
    args = p.parse_args(argv)
    print(fetch(args.dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
