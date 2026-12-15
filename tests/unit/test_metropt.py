import hashlib
import zipfile

import pytest

from ingestion.metropt.download import CSV, ChecksumError, fetch, verify
from ingestion.metropt.failures import FAILURES


def test_verify_accepts_the_right_checksum_and_rejects_others(tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(b"compressor")
    verify(f, hashlib.sha256(b"compressor").hexdigest())
    with pytest.raises(ChecksumError):
        verify(f, "0" * 64)


def test_fetch_uses_a_verified_local_archive_without_downloading(tmp_path):
    archive = tmp_path / "metropt3.zip"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr(CSV, "timestamp,TP2\n2020-02-01 00:00:00,0.1\n")
    expected = hashlib.sha256(archive.read_bytes()).hexdigest()

    csv = fetch(tmp_path, url="http://invalid.example/never-called", expected=expected)

    assert csv.read_text().startswith("timestamp,TP2")


def test_fetch_refuses_a_tampered_archive(tmp_path):
    (tmp_path / "metropt3.zip").write_bytes(b"not the dataset")
    with pytest.raises(ChecksumError):
        fetch(tmp_path, url="http://invalid.example/never-called")


def test_failure_reports_are_ordered_and_consistent():
    assert [f.number for f in FAILURES] == [1, 2, 3, 4]
    for f in FAILURES:
        assert f.start < f.end
        assert f.maintenance is None or f.maintenance >= f.end
    for earlier, later in zip(FAILURES, FAILURES[1:], strict=False):
        assert earlier.end < later.start
