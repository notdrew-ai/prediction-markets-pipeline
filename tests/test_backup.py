"""Encrypted raw-file backups (ADR 0008)."""

from __future__ import annotations

import io
import json
import shutil
import tarfile
from pathlib import Path

import pytest

from pm_pipeline import backup
from pm_pipeline.backup import BackupError, open_backup, seal
from pm_pipeline.cli import main

pytestmark = pytest.mark.skipif(shutil.which("gpg") is None, reason="gpg is not installed")

PASSPHRASE = "test passphrase, not a real one"


@pytest.fixture(autouse=True)
def gnupg_home(tmp_path_factory, monkeypatch):
    # A throwaway GnuPG home per test, so nothing touches a real keyring.
    home = tmp_path_factory.mktemp("gnupg")
    home.chmod(0o700)
    monkeypatch.setenv("GNUPGHOME", str(home))


@pytest.fixture
def raw_dir(tmp_path) -> Path:
    raw = tmp_path / "raw"
    files = {
        "polymarket/markets_open/ingest_date=2026-12-09/run_id=20261209T111700Z.jsonl.gz": b"open",
        "polymarket/markets_by_id/ingest_date=2026-12-09/run_id=20261209T112000Z.jsonl.gz": b"by id",
    }
    for rel, data in files.items():
        path = raw / rel
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
    return raw


def tree(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*") if p.is_file()}


def test_round_trip_keeps_every_path_and_byte(raw_dir, tmp_path):
    result = seal(raw_dir, tmp_path / "out" / "raw.tar.gpg", PASSPHRASE)
    assert result is not None
    assert result.files == 2
    dest = tmp_path / "recovered"
    files = open_backup(result.path, dest, PASSPHRASE)
    assert sorted(f.as_posix() for f in files) == sorted(tree(raw_dir))
    assert tree(dest) == tree(raw_dir)


def test_sealed_file_hides_the_data_and_the_file_names(raw_dir, tmp_path):
    marker = b"MARKET-PAYLOAD-MARKER"
    (raw_dir / "polymarket" / "marker.txt").write_bytes(marker * 10)
    result = seal(raw_dir, tmp_path / "raw.tar.gpg", PASSPHRASE)
    assert result is not None
    sealed = result.path.read_bytes()
    assert marker not in sealed
    assert b"markets_open" not in sealed


def test_wrong_passphrase_fails_and_unpacks_nothing(raw_dir, tmp_path):
    result = seal(raw_dir, tmp_path / "raw.tar.gpg", PASSPHRASE)
    assert result is not None
    dest = tmp_path / "recovered"
    with pytest.raises(BackupError):
        open_backup(result.path, dest, "not the passphrase")
    assert tree(dest) == {}


def test_changed_file_fails_and_unpacks_nothing(raw_dir, tmp_path):
    result = seal(raw_dir, tmp_path / "raw.tar.gpg", PASSPHRASE)
    assert result is not None
    data = bytearray(result.path.read_bytes())
    data[len(data) // 2] ^= 0xFF
    result.path.write_bytes(bytes(data))
    dest = tmp_path / "recovered"
    with pytest.raises(BackupError):
        open_backup(result.path, dest, PASSPHRASE)
    assert tree(dest) == {}


def test_paths_outside_the_folder_are_refused(tmp_path):
    payload = b"should never be written"
    evil_tar = tmp_path / "evil.tar"
    with tarfile.open(evil_tar, "w") as tar:
        info = tarfile.TarInfo("../escaped.txt")
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    bundle = tmp_path / "evil.tar.gpg"
    backup._gpg(["--symmetric", "--output", str(bundle), str(evil_tar)], PASSPHRASE)
    dest = tmp_path / "recovered"
    with pytest.raises(BackupError, match="Unsafe path"):
        open_backup(bundle, dest, PASSPHRASE)
    assert not (tmp_path / "escaped.txt").exists()


def test_nothing_to_seal_writes_nothing(tmp_path):
    assert seal(tmp_path / "missing", tmp_path / "raw.tar.gpg", PASSPHRASE) is None
    assert not (tmp_path / "raw.tar.gpg").exists()


def test_empty_passphrase_is_refused(raw_dir, tmp_path):
    with pytest.raises(BackupError):
        seal(raw_dir, tmp_path / "raw.tar.gpg", "")


def test_cli_needs_the_passphrase(monkeypatch, tmp_path):
    monkeypatch.delenv("RAW_BACKUP_PASSPHRASE", raising=False)
    with pytest.raises(SystemExit) as exc:
        main(["backup", "seal", "--out", str(tmp_path / "raw.tar.gpg")])
    assert exc.value.code == 2


def test_cli_round_trip(monkeypatch, raw_dir, tmp_path, capsys):
    monkeypatch.setenv("RAW_BACKUP_PASSPHRASE", PASSPHRASE)
    monkeypatch.setenv("RAW_DIR", str(raw_dir))
    bundle = tmp_path / "backup" / "raw.tar.gpg"
    assert main(["backup", "seal", "--out", str(bundle)]) == 0
    sealed = json.loads(capsys.readouterr().out)
    assert sealed["files"] == 2
    assert sealed["path"] == str(bundle)
    dest = tmp_path / "recovered"
    assert main(["backup", "open", "--bundle", str(bundle), "--dest", str(dest)]) == 0
    assert json.loads(capsys.readouterr().out)["files"] == 2
    assert tree(dest) == tree(raw_dir)
