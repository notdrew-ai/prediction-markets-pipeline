"""Encrypted backups of landed raw files.

The daily job keeps each run's raw files as a GitHub Actions artifact, so files a
run couldn't load (a paused warehouse, an outage) can be loaded by a later run.
In a public repo, anyone signed in to GitHub can download artifacts, and the raw
data must not be republished (ADR 0001). So the files are sealed before upload:
one tar archive, encrypted with GnuPG (AES-256) under a passphrase that lives
only in the `RAW_BACKUP_PASSPHRASE` secret. See ADR 0008, and ADR 0010 for which
copies a run loads and how long they're kept.

GnuPG rather than a Python crypto library: it's the standard tool for encrypted
file exchange, it's already on GitHub's Ubuntu runners, and it refuses to
decrypt a file that was damaged or changed.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tarfile
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

PASSPHRASE_ENV = "RAW_BACKUP_PASSPHRASE"  # noqa: S105 - the variable's name, not its value

# How a run names the copy it keeps. Every copy counts as waiting until a run says
# otherwise, so a run that dies early leaves a copy the next one loads.
WAITING_PREFIX = "raw-"
LOADED_PREFIX = "loaded-"


class BackupError(RuntimeError):
    """A backup couldn't be sealed or opened."""


@dataclass(frozen=True)
class SealResult:
    path: Path
    files: int
    bytes_in: int
    bytes_out: int


def seal(raw_dir: Path, out: Path, passphrase: str) -> SealResult | None:
    """Pack every file under `raw_dir` into one encrypted archive at `out`.

    Paths inside the archive are relative to `raw_dir`, so opening it into any
    folder recreates the same layout. Returns None if there's nothing to seal.
    """
    _require(passphrase)
    files = sorted(p for p in raw_dir.rglob("*") if p.is_file()) if raw_dir.is_dir() else []
    if not files:
        return None
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        tar_path = Path(tmp) / "raw.tar"
        # No compression: the files are already gzipped.
        with tarfile.open(tar_path, "w") as tar:
            for path in files:
                tar.add(path, arcname=path.relative_to(raw_dir).as_posix())
        _gpg(
            [
                "--symmetric",
                "--cipher-algo",
                "AES256",
                "--compress-algo",
                "none",
                "--output",
                str(out),
                str(tar_path),
            ],
            passphrase,
        )
    return SealResult(
        path=out,
        files=len(files),
        bytes_in=sum(p.stat().st_size for p in files),
        bytes_out=out.stat().st_size,
    )


def open_backup(bundle: Path, dest: Path, passphrase: str) -> list[Path]:
    """Decrypt `bundle` and unpack it into `dest`. Returns the files, relative to `dest`.

    The whole archive is decrypted and checked before anything is unpacked, so a
    wrong passphrase or a changed file leaves `dest` untouched.
    """
    _require(passphrase)
    dest.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest) as tmp:
        tar_path = Path(tmp) / "raw.tar"
        _gpg(["--decrypt", "--output", str(tar_path), str(bundle)], passphrase)
        with tarfile.open(tar_path) as tar:
            members = [m for m in tar.getmembers() if m.isfile()]
            # The "data" filter refuses absolute paths, "..", links and devices.
            try:
                tar.extractall(dest, members=members, filter="data")
            except tarfile.FilterError as exc:
                raise BackupError(f"Unsafe path in backup: {exc}") from exc
    return [Path(m.name) for m in members]


def waiting(artifacts: Iterable[dict[str, Any]], branch: str) -> list[str]:
    """Names of the copies that aren't in the warehouse yet, oldest first.

    `artifacts` is GitHub's list of the repo's artifacts. A run calls its copy
    loaded-<run id> once its own files and every copy from before it are loaded, and
    raw-<run id> otherwise. So what's waiting is each raw copy made after the newest
    loaded one. Copies from forks are left out: a fork's branch can be called main too.
    """
    names: list[tuple[str, str]] = []
    for artifact in artifacts:
        run = artifact.get("workflow_run") or {}
        ours = run.get("head_repository_id") == run.get("repository_id")
        if ours and run.get("head_branch") == branch and not artifact["expired"]:
            names.append((artifact["created_at"], artifact["name"]))
    last_loaded = max((at for at, name in names if name.startswith(LOADED_PREFIX)), default="")
    return [
        name for at, name in sorted(names) if name.startswith(WAITING_PREFIX) and at > last_loaded
    ]


def _require(passphrase: str) -> None:
    if not passphrase:
        raise BackupError(f"{PASSPHRASE_ENV} is not set")


def _gpg(args: list[str], passphrase: str) -> None:
    gpg = shutil.which("gpg")
    if gpg is None:
        raise BackupError("gpg is not installed")
    # The passphrase goes in through a pipe, never on the command line, where other
    # processes and logs could see it. No caching, so every call needs the passphrase.
    read_fd, write_fd = os.pipe()
    try:
        os.write(write_fd, passphrase.encode())
    finally:
        os.close(write_fd)
    try:
        result = subprocess.run(  # noqa: S603 - a fixed argument list, no shell
            [
                gpg,
                "--batch",
                "--yes",
                "--quiet",
                "--no-tty",
                "--pinentry-mode",
                "loopback",
                "--no-symkey-cache",
                "--passphrase-fd",
                str(read_fd),
                *args,
            ],
            pass_fds=(read_fd,),
            capture_output=True,
            text=True,
            check=False,
        )
    finally:
        os.close(read_fd)
    if result.returncode != 0:
        detail = result.stderr.strip().splitlines()[-1:] or ["no details"]
        raise BackupError(f"gpg failed ({result.returncode}): {detail[0]}")
