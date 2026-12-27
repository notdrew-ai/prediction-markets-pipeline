# ADR 0008: Encrypt the daily job's raw-file backups

- **Status:** Accepted (2026-12-09). [ADR 0010](0010-when-databricks-sleeps.md) changed the copies' names, how long they stay (30 days if they aren't loaded yet) and which ones a run loads.
- **Decision:** Every daily run packs its raw files into one tar archive, encrypts it with GnuPG (AES-256) under a passphrase kept only in the `RAW_BACKUP_PASSPHRASE` repository secret, and keeps that file as a 7-day run artifact. Nothing from `data/raw` is ever uploaded as is. The recovery step decrypts the backups of recent failed runs and loads them.

## Context

- The daily job keeps each run's raw files for 7 days so that a later run can load what an outage stopped (PR #8). Open-market snapshots can't be fetched again, and the 12-04 → 12-08 Databricks outage lost three of them before this existed.
- People who are signed in to GitHub and can read a repository can download its run artifacts. Once this repo is public, that's everyone.
- The raw files are Polymarket's data. The project publishes only aggregates and small samples (ADR 0001), so raw files must not become downloadable.
- Until now the job simply stopped keeping backups in a public repo. That kept the data private, but lost outage recovery exactly when the project goes public.

## How it works

1. `pm-pipeline backup seal --out backup/raw.tar.gpg` packs everything under `data/raw` (paths kept relative) and encrypts it: `gpg --symmetric --cipher-algo AES256`. The key is derived from the passphrase with GnuPG's iterated and salted SHA-512, and the file carries a modification detection code, so a changed file fails to open.
2. Only `backup/raw.tar.gpg` is uploaded, as `raw-<run id>`, for 7 days, on failure too.
3. The recovery step downloads the backups of failed runs from the last 7 days (or one run named by hand), runs `pm-pipeline backup open`, and loads the files. `COPY INTO` skips anything already loaded.
4. Opening decrypts the whole file first and unpacks only if GnuPG reports success, so a wrong passphrase or a damaged file leaves nothing behind. Unpacking refuses absolute paths, `..`, links and devices (Python's `tarfile` "data" filter).
5. The passphrase reaches GnuPG through a pipe, never the command line, and only the two steps that need it get the secret.

## Why this way

- **Recovery works the same in a public repo as in a private one.** Visitors can see that a backup exists and how big it is, not what's in it.
- **GnuPG** is the standard tool for encrypted file exchange (PGP file drops are common between companies), it's preinstalled on GitHub's Ubuntu runners, and it needs no new Python dependency.
- **Best effort, like the upload before it:** a missing secret or a failed upload gives a warning, never a red run, because the run's own data may already be loaded.

## Alternatives considered

- **No backups once public** (the old behavior): simplest, but the next outage loses snapshots again.
- **A Python crypto library:** a new dependency and a custom file format to explain.
- **Uploading to a private storage bucket:** needs a cloud account and credentials, against the project's $0, no-new-accounts setup.

## Consequences

- Losing or changing the passphrase makes the existing backups unreadable. At most 7 days of backups are at stake, and only the ones of failed runs matter.
- Unit tests cover the round trip, wrong passphrase, a changed file, unsafe paths and a missing passphrase (`tests/test_backup.py`).
- Backups made before this change are plain files. Recovery still reads them; they expire within 7 days. Delete them before the repo goes public rather than waiting.
