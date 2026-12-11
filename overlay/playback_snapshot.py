#!/usr/bin/env python3
from __future__ import annotations

import argparse
import fcntl
import os
import pwd
import shutil
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

SOURCE = Path(os.environ.get("EP_PLAYBACK_DB_SOURCE", "/emby-data/playback_reporting.db"))
DESTINATION = Path(
    os.environ.get(
        "EP_PLAYBACK_DB_SNAPSHOT",
        "/workspace/data/playback-reporting.snapshot.db",
    )
)
SIGNATURE_PATH = DESTINATION.with_suffix(DESTINATION.suffix + ".signature")
LOCK_PATH = DESTINATION.with_suffix(DESTINATION.suffix + ".lock")
RUN_USER = "embyuser"
MAX_ATTEMPTS = 5


def _log(message: str, *, quiet: bool = False) -> None:
    if not quiet:
        print(f"[播放库快照] {message}", flush=True)


def _source_signature() -> tuple[tuple[str, int, int] | None, ...]:
    signature = []
    for path in (SOURCE, Path(f"{SOURCE}-wal")):
        try:
            stat = path.stat()
        except FileNotFoundError:
            signature.append(None)
        else:
            signature.append((str(path), stat.st_size, stat.st_mtime_ns))
    return tuple(signature)


def _cached_signature() -> str | None:
    try:
        return SIGNATURE_PATH.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return None


def _write_signature(signature: tuple[tuple[str, int, int] | None, ...]) -> None:
    temp_path = SIGNATURE_PATH.with_suffix(".signature.tmp")
    temp_path.write_text(repr(signature), encoding="utf-8")
    temp_path.chmod(0o600)
    os.replace(temp_path, SIGNATURE_PATH)


def _copy_source(temp_db: Path) -> None:
    shutil.copyfile(SOURCE, temp_db)
    source_wal = Path(f"{SOURCE}-wal")
    if source_wal.exists():
        shutil.copyfile(source_wal, Path(f"{temp_db}-wal"))


def _prepare_copy(temp_db: Path) -> int:
    connection = sqlite3.connect(temp_db, timeout=15)
    try:
        quick_check = connection.execute("PRAGMA quick_check").fetchone()
        if not quick_check or quick_check[0] != "ok":
            raise RuntimeError(f"quick_check={quick_check!r}")
        connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        journal_mode = connection.execute("PRAGMA journal_mode=DELETE").fetchone()
        if not journal_mode or str(journal_mode[0]).lower() != "delete":
            raise RuntimeError(f"journal_mode={journal_mode!r}")
        connection.commit()
        quick_check = connection.execute("PRAGMA quick_check").fetchone()
        if not quick_check or quick_check[0] != "ok":
            raise RuntimeError(f"post_copy_quick_check={quick_check!r}")
        count = int(
            connection.execute("SELECT COUNT(*) FROM PlaybackActivity").fetchone()[0]
        )
        return count
    finally:
        connection.close()


def snapshot_once(*, quiet: bool = False) -> int:
    if not SOURCE.is_file():
        raise FileNotFoundError(f"播放数据库不存在: {SOURCE}")

    user = pwd.getpwnam(RUN_USER)
    DESTINATION.parent.mkdir(parents=True, exist_ok=True)
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)

    with LOCK_PATH.open("a", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        current_signature = _source_signature()
        if DESTINATION.is_file() and _cached_signature() == repr(current_signature):
            _log("源数据库无变化，跳过更新", quiet=quiet)
            return -1

        last_error: Exception | None = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            before = _source_signature()
            with tempfile.TemporaryDirectory(
                prefix=".playback-snapshot-", dir=DESTINATION.parent
            ) as temp_dir:
                temp_db = Path(temp_dir) / "playback_reporting.db"
                try:
                    _copy_source(temp_db)
                    after = _source_signature()
                    if before != after:
                        raise RuntimeError("复制期间源数据库发生变化")
                    count = _prepare_copy(temp_db)
                    os.chown(temp_db, user.pw_uid, user.pw_gid)
                    os.chmod(temp_db, 0o600)
                    os.replace(temp_db, DESTINATION)
                    _write_signature(after)
                    for suffix in ("-wal", "-shm"):
                        try:
                            Path(f"{DESTINATION}{suffix}").unlink()
                        except FileNotFoundError:
                            pass
                    _log(
                        f"已更新，PlaybackActivity {count} 条，来源 {SOURCE}",
                        quiet=quiet,
                    )
                    return count
                except Exception as exc:
                    last_error = exc
                    if attempt < MAX_ATTEMPTS:
                        time.sleep(min(attempt, 3))

        raise RuntimeError(f"连续 {MAX_ATTEMPTS} 次生成快照失败") from last_error


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()
    try:
        snapshot_once(quiet=args.quiet)
        return 0
    except Exception as exc:
        if not args.quiet:
            print(f"[播放库快照] 更新失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
