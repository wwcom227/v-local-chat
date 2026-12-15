"""Read a published local SQLite snapshot. Never starts an export or opens a client."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path


class SnapshotError(Exception):
    pass


def connect(path):
    _check_path(path)
    con = sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    con.execute("PRAGMA trusted_schema=OFF")
    con.execute("PRAGMA query_only=ON")
    con.execute("PRAGMA temp_store=MEMORY")
    return con


def _check_path(path):
    for part in reversed([path, *path.parents]):
        name = part.name.casefold()
        if (
            "com.tencent.xinwechat" in name
            or name in {"xwechat_files", "wechat_files", "db_storage"}
            or part.is_symlink()
        ):
            raise SnapshotError("只支持独立本地副本，路径中有未核对的链接或客户端目录。")


def _resolve(source):
    path = Path(os.path.abspath(Path(source).expanduser()))
    # System aliases on macOS, including temporary test directories.
    if path.parts[1:2] in (("var",), ("tmp",)):
        prefix = Path("/") / path.parts[1]
        if prefix.is_symlink() and prefix.resolve() == Path("/private") / prefix.name:
            path = Path("/private") / path.relative_to("/")
    published = path.name == "databases" and path.parent.name == "latest"
    if published:
        _check_path(path.parent.parent)
        if not path.parent.is_symlink():
            raise SnapshotError("latest 应为同级日期目录的相对链接。")
        target = os.readlink(path.parent)
        if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", target):
            raise SnapshotError("latest 未指向同级日期目录。")
        date.fromisoformat(target)
        path = path.parent.parent / target / "databases"
    _check_path(path)
    return path, published


def _stat(path):
    _check_path(path)
    info = path.stat()
    if not path.is_file():
        raise SnapshotError("副本缺少常规文件。")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _inventory(source):
    root, published = _resolve(source)
    manifest = (root.parent if root.name == "databases" else root) / "manifest.json"
    signature = []
    cutoff = None
    if published or os.path.lexists(manifest):
        info = _stat(manifest)
        if info[2] > 65536:
            raise SnapshotError("快照清单过大。")
        signature.append(("manifest", info))
        meta = json.loads(manifest.read_text(encoding="utf-8"))
        value = meta.get("snapshot_at") if isinstance(meta, dict) else None
        if not isinstance(value, str):
            raise SnapshotError("缺少快照时间。")
        cutoff = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if cutoff.tzinfo is None or cutoff > datetime.now().astimezone():
            raise SnapshotError("快照时间缺少时区或晚于现在。")
        if published and cutoff.date().isoformat() != root.parent.name:
            raise SnapshotError("快照日期与发布目录不一致。")
    folder = root / "message"
    _check_path(folder)
    names = {p.name for p in folder.iterdir() if re.fullmatch(r"message_[0-9]+\.db", p.name)}
    shards = tuple(folder / f"message_{i}.db" for i in range(len(names)))
    if not names or names != {p.name for p in shards}:
        raise SnapshotError("消息分库缺失或编号不连续。")
    session = root / "session/session.db"
    _check_path(session)
    files = [root / "contact/contact.db", *shards]
    if os.path.lexists(session):
        files.append(session)
    for path in files:
        signature.append((path.name, _stat(path)))
        if any(os.path.lexists(str(path) + ext) for ext in ("-wal", "-shm", "-journal")):
            raise SnapshotError("副本仍有数据库日志，请等待独立快照发布完成。")
    revision = hashlib.sha256(repr((root, signature)).encode()).hexdigest()
    return Snapshot(root, shards, cutoff, revision)


@dataclass(frozen=True)
class Snapshot:
    root: Path
    shards: tuple
    cutoff: datetime | None
    revision: str

    def status(self):
        return {
            "snapshot_at": self.cutoff.isoformat() if self.cutoff else None,
            "revision": self.revision,
            "shards": len(self.shards),
            "live_sync": False,
            "coverage_verified": False,
        }

    def recheck(self, source):
        if _inventory(source) != self:
            raise SnapshotError("读取期间副本已变化，请重新查询。")


def inspect(source):
    snap = _inventory(source)
    with closing(connect(snap.root / "contact/contact.db")) as db:
        db.execute("SELECT username, nick_name, remark FROM contact LIMIT 0")
    for path in snap.shards:
        with closing(connect(path)) as db:
            db.execute("SELECT user_name FROM Name2Id LIMIT 0")
    snap.recheck(source)
    return snap
