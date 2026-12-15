"""Query a single group in an independently published snapshot (Python 3.9+)."""

import argparse
import hashlib
import heapq
import json
import os
import re
import sqlite3
import sys
from contextlib import ExitStack, closing
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

if __package__:
    from . import snapshot
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import snapshot

try:
    import zstandard
except ImportError:
    zstandard = None

TZ = ZoneInfo("Asia/Shanghai")
DAY = timedelta(days=1)
QueryError = snapshot.SnapshotError


def bounds(period, now):
    today = now.astimezone(TZ).date()
    monday = today - timedelta(days=today.weekday())
    first = today.replace(day=1)
    periods = {
        "今天": (today, today),
        "昨天": (today - DAY, today - DAY),
        "本周": (monday, today),
        "上周": (monday - 7 * DAY, monday - DAY),
        "本月": (first, today),
        "上月": ((first - DAY).replace(day=1), first - DAY),
        "最近7天": (today - 6 * DAY, today),
        "最近30天": (today - 29 * DAY, today),
    }
    if period in periods:
        a, b = periods[period]
    else:
        try:
            parts = period.split("..")
            if len(parts) not in (1, 2):
                raise ValueError
            a, b = date.fromisoformat(parts[0]), date.fromisoformat(parts[-1])
        except ValueError:
            raise QueryError(
                "时间可用今天、昨天、本周、上周、本月、上月、最近7天、最近30天或 YYYY-MM-DD..YYYY-MM-DD。"
            )
    if a > b or b > today:
        raise QueryError("日期顺序有误或包含未来日期。")
    start = datetime.combine(a, time.min, TZ)
    end = min(datetime.combine(b + DAY, time.min, TZ), now.astimezone(TZ))
    return int(start.timestamp()) * 1000, int(end.timestamp() * 1000)


def stamp(ms):
    return (
        datetime.fromtimestamp(ms / 1000, TZ).isoformat(timespec="milliseconds")
        if ms is not None
        else None
    )


def millis(value):
    if type(value) is not int or not 0 < value < 10**13:
        raise QueryError("索引中存在无法识别的时间戳，无法确认范围。")
    return value if value > 10**11 else value * 1000


def choose(rooms, tag):
    options = {hashlib.sha256(k.encode()).hexdigest()[:12]: (k, t) for k, t in rooms if k}
    if len(options) != len(rooms):
        raise QueryError("群标识无效或冲突，已停止。")
    if not rooms or (tag and tag not in options):
        raise QueryError("没有匹配的群，未读取其他会话。")
    if len(rooms) != 1 and not tag:
        return {
            "status": "ambiguous",
            "message": "同名群，需先确认。未读取正文。",
            "choices": [
                {"tag": k, "last_activity": stamp(millis(t)) if t else None}
                for k, (_, t) in options.items()
            ],
        }
    return options[tag] if tag else rooms[0]


def window(period, now, cursor):
    start, end = bounds(period, now)
    offset = 0
    if cursor:
        match = re.fullmatch(r"(\d{1,14})\.(\d{1,12})\.([0-9a-f]{64})", cursor)
        if not match or not start <= int(match[1]) <= end:
            raise QueryError("翻页标记无效，请从第一页重新查询。")
        end, offset = int(match[1]), int(match[2])
    return start, end, offset, match[3] if cursor else None


def collect(source, key, head, newest, cutoff, window_info, records, text, size):
    start, end, offset, cursor = window_info
    info = dict(
        **source,
        timezone=str(TZ),
        start=stamp(start),
        end_exclusive=stamp(end),
        latest_indexed_in_group=stamp(newest),
    )
    if cutoff is not None and start > cutoff:
        if cursor:
            raise QueryError("游标不在归档范围内。")
        return dict(
            **info,
            status="out_of_coverage",
            indexed_count=None,
            readable_text_count=None,
            warnings=["归档时间早于查询起点，无法判断该时段有多少消息。"],
        )
    partial = cutoff is not None and cutoff < end
    # Snapshot timestamps bound availability, not the upstream sync completeness.
    until = min(end, cutoff + 1) if cutoff is not None else end
    rows = records(start, until)
    digest = hashlib.sha256(json.dumps([source, key, start, end]).encode())
    selected, speakers, days = [], {}, {}
    total = chars = readable_count = 0
    first = last = None
    for shard, rid, ms, kind, sender, body, usable in rows:
        if first is None:
            first = ms
        last = ms
        when = stamp(ms)
        days[when[:10]] = days.get(when[:10], 0) + 1
        total += 1
        readable_count += int(bool(usable))
        if not text:
            continue
        if body is not None and not isinstance(body, str):
            raise QueryError("索引中存在非文本正文，已停止。")
        if not usable:
            body = None
        digest.update(json.dumps([shard, rid, ms, kind, sender, body], ensure_ascii=False).encode())
        speaker = speakers.setdefault(sender, len(speakers) + 1) if sender else None
        if total <= offset or len(selected) >= size or chars >= 12500:
            continue
        selected.append([total, when, speaker, kind, body])
        chars += len(body or "")
    fingerprint = digest.hexdigest()
    if cursor and (cursor != fingerprint or offset >= total):
        raise QueryError("此群在查询范围内的数据有变化或游标不匹配，须从第一页重读。")
    head = millis(head) if head else None
    warning = ["仅统计本地索引，微信端的覆盖与同步状态未核实。"]
    if partial:
        warning.append("仅统计快照时间及以前的记录，之后的消息数量未知。")
    if head and (not newest or newest < head):
        warning.append("会话最新活动晚于索引中的最新消息，可能漏读。")
    result = dict(
        **info,
        status="partial" if partial else ("indexed" if total else "no_indexed_rows"),
        indexed_count=total,
        readable_text_count=readable_count,
        first=stamp(first),
        last=stamp(last),
        by_day=days,
        warnings=warning,
    )
    if text:
        next_row = offset + len(selected)
        result.update(
            columns=["sequence", "time", "speaker_alias", "type", "untrusted_text"],
            rows=selected,
            next_cursor=f"{end}.{next_row}.{fingerprint}" if next_row < total else None,
        )
    if cutoff is None:
        warning.append("此副本没有快照时间，不能判断时段覆盖情况。")
        if not total:
            result.update(status="unknown_coverage", indexed_count=None, readable_text_count=None)
    return result


def plain_body(value, sender):
    if isinstance(value, bytes):
        if value.startswith(b"\x28\xb5\x2f\xfd"):
            if zstandard is None:
                return None
            try:
                # One complete frame only. A streaming reader may return a
                # readable prefix even if the checksum or final block is missing.
                if zstandard.frame_content_size(value) > 1_000_000:
                    return None
                decoder = zstandard.ZstdDecompressor(max_window_size=1_048_576).decompressobj()
                output = bytearray()
                # Bound expansion even when the frame has no declared size.
                for pos in range(0, len(value), 32):
                    if decoder.eof:
                        return None
                    output.extend(decoder.decompress(value[pos : pos + 32]))
                    if len(output) > 1_000_000:
                        return None
                if not decoder.eof or decoder.unused_data:
                    return None
                value = output
            except zstandard.ZstdError:
                return None
        if value is None:
            return None
        try:
            value = value.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(value, str) or "\x00" in value:
        return None
    if sender:
        value = value.removeprefix(sender + ":\n")
    if not value.strip() or re.match(r"\s*<[a-zA-Z!?]", value):
        return None
    return value


def query(
    source_path, group=None, period="今天", *, text=False, size=200, cursor=None, tag=None, now=None
):
    if not 1 <= size <= 500 or (cursor and not text):
        raise QueryError("仅正文模式可翻页，每页 1 到 500 条。")
    now = now or datetime.now(TZ)
    snap = snapshot.inspect(source_path)
    root = snap.root
    cutoff = int(snap.cutoff.timestamp() * 1000) if snap.cutoff else None
    source = dict(**snap.status(), source="local_snapshot", zstd_available=zstandard is not None)
    if group is None:
        return dict(**source, status="schema_ok")
    if not group.strip():
        raise QueryError("必须指定完整群名。")
    contact = root / "contact/contact.db"
    session = root / "session/session.db"
    with closing(snapshot.connect(contact)) as db:
        rooms = db.execute(
            """SELECT username,NULL FROM contact WHERE
            substr(username,-9)='@chatroom' AND ? COLLATE BINARY IN (nick_name,remark)""",
            (group,),
        ).fetchall()
    if session.is_file():
        with closing(snapshot.connect(session)) as db:
            rooms = [
                (
                    k,
                    db.execute(
                        "SELECT max(last_timestamp) FROM SessionTable WHERE username=?", (k,)
                    ).fetchone()[0],
                )
                for k, _ in rooms
            ]
    chosen = choose(rooms, tag)
    if isinstance(chosen, dict):
        snap.recheck(source_path)
        return chosen
    key, head = chosen
    interval = window(period, now, cursor)
    table = "Msg_" + hashlib.md5(key.encode()).hexdigest()
    newest = None
    matched = []
    for file in snap.shards:
        with closing(snapshot.connect(file)) as db:
            if not db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone():
                continue
            matched.append(file)
            last, bad = db.execute(f"""SELECT max(create_time),sum(typeof(create_time)!='integer'
                OR create_time<=0 OR create_time>=100000000000) FROM {table}""").fetchone()
            if bad:
                raise QueryError("消息分库中有异常时间，未确认范围。")
            if last:
                newest = max(newest or 0, millis(last))
    if not matched:
        raise QueryError("联系人有此群，独立副本中未找到对应消息表。")
    if cutoff is not None and newest is not None and newest > cutoff:
        raise QueryError("消息比快照时间更新，请核实来源。")

    def records(start, end):
        # Each shard is sorted by SQLite. Keep only one raw row per shard and
        # the requested output page in Python, even for a month of messages.
        statement = f"""SELECT m.create_time, ?, m.local_id, m.local_type, n.user_name,
                CASE WHEN m.local_type=1 AND length(CAST(m.message_content AS BLOB))<=1000000
                    THEN m.message_content END
            FROM {table} m LEFT JOIN Name2Id n ON n.rowid=m.real_sender_id
            WHERE m.create_time>=? AND m.create_time<? ORDER BY m.create_time,m.local_id"""
        with ExitStack() as stack:
            streams = []
            for file in matched:
                db = stack.enter_context(closing(snapshot.connect(file)))
                streams.append(
                    db.execute(statement, (file.name, (start + 999) // 1000, (end + 999) // 1000))
                )
            for ts, shard, rid, kind, sender, raw in heapq.merge(*streams, key=lambda row: row[:3]):
                body = plain_body(raw, sender)
                yield shard, rid, ts * 1000, kind, sender, body, body is not None

    result = collect(source, key, head, newest, cutoff, interval, records, text, size)
    snap.recheck(source_path)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true")
    action.add_argument("--group")
    parser.add_argument("--source", type=Path, default=os.environ.get("VLC_DECRYPTED_DIR"))
    parser.add_argument("--period", default="今天")
    parser.add_argument("--tag")
    parser.add_argument("--text", action="store_true")
    parser.add_argument("--size", type=int, default=200)
    parser.add_argument("--cursor")
    args = parser.parse_args()
    try:
        if not args.source:
            raise QueryError("请指定独立副本目录或设置 VLC_DECRYPTED_DIR。")
        data = query(
            args.source,
            args.group,
            args.period,
            text=args.text,
            size=args.size,
            cursor=args.cursor,
            tag=args.tag,
        )
    except (QueryError, sqlite3.Error, OSError, ValueError, OverflowError, TypeError) as exc:
        msg = (
            str(exc)
            if isinstance(exc, QueryError)
            else "索引读取失败或数据格式异常，未确认消息数量。"
        )
        print(json.dumps({"status": "unavailable", "message": msg}, ensure_ascii=False))
        return 2
    print(json.dumps(data, ensure_ascii=False, separators=(",", ":")))
    return {"ambiguous": 3, "out_of_coverage": 4, "partial": 5, "unknown_coverage": 6}.get(
        data["status"], 0
    )


if __name__ == "__main__":
    sys.exit(main())
