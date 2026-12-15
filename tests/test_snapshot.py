"""Only temporary synthetic databases. No client or user data required."""

import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import zstandard

from engine import snapshot
from engine.group_query import TZ, QueryError, plain_body, query
from panel import server

GROUP = "Synthetic room"
NOW = datetime(2024, 1, 2, 10, 30, tzinfo=TZ)
BEGIN = int(datetime(2024, 1, 1, tzinfo=TZ).timestamp())


class VaultTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.root = self.base / "fixture"
        self.root.mkdir()
        for name in ("find_image_file", "find_video_file"):
            mock = patch.object(server.engine, name, return_value=(None, None))
            mock.start()
            self.addCleanup(mock.stop)
        self.client = server.app.test_client()
        self.pin(self.root)
        for name in ("contact", "message", "session"):
            (self.root / name).mkdir()
        self.key = "fiction@chatroom"
        self.table = "Msg_" + hashlib.md5(self.key.encode()).hexdigest()
        self.contact = self.root / "contact/contact.db"
        self.run_sql(
            self.contact,
            "CREATE TABLE contact(username TEXT,nick_name TEXT,remark TEXT, alias TEXT)",
        )
        for key in (self.key, "private"):
            self.run_sql(
                self.contact, "INSERT INTO contact VALUES (?,?,?,NULL)", (key, GROUP, "别名")
            )
        session = self.root / "session/session.db"
        self.run_sql(session, "CREATE TABLE SessionTable(username TEXT,last_timestamp INTEGER)")
        self.run_sql(session, "INSERT INTO SessionTable VALUES (?,?)", (self.key, BEGIN + 100))
        for i in (0, 1):
            file = self.root / f"message/message_{i}.db"
            self.run_sql(file, "CREATE TABLE Name2Id(user_name TEXT)")
            self.run_sql(file, "INSERT INTO Name2Id VALUES ('friend')")
            self.run_sql(
                file,
                f"""CREATE TABLE {self.table}(local_id INTEGER PRIMARY KEY,
                    create_time INTEGER,local_type INTEGER,real_sender_id INTEGER,message_content BLOB)""",
            )
            self.add(i, 1, BEGIN, 1, "friend:\n第" + str(i) + "条")
        self.add(0, 2, BEGIN - 1, 1, "范围外")
        self.add(1, 2, BEGIN + 1, 3, "附件")
        self.add(1, 3, BEGIN + 2, 1, b"\x28\xb5\x2f\xfdBAD")
        self.add(1, 4, BEGIN + 3, 1, "<xml/>")

    def run_sql(self, path, sql, args=()):
        c = sqlite3.connect(path)
        with c:
            c.execute(sql, args)
        c.close()

    def add(self, i, ident, ts, kind, body):
        self.run_sql(
            self.root / f"message/message_{i}.db",
            f"INSERT INTO {self.table} VALUES (?,?,?,1,?)",
            (ident, ts, kind, body),
        )

    def query(self, **kwargs):
        return query(self.root, GROUP, "本周", now=NOW, **kwargs)

    def test_snapshot_replaced(self):
        r = self.query()
        self.assertEqual((r["indexed_count"], r["readable_text_count"]), (5, 2))
        self.assertNotIn("rows", r)
        self.assertTrue(any("漏读" in w for w in r["warnings"]))
        page = self.query(text=True, size=1)
        tail = self.query(text=True, cursor=page["next_cursor"])
        self.assertEqual(
            [x[-1] for x in page["rows"] + tail["rows"]], ["第0条", "第1条", None, None, None]
        )
        self.add(0, 3, BEGIN + 100, 1, "新增")
        with self.assertRaises(QueryError):
            self.query(text=True, cursor=page["next_cursor"])
        after = self.query(text=True)
        self.assertEqual(after["indexed_count"], 6)
        self.assertEqual(after["rows"][-1][-1], "新增")
        self.assertFalse(any("漏读" in w for w in after["warnings"]))

    def test_stale_and_unknown(self):
        r = query(self.root, GROUP, "今天", now=NOW)
        self.assertEqual(r["status"], "unknown_coverage")
        self.assertIsNone(r["indexed_count"])
        (self.root / "manifest.json").write_text(
            json.dumps({"snapshot_at": "2024-01-01T22:00:00+08:00"})
        )
        r = query(self.root, GROUP, "今天", now=NOW, text=True)
        self.assertEqual(r["status"], "out_of_coverage")
        self.assertNotIn("rows", r)
        self.assertEqual(self.query()["status"], "partial")

    def test_duplicate_and_no_private(self):
        self.run_sql(
            self.contact, "INSERT INTO contact VALUES ('dup@chatroom',?,NULL,NULL)", (GROUP,)
        )
        self.assertEqual(self.query(text=True)["status"], "ambiguous")
        self.run_sql(self.contact, "DELETE FROM contact WHERE username!='private'")
        with self.assertRaises(QueryError):
            self.query()

    def test_missing_shard(self):
        (self.root / "message/message_0.db").unlink()
        with self.assertRaises(QueryError):
            self.query()

    def test_reject_unstable_shards(self):
        file = self.root / "message/message_1.db"
        journal = Path(str(file) + "-wal")
        journal.touch()
        with self.assertRaises(QueryError):
            self.query()
        journal.unlink()
        file.rename(file.with_name("elsewhere"))
        file.symlink_to("elsewhere")
        with self.assertRaises(QueryError):
            self.query()

    def pin(self, source):
        for obj, name in [(server, "DEFAULT_DECRYPTED_DIR"), (server.engine, "DECRYPTED_DIR")]:
            change = patch.object(obj, name, source)
            change.start()
            self.addCleanup(change.stop)

    def publish(self, day):
        folder = self.base / day
        shutil.copytree(self.root, folder / "databases")
        (folder / "manifest.json").write_text(json.dumps({"snapshot_at": day + "T18:00:00+08:00"}))
        link = self.base / "next"
        link.symlink_to(day)
        link.replace(self.base / "latest")
        return self.base / "latest/databases"

    def test_live_pointer_and_stale_page(self):
        src = self.publish("2024-01-01")
        self.pin(src)
        page = query(src, GROUP, "本周", now=NOW, text=True, size=1)
        self.assertEqual(page["status"], "partial")
        prev = self.client.post("/api/sync").get_json()
        self.assertEqual(prev["revision"], page["revision"])
        self.add(1, 9, BEGIN + 86400, 1, "new")
        self.publish("2024-01-02")
        new = self.client.post("/api/sync").get_json()
        self.assertNotEqual(prev["revision"], new["revision"])
        with self.assertRaises(QueryError):
            query(src, GROUP, "本周", now=NOW, text=True, cursor=page["next_cursor"])
        current = query(src, GROUP, "本周", now=NOW, text=True)
        self.assertEqual(current["status"], "indexed")
        self.assertEqual(current["rows"][-1][-1], "new")
        self.assertEqual(current["indexed_count"], 6)
        self.assertEqual(current["revision"], new["revision"])

    def test_change_while_reading(self):
        src = self.publish("2024-01-01")
        from engine import group_query

        read = group_query.collect

        def switch(*args):
            result = read(*args)
            self.publish("2024-01-02")
            return result

        with (
            patch.object(group_query, "collect", side_effect=switch),
            self.assertRaises(QueryError),
        ):
            query(src, GROUP, "本周", now=NOW, text=True)

    def test_escape_or_missing_manifest(self):
        src = self.publish("2024-01-01")
        (self.base / "2024-01-01/manifest.json").unlink()
        with self.assertRaises(OSError):
            snapshot.inspect(src)
        src.parent.unlink()
        src.parent.symlink_to("../other")
        with self.assertRaises(QueryError):
            snapshot.inspect(src)

    def test_text_and_identity(self):
        compressed = zstandard.ZstdCompressor().compress(b"friend:\ncompressed")
        self.add(1, 7, BEGIN + 4, 1, compressed)
        out = self.query(text=True)
        self.assertEqual(out["rows"][-1][-1], "compressed")
        self.assertNotIn("friend", json.dumps(out))
        self.assertNotIn("compressed", json.dumps(self.query()))
        with self.assertRaises(QueryError):
            query(self.root, "%", now=NOW)

    def test_reject_truncated_and_oversize_frames(self):
        for known in (True, False):
            encoder = zstandard.ZstdCompressor(write_checksum=True, write_content_size=known)
            frame = encoder.compress(b"message")
            self.assertEqual(plain_body(frame, None), "message")
            self.assertIsNone(plain_body(frame[:-1], None))
            self.assertIsNone(plain_body(frame + frame, None))
            self.assertIsNone(plain_body(encoder.compress(b"x" * 1_000_001), None))

    def test_missing_conversation_table(self):
        result = self.client.post(
            "/api/run/group-digest",
            json={
                "usernames": ["absent@chatroom"],
                "start_date": "2024-01-01",
                "end_date": "2024-01-02",
            },
        )
        self.assertEqual(result.status_code, 409)
        self.assertNotIn("total_messages", result.get_json())

    def test_panel_range(self):
        start = int(datetime(2024, 1, 8).timestamp())
        stop = int(datetime(2024, 1, 9).timestamp())
        with sqlite3.connect(self.root / "message/message_0.db") as db:
            db.executemany(
                f"INSERT INTO {self.table} VALUES (?,?,1,1,'sample')",
                [(i + 100, start) for i in range(1505)] + [(2000, stop), (2001, stop + 86400)],
            )
        db.close()
        result = self.client.post(
            "/api/run/info-export",
            json={"usernames": [self.key], "start_date": "2024-01-08", "end_date": "2024-01-09"},
        )
        self.assertEqual(result.status_code, 200)
        data = result.get_json()
        self.assertEqual(data["total_messages"], 1506)
        self.assertEqual(data["sections"][0]["preview"][-1]["local_id"], 2000)
        self.assertEqual(result.headers["X-Snapshot-At"], "unknown")

    def test_panel_rejects_outside_dates(self):
        self.pin(self.publish("2024-01-01"))
        result = self.client.post(
            "/api/run/group-digest",
            json={"usernames": [self.key], "start_date": "2024-01-08", "end_date": "2024-01-09"},
        )
        self.assertEqual(result.status_code, 409)
        self.assertNotIn("total_messages", result.get_json())

    def test_export_requires_preview_revision_and_preserves_old_folder(self):
        self.pin(self.publish("2024-01-01"))
        data = {"usernames": [self.key], "start_date": "2024-01-01", "end_date": "2024-01-01"}
        preview = self.client.post("/api/run/info-export", json=data)
        headers = {"X-Snapshot-Revision": preview.headers["X-Snapshot-Revision"]}
        with patch.object(server, "OUTPUT_DIR", self.base / "output"):
            url = "/api/export/info-to-folder"
            first = self.client.post(url, json=data, headers=headers)
            saved = Path(first.get_json()["path"]) / "对话备份.md"
            self.assertIn("2024-01-01T18:00:00+08:00", saved.read_text(encoding="utf-8"))
            second = self.client.post(url, json=data, headers=headers)
            self.assertNotEqual(first.get_json()["path"], second.get_json()["path"])
            self.publish("2024-01-02")
            for route in [url, "/api/export/group-digest"]:
                result = self.client.post(route, json=data, headers=headers)
                self.assertEqual(result.status_code, 409)
            self.assertTrue(saved.is_file())
            self.assertEqual(len(list(server.OUTPUT_DIR.iterdir())), 2)

    def test_status_is_read_only_and_never_runs_commands(self):
        with (
            patch.dict(os.environ, {"VLC_DECRYPT_CMD": "do-not-execute"}),
            patch.object(server.subprocess, "run") as run,
        ):
            before = snapshot.inspect(self.root)
            status = self.client.post("/api/sync").get_json()
            self.assertFalse(status["live_sync"])
            self.assertEqual(status["status"], "snapshot_checked")
            self.assertEqual(status["revision"], before.revision)
            self.assertEqual(snapshot.inspect(self.root), before)
            self.assertNotIn(str(self.root), json.dumps(status))
            (self.root / "message/message_1.db-wal").touch()
            fail = self.client.post("/api/sync")
            self.assertEqual(fail.status_code, 409)
            self.assertFalse(fail.get_json()["ok"])
            run.assert_not_called()
