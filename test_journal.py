"""Isolated stores and actual loopback HTTP only. Never read user configuration."""
from contextlib import ExitStack, closing
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
import time
from unittest.mock import patch
from meshlib import state, daemon
from pathlib import Path
import random
import tempfile
import threading
import subprocess
import sys
import unittest
from urllib.parse import parse_qs, urlsplit

from meshlib import adapter, journal, replica, transport

LOCAL = transport.LOCAL
TOKEN = "fixture" * 6


def row(key, version=1, text=None):
    return dict(id=str(key), updatedAt=f"2026-01-01T00:00:{version:02d}.000Z", text=text or str(key))


def data(*rows):
    return {"memories": list(rows)}


class Memory:
    def __init__(self):
        self.records = {}
        self.posts = self.exports = 0
        self.fail = None
        self.limit = 5000
        self.lock = threading.Lock()

    def write(self, page):
        n = 0
        for scope, rows in page.items():
            for item in rows:
                key, ts, digest = journal.describe(scope, item)
                if key not in self.records or self.records[key][0] < ts:
                    self.records[key] = (ts, digest, scope, item)
                    n += 1
        return n

    def __call__(self, host, route, body=None):
        assert host == LOCAL
        with self.lock:
            if body is not None:
                assert route == "receive"
                self.posts += 1
                fail, self.fail = self.fail, None
                if fail == "before":
                    raise TimeoutError
                if fail == "reject":
                    return {"success": True, "accepted": 0}
                accepted = self.write(body)
                if fail == "after":
                    raise TimeoutError
                return {"success": True, "accepted": accepted}
            self.exports += 1
            assert route.startswith("export?")
            query = parse_qs(urlsplit(route).query)
            start = int(query.get("cursor", [0])[0])
            rows = [v for k, v in sorted(self.records.items())
                    if v[3].get("updatedAt", v[3].get("createdAt")) > query["since"][0]]
            page = {s: [] for s in adapter.SCOPES}
            for _, _, scope, value in rows[start:start+self.limit]:
                page[scope].append(value)
            if start + self.limit < len(rows):
                page["nextCursor"] = str(start + self.limit)
            return page


class Suite(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.nodes, self.apps = {}, {}
        for node in "abcd":
            self.add(node)

    def add(self, name, retain=50000):
        app = self.apps.setdefault(name, Memory())
        j = self.nodes[name] = journal.Journal(self.root / name, app, retain)
        self.addCleanup(j.close)
        while not j.scan_page(True):
            pass
        return j

    def publish(self, name, payload):
        self.apps[name].write(payload)
        return self.nodes[name].ingest(payload)

    def pull(self, dest="b", source="a", **kw):
        return replica.pull(self.nodes[dest], source, lambda m: replica.serve(self.nodes[source], m), **kw)

    def test_idle_one_probe(self):
        self.pull()
        calls = []
        def remote(msg):
            calls.append(msg["op"])
            return replica.serve(self.nodes["a"], msg)
        replica.pull(self.nodes["b"], "a", remote)
        self.assertEqual(calls, ["head"])
        self.assertEqual(self.apps["b"].exports, 1)

    def test_restart_between_pages(self):
        self.pull()
        self.publish("a", data(*(row(i) for i in range(250))))
        self.assertEqual(self.pull(pages=1)["seq"], 64)
        self.nodes["b"].close()
        self.add("b")
        self.assertEqual(self.pull()["received"], 186)
        self.assertEqual(len(self.apps["b"].records), 250)

    def test_failure_before_and_after_write(self):
        self.pull()
        for i, error in enumerate(("before", "after", "reject")):
            self.publish("a", data(row(i)))
            self.apps["b"].fail = error
            with self.assertRaises((TimeoutError, transport.Failure)):
                self.pull()
            self.assertEqual(self.nodes["b"].offset("a")[1], i)
            self.assertEqual(self.pull()["seq"], i+1)
        self.assertEqual(len(self.apps["b"].records), 3)

    def test_missing_sequence(self):
        self.pull()
        self.publish("a", data(row("1"),row("2")))
        def broken(msg):
            reply = replica.serve(self.nodes["a"], msg)
            if "changes" in reply:
                reply["changes"].pop(0)
            return reply
        with self.assertRaises(transport.Failure):
            replica.pull(self.nodes["b"], "a", broken)
        self.assertEqual(self.nodes["b"].offset("a")[1], 0)
        self.assertEqual(self.pull()["seq"], 2)

    def test_compaction_and_epoch(self):
        self.pull()
        self.nodes["a"].retain = 2
        self.publish("a", data(*(row(i) for i in range(8))))
        self.assertTrue(self.pull()["reset"])
        self.assertEqual(len(self.apps["b"].records), 8)
        other = self.add("replacement")
        self.publish("replacement", data(row("other")))
        self.nodes["a"] = other
        self.assertTrue(self.pull()["reset"])
        self.assertEqual(len(self.apps["b"].records), 9)

    def test_missing_local_after_confirm(self):
        self.publish("a", data(row(1)))
        self.pull()
        self.apps["b"].records.clear()
        self.nodes["b"].scan_page(True)
        self.assertEqual(self.pull()["received"], 1)
        self.assertEqual(self.apps["a"].records, self.apps["b"].records)

    def test_sse_gap_and_historical_late_write(self):
        self.pull()
        a = self.nodes["a"]
        self.apps["a"].write(data(row("old")))
        a.scan_page(False)
        self.assertEqual(self.pull()["received"], 0)
        a.scan_page(True)
        self.assertEqual(self.pull()["received"], 1)

    def test_all_scopes(self):
        stamp = row(1)["updatedAt"]
        page = {k:[row(k)] for k in adapter.SCOPES[:4]}
        page["relations"] = [dict(sourceId="s",targetId="t",type="link",createdAt=stamp)]
        page["graphNodes"] = [dict(row(9), type="node",name="n",properties={})]
        page["graphEdges"] = [dict(id="e",type="edge",sourceNodeId="s",targetNodeId="t",createdAt=stamp)]
        self.publish("a", page)
        self.assertEqual(self.pull()["received"], 7)
        self.assertEqual(self.apps["b"].records, self.apps["a"].records)

    def test_conflicts(self):
        self.publish("a", data(row(1,text="one")))
        self.publish("b", data(row(1,text="two")))
        self.assertEqual(self.pull()["conflicts"], 1)
        self.assertEqual(self.apps["b"].posts, 0)
        self.publish("a", data(row(1,2)))
        self.assertEqual(self.pull()["received"], 1)

    def test_snapshot_race(self):
        self.publish("a", data(row(1)))
        def race(msg):
            result = replica.serve(self.nodes["a"],msg)
            if msg["op"] == "manifest":
                self.publish("a",data(row(2)))
            return result
        replica.pull(self.nodes["b"], "a", race)
        self.pull()
        self.assertEqual(self.apps["a"].records, self.apps["b"].records)

    def test_superseded_sequence(self):
        self.pull()
        for i in range(1,11):
            self.publish("a", data(row("x",i)))
        result = self.pull()
        self.assertEqual((result["received"],result["seq"]), (1,10))
        self.assertEqual(self.apps["b"].records, self.apps["a"].records)

    def test_damaged_manifest_never_acked(self):
        self.publish("a", data(row("x")))
        def damaged(msg):
            result = replica.serve(self.nodes["a"], msg)
            if msg["op"] == "index":
                result["index"] = []
            return result
        with self.assertRaises(transport.Failure):
            replica.pull(self.nodes["b"],"a",damaged)
        self.assertIsNone(self.nodes["b"].offset("a"))
        self.assertEqual(self.pull()["received"], 1)

    def test_scan_interruption(self):
        a = self.nodes["a"]
        self.apps["a"].limit = 2
        self.apps["a"].write(data(*(row(i) for i in range(10))))
        self.assertFalse(a.scan_page(True))
        a.close()
        a = self.add("a")
        self.assertEqual(a.meta()[1], 10)
        self.assertEqual(self.pull()["received"], 10)

    def test_cursor_loop_recovery(self):
        a = self.nodes["a"]
        a.api = lambda *_: dict({s:[] for s in adapter.SCOPES}, nextCursor="invalid")
        self.assertFalse(a.scan_page(True))
        with self.assertRaises(transport.Failure):
            a.scan_page(True)
        a.api = self.apps["a"]
        self.assertTrue(a.scan_page(True))

    def test_duplicate_page_after_commit_failure(self):
        self.pull()
        self.publish("a", data(row(1)))
        j = self.nodes["b"]
        original = j._save
        def fail(*args):
            raise OSError("disk")
        j._save = fail
        with self.assertRaises(OSError):
            self.pull()
        self.assertEqual(j.offset("a")[1], 0)
        self.assertEqual(j.meta()[1], 0)
        j._save = original
        self.assertEqual(self.pull()["seq"], 1)
        self.assertEqual(j.meta()[1], 1)

    def test_relay_only_transfers_metadata(self):
        self.pull()
        self.publish("a", data(row("x")))
        self.publish("b", data(row("x")))
        ops = []
        def request(msg):
            ops.append(msg["op"])
            return replica.serve(self.nodes["a"], msg)
        self.assertEqual(replica.pull(self.nodes["b"], "a", request)["received"], 0)
        self.assertEqual(ops, ["head", "changes"])

    def test_bulk_repair_paging(self):
        same = []
        for n in range(100000):
            if journal.describe("memories", row(n))[0].startswith("00"):
                same.append(row(n))
                if len(same) >= 130:
                    break
        self.publish("a", data(*same))
        self.assertEqual(self.pull()["received"], 130)
        self.assertEqual(self.apps["b"].posts, 3)

    def test_detect_row_substitution(self):
        self.pull()
        self.publish("a", data(row(1)))
        def remote(msg):
            result = replica.serve(self.nodes["a"], msg)
            if msg["op"] == "rows":
                result["rows"][0][1]["text"] = "different"
            return result
        with self.assertRaises(transport.Failure):
            replica.pull(self.nodes["b"],"a",remote)
        self.assertEqual(self.nodes["b"].offset("a")[1], 0)
        self.assertEqual(self.apps["b"].posts, 0)

    def test_retained_rows_and_repeated_restart(self):
        j = self.nodes["a"]
        j.retain = 5
        for i in range(50):
            self.publish("a", data(row("updated", i+1)))
        self.assertEqual(j.db.execute("select count(*) from changes").fetchone()[0], 5)
        self.assertEqual(j.db.execute("select count(*) from current_rows").fetchone()[0], 1)
        self.assertEqual(j.meta()[1:3], (50,45))
        self.assertEqual(self.pull()["received"], 1)

    def test_disconnect_does_not_advance(self):
        self.pull()
        self.publish("a",data(row(1)))
        def offline(msg):
            if msg["op"] == "rows":
                raise ConnectionResetError
            return replica.serve(self.nodes["a"],msg)
        with self.assertRaises(ConnectionResetError):
            replica.pull(self.nodes["b"],"a",offline)
        self.assertEqual(self.nodes["b"].offset("a")[1],0)
        self.assertEqual(self.pull()["received"],1)

    def test_unclean_process_exit(self):
        # Abrupt exit with one committed page and one open write transaction.
        path = self.root / "abrupt.sqlite"
        code = """
import sys, os
from meshlib import journal
j = journal.Journal(sys.argv[1], api=lambda *_:None)
j.ingest({'memories':[{'id':'one','updatedAt':'2025-01-01T00:00:00Z'}]})
j.db.execute('UPDATE journal_meta SET head=999')
os._exit(17)
"""
        result = subprocess.run([sys.executable, "-B", "-c", code, str(path)], timeout=15)
        self.assertEqual(result.returncode, 17)
        with closing(journal.Journal(path, Memory())) as j:
            self.assertEqual(j.meta()[1], 1)
            self.assertEqual(j.db.execute("select count(*) from current_rows").fetchone()[0], 1)
            self.assertEqual(j.db.execute("pragma integrity_check").fetchone()[0], "ok")

    def test_partial_batch_unknown(self):
        self.pull()
        self.publish("a", data(row("1"), row("2")))
        self.apps["b"].write(data(row("1")))
        self.assertEqual(self.pull()["seq"], 2)
        self.assertEqual(self.apps["a"].records, self.apps["b"].records)
        self.assertEqual(self.apps["b"].exports, 2)

    def test_no_incremental_exports_idle(self):
        self.pull()
        calls = []
        def fetch(msg):
            calls.append(msg["op"])
            return replica.serve(self.nodes["a"],msg)
        for _ in range(100):
            replica.pull(self.nodes["b"], "a", fetch)
        self.assertEqual(calls, ["head"]*100)
        self.assertEqual([self.apps[n].exports for n in "ab"], [1,1])
        self.assertEqual(self.apps["b"].posts, 0)
