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

from meshlib import adapter, journal, journal_service, replica, transport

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
        if route == "health":
            return {"version":"0.9.40"}
        if route.startswith("crystals?limit="):
            return {"success": True, "crystals": []}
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

    def test_http_four_nodes(self):
        with ExitStack() as stack:
            sockets = {k:stack.enter_context(journal_service.listener(j, TOKEN, 0))
                       for k, j in self.nodes.items()}

            def sync(pair):
                dst, src = pair
                with closing(http.client.HTTPConnection(*sockets[src], timeout=8)) as conn:
                    return replica.pull(self.nodes[dst], src,
                        lambda msg: journal_service.rpc(conn, TOKEN, msg))

            pairs = [(d,s) for d in "abcd" for s in "abcd" if d != s]
            with ThreadPoolExecutor(12) as pool:
                list(pool.map(sync, pairs))
                for n in "abcd":
                    self.publish(n, data(*(row(n+str(i)) for i in range(80))))
                list(pool.map(sync, [p for p in pairs if "d" not in p]))
                self.assertEqual(len(self.apps["d"].records), 80)
                for _ in range(3):
                    list(pool.map(sync, pairs))
                self.assertTrue(all(len(app.records) == 320 for app in self.apps.values()))
                self.assertTrue(all(j.meta()[1] == 320 for j in self.nodes.values()))
                for d, s in pairs:
                    self.assertEqual(self.nodes[d].offset(s)[1], 320)
                before = [(a.posts,a.exports) for a in self.apps.values()]
                list(pool.map(sync, pairs))
                self.assertEqual(before, [(a.posts,a.exports) for a in self.apps.values()])
            with closing(http.client.HTTPConnection(*sockets["a"], timeout=5)) as conn:
                with self.assertRaises(transport.Failure):
                    journal_service.rpc(conn, "wrong", {"op":"head","v":1})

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

    def test_missing_local_held_after_confirm(self):
        self.publish("a", data(row(1)))
        self.pull()
        self.apps["b"].records.clear()
        self.nodes["b"].scan_page(True)
        self.assertEqual(self.pull()["received"], 0)
        self.assertFalse(self.apps["b"].records)
        self.publish("a", data(row(1,2)))
        self.assertEqual(self.pull()["received"], 0)
        self.publish("b", data(row(1,3)))
        self.assertFalse(self.nodes["b"].db.execute("SELECT * FROM missing").fetchall())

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

    def test_random_outages_10000_changes(self):
        rng = random.Random(41)
        for j in self.nodes.values():
            j.retain = 1200
        pairs = [(d,s) for d in "abcd" for s in "abcd" if d != s]
        for turn in range(20):
            for node in "abcd":
                records = [row(node + str(n), turn+1) for n in rng.sample(range(500),125)]
                self.publish(node, data(*records))
            rng.shuffle(pairs)
            for d,s in pairs[:6]:
                self.pull(d,s,pages=2)
        for _ in range(3):
            for d,s in pairs:
                self.pull(d,s)
        for app in self.apps.values():
            self.assertEqual(app.records, self.apps["a"].records)
        for d,s in pairs:
            self.assertEqual(self.nodes[d].offset(s)[1], self.nodes[s].meta()[1])
            self.assertEqual(self.pull(d,s,audit=True)["received"], 0)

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

    def test_isolated_service_lifecycle(self):
        remote = "https://one.test.ts.net"
        self.publish("a", data(row("server")))
        config = self.root / "journal-peers.json"
        config.write_text(json.dumps([remote]))
        pid, stop = self.root / "pid", self.root / "stop"
        db = self.root / "service.sqlite"
        app = Memory()
        ended = threading.Event()

        def stream(host):
            self.assertEqual(host, LOCAL)
            yield b"connected"
            record = data(row("from-stream"))
            app.write(record)
            yield record
            ended.wait(10)

        with ExitStack() as stack:
            addr = stack.enter_context(journal_service.listener(self.nodes["a"], TOKEN, 0))
            for obj, attr, value in [(state,"HOME",self.root), (state,"ROOT",self.root),
                                     (daemon,"PID",pid), (daemon,"STOP",stop),
                                     (journal_service,"DATABASE",db), (transport,"events",stream),
                                     (transport,"secret",lambda: "unused"),
                                     (transport,"Tailnet",lambda *args, **kw:
                                      http.client.HTTPConnection(*addr, timeout=5))]:
                stack.enter_context(patch.object(obj,attr,value))
            stack.enter_context(patch.dict(os.environ, MESH_JOURNAL_TOKEN=TOKEN))
            with ThreadPoolExecutor(1) as pool:
                for cycle in (1,2):
                    if cycle == 2:
                        self.publish("a", data(row("offline")))
                    ended.clear()
                    future = pool.submit(journal_service.run, port=0, api=app)
                    try:
                        until = time.monotonic() + 8
                        while len(app.records) < cycle+1 and time.monotonic() < until and not future.done():
                            time.sleep(0.02)
                        self.assertTrue(pid.exists())
                        self.assertEqual(len(app.records),cycle+1)
                        daemon.halt()
                    finally:
                        stop.touch()
                        ended.set()
                    self.assertEqual(future.result(timeout=8),0)
                    self.assertFalse(pid.exists())
                    self.assertFalse(stop.exists())
                    self.assertEqual(app.posts,cycle)
        with closing(journal.Journal(db, app)) as j:
            self.assertEqual(j.offset(remote)[1], 2)
            self.assertEqual(j.meta()[1], 3)
            self.assertEqual(j.db.execute("pragma integrity_check").fetchone()[0], "ok")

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

    def test_delete_event_racing_scan(self):
        import io
        j = self.nodes["b"]
        self.publish("a", data(row(1)))
        self.pull()
        wire = b'event: memory.deleted\ndata: {"data":{"memoryId":"1"}}\n\n'
        frame, = transport.batches(transport.frames(io.BytesIO(wire)))
        def stale(*args):
            j.hold(frame.scope, frame.ident)
            return dict({s:[] for s in adapter.SCOPES}, memories=[row(1)])
        j.api = stale
        j.scan_page(True)
        self.assertEqual(j.manifest(), {})
        j.close()
        self.apps["b"].records.clear()
        j = self.add("b")
        self.assertEqual(self.pull(audit=True)["received"], 0)
        self.assertEqual(j.manifest(), {})

    def test_journal_trial_without_persistent_state(self):
        from meshlib import doctor
        samples = {}
        for n in "abcd":
            page = {s:[] for s in adapter.SCOPES}
            page["memories"] = [row(n),row("shared")]
            samples[n] = [page]
        with patch.object(transport, "request", side_effect=AssertionError):
            report = doctor.journal_trial(samples)
            self.assertEqual(report, dict(nodes=4,directions=12,keys=5,simulated_writes=12,
                                         repeat_writes=0,conflicts=0,native_graph_differences=0,unresolved_keys=0,converged=True))
            samples["b"][0]["memories"][-1]["text"] = "conflicting"
            self.assertFalse(doctor.journal_trial(samples)["converged"])
            self.assertEqual(doctor.conflict_summary(samples), {"memories/other":1})

    def test_graph_storage_semantics(self):
        from meshlib import doctor
        ids = [str(n) for n in range(40)] + ["3", "10"]
        edge = dict(id="edge",type="link",sourceNodeId="x",targetNodeId="y",
                    createdAt=row(1)["updatedAt"],sourceObservationIds=ids)
        original = dict({s:[] for s in adapter.SCOPES},graphEdges=[edge])
        limited = adapter.stored_form("graphEdges", edge)
        self.assertEqual(limited["sourceObservationIds"], ids[8:40])
        self.assertEqual(len(edge["sourceObservationIds"]), 42)
        samples = {"a":[original],"b":[dict(original,graphEdges=[limited])]}
        self.assertEqual(doctor.conflict_summary(samples),{"graphEdges/sourceObservationIds":1})
        self.assertFalse(doctor.conflict_summary(samples, stored=True))
        self.assertTrue(doctor.journal_trial(samples)["converged"])
        limited["sourceObservationIds"].reverse()
        self.assertFalse(doctor.journal_trial(samples)["converged"])

    def test_quarantine_preserves_peer_and_does_not_download_twice(self):
        self.publish("a", data(row(1, text="incoming")))
        self.publish("b", data(row(1, text="kept")))
        self.pull()
        j = self.nodes["b"]
        def request(msg):
            self.assertNotEqual(msg["op"], "rows")
            return replica.serve(self.nodes["a"],msg)
        replica.pull(j, "a", request, audit=True)
        local, other = j.db.execute("SELECT c.body,v.body FROM current_rows c JOIN variants v USING(k)").fetchone()
        self.assertEqual([json.loads(b)["text"] for b in (local,other)], ["kept","incoming"])
        self.assertEqual(self.apps["b"].posts, 0)
        self.publish("a", data(row(1,2)))
        self.pull()
        self.assertFalse(j.db.execute("SELECT * FROM variants").fetchall())

    def test_audit_exit_code_for_true_conflict(self):
        import io
        from meshlib import doctor
        def get(node, route):
            return dict({s:[] for s in adapter.SCOPES}, memories=[row(1,text=node)])
        with patch("sys.stdout", io.StringIO()) as output:
            self.assertEqual(doctor.audit(["peer"], journal.START, get, trial=True), 3)
        self.assertIn("'unresolved_keys': 1",output.getvalue())

    def edge(self, ids, **attrs):
        return dict(id="e", type="link", sourceNodeId="n", targetNodeId="m",
                    createdAt=row(1)["updatedAt"], sourceObservationIds=ids, **attrs)

    def test_provenance_safety(self):
        edge = self.edge
        self.assertTrue(adapter.edge_extension(edge(["a","c"]), edge(["a","b","c"])))
        for a,b in [([],["b"]),(["a"],["a","a"]),(["a"],["b","c"]),
                    (["b","a"],["a","b","c"]),(["a"],["a",""]),
                    (["a"],["a"]+[str(i) for i in range(32)])]:
            self.assertFalse(adapter.edge_extension(edge(a),edge(b)))
        for field in ({"weight":0.2},{"isLatest":False},{"stale":True}):
            self.assertFalse(adapter.edge_extension(edge(["a"]),edge(["a","b"],**field)))
        self.assertFalse(adapter.edge_extension(edge(["a"],stale=True),edge(["a","b"],stale=True)))

    def test_edge_convergence_is_not_native_confirmation(self):
        small = dict(graphEdges=[self.edge(["b"])])
        large = dict(graphEdges=[self.edge(["a","b"])])
        for n in "abcd":
            self.publish(n, large if n=="d" else small)
        for _ in range(2):
            for d in "abcd":
                for s in "abcd":
                    if d != s:
                        self.assertEqual(self.pull(d,s)["conflicts"],0)
        for n,j in self.nodes.items():
            self.assertEqual(j.manifest(), self.nodes["d"].manifest())
            self.assertEqual(self.apps[n].posts,0)
            self.assertEqual(j.db.execute("SELECT count(*) FROM native_edges").fetchone()[0], int(n!="d"))
        j = self.nodes["a"]
        j.close()
        j = self.add("a")
        self.assertEqual(j.meta()[1],2)
        self.assertEqual(json.loads(j.db.execute("SELECT body FROM native_edges").fetchone()[0]), small["graphEdges"][0])
        j.ingest(large)
        self.assertFalse(j.db.execute("SELECT * FROM native_edges").fetchall())
        self.assertEqual(j.meta()[1],2)

    def test_disjoint_provenance_never_auto_unions(self):
        self.publish("a",dict(graphEdges=[self.edge(["a","b"])]))
        self.publish("b",dict(graphEdges=[self.edge(["b","c"])]))
        self.assertEqual(self.pull()["conflicts"],1)
        self.assertEqual(self.apps["b"].posts,0)

    def test_graph_order_and_file_convergence(self):
        ids = [str(i) for i in range(41)]
        p = dict(role="summary", location="src/a.py", status="active", issue="sync")
        node = dict(id="n", name="a.py", type="file", properties=p,
                    createdAt=row(1)["updatedAt"], sourceObservationIds=ids[:32])
        alt = dict(node, properties=dict(p, path="src/a.py", role="description"),
                   sourceObservationIds=ids[9:])
        for name in "abcd":
            rich = name in "bd"
            self.publish(name, dict(graphNodes=[alt if rich else node], graphEdges=[
                self.edge(["b","a"] if rich else ["a","b"]),
                dict(self.edge(["b","c","a"] if rich else ["a","b"]), id="e2")]))
        for _ in range(3):
            for dst in "abcd":
                for src in "abcd":
                    if dst != src:
                        self.assertEqual(self.pull(dst,src)["conflicts"],0)
        for name, j in self.nodes.items():
            self.assertEqual(j.manifest(), self.nodes["b"].manifest())
            self.assertEqual(self.apps[name].posts,0)
            self.assertEqual(j.meta()[1], 3 if name in "bd" else 6)
        db = self.nodes["a"].db
        self.assertEqual(db.execute("SELECT count(*) FROM graph_alternatives").fetchone()[0],3)
        self.assertEqual(db.execute("SELECT count(*) FROM native_edges").fetchone()[0],3)
        self.assertIn(node, [json.loads(x) for x, in db.execute("SELECT body FROM graph_alternatives")])
        for attrs in (dict(path="other/a.py"),dict(issue="different"),dict(status="closed")):
            bad = dict(alt, properties={**alt["properties"], **attrs})
            self.assertIsNone(adapter.preferred_graph("graphNodes",node,bad))
        for attrs in (dict(type="user"),dict(stale=True),dict(sourceObservationIds=["unrelated"])):
            self.assertIsNone(adapter.preferred_graph("graphNodes",node,{**alt, **attrs}))

    def test_crystal_reference_is_local(self):
        ref = "crys_abcdef12_123456abcdef"
        other = "crys_abcdef12_fedcba654321"
        base = row("action")
        self.publish("a", {"actions":[dict(base,crystallizedInto=ref)]})
        self.publish("b", {"actions":[dict(base,crystallizedInto=other)]})
        self.assertEqual(self.pull()["conflicts"],0)
        self.assertEqual(self.apps["b"].posts,0)
        self.assertEqual(self.pull("c","a")["received"],1)
        self.assertNotIn("crystallizedInto", next(iter(self.apps["c"].records.values()))[-1])
        self.publish("a", {"actions":[dict(row("action",2),crystallizedInto=ref)]})
        self.assertEqual(self.pull()["received"],1)
        self.assertEqual(next(iter(self.apps["b"].records.values()))[-1]["crystallizedInto"],other)
        self.assertEqual(self.nodes["a"].manifest(),self.nodes["b"].manifest())

    def test_crystallization_does_not_emit_or_hide_content_changes(self):
        ref = "crys_abcdefgh_123456789abc"
        j = self.nodes["a"]
        j.ingest({"actions":[row(1)]})
        j.ingest({"actions":[dict(row(1),crystallizedInto=ref)]})
        self.assertEqual(j.meta()[1],1)
        self.assertIn(ref, j.db.execute("SELECT body FROM current_rows").fetchone()[0].decode())
        self.assertEqual(j.ingest({"actions":[row(1,text="changed")]}, "b"), (0,1))
        with self.assertRaises(transport.Failure):
            j.ingest({"actions":[dict(row(2),crystallizedInto="unknown")]})

    def test_start_after_is_durable(self):
        app = Memory()
        app.write(data(row(1), row(2,2), row(3,3)))
        start = row(2,2)["updatedAt"]
        path = self.root / "fresh"
        with closing(journal.Journal(path, app, start=start)) as j:
            self.assertTrue(j.scan_page(True))
            self.assertEqual(j.meta()[1],1)
            self.assertEqual(j.ingest(data(row(1))),(0,0))
            self.assertEqual(j.ingest(data(row(1,4))),(1,0))
            with self.assertRaises(transport.Failure):
                j.ingest(data(row(2,2)),"foreign")
            self.assertEqual(app.posts,0)
        with self.assertRaises(transport.Failure):
            journal.Journal(path, app)
        with closing(journal.Journal(path, app, start="2026-01-01T08:00:02+08:00")) as j:
            self.assertEqual(j.meta()[1],2)
            self.assertEqual(j.start,start)

    def test_fresh_peer_boundary(self):
        app = Memory()
        with closing(journal.Journal(":memory:", app, start=row(1)["updatedAt"])) as j:
            j.scan_page(True)
            self.publish("a",data(row(1),row(2,2)))
            with self.assertRaises(transport.Failure):
                replica.pull(j, "a", lambda msg:replica.serve(self.nodes["a"],msg))
            self.assertIsNone(j.offset("a"))
            self.assertEqual(app.posts,0)
            with closing(journal.Journal(":memory:", Memory(), start=j.start)) as other:
                other.scan_page(True)
                other.ingest(data(row(1),row(2,2)))
                self.assertEqual(replica.pull(j,"a",lambda m:replica.serve(other,m))["received"],1)
                self.assertEqual(len(app.records),1)

    def test_clean_window_ignores_all_legacy_history_and_offline_replay(self):
        with ExitStack() as stack:
            nodes = {}
            apps = {}
            for name in "abcd":
                app = apps[name] = Memory()
                app.write(data(row("legacy-"+name,1), *(row(name+str(i),1) for i in range(100))))
                j = nodes[name] = stack.enter_context(closing(
                    journal.Journal(self.root / ("clean"+name),app,start=row(0,2)["updatedAt"],retain=150)))
                j.scan_page(True)
                self.assertEqual(j.meta()[1],0)
            def pull(d,s):
                return replica.pull(nodes[d],s,lambda msg:replica.serve(nodes[s],msg))
            pairs = [(d,s) for s in nodes for d in nodes if s!=d]
            for d,s in pairs:
                pull(d,s)
            for name in nodes:
                new = data(*(row(name+str(i),3) for i in range(250)))
                apps[name].write(new)
                nodes[name].ingest(new)
            for d,s in pairs:
                if "d" not in (d,s):
                    pull(d,s)
            self.assertEqual(nodes["d"].meta()[1],250)
            for _ in range(2):
                for d,s in pairs:
                    pull(d,s)
            for name,j in nodes.items():
                self.assertEqual(j.meta()[1],1000)
                self.assertEqual(j.manifest(),nodes["a"].manifest())
                self.assertEqual(len(apps[name].records),1001)
                self.assertEqual(sum(v[3]["id"].startswith("legacy-") for v in apps[name].records.values()),1)
            self.assertTrue(all(pull(d,s)["received"]==0 for d,s in pairs))

    def test_registry_without_old_ledger(self):
        (self.root / "bridge").mkdir()
        (self.root / "bridge" / "mesh_state.json").write_text("not a ledger")
        with patch.object(state,"HOME",self.root),patch.object(state,"request",
                return_value={"peers":[{"name":"n","url":"https://a.test.ts.net/"}]}):
            self.assertEqual(state.registered(),{"https://a.test.ts.net":"n"})

    def test_journal_uses_dedicated_tls_port(self):
        import socket
        class StopDial(Exception):
            pass
        for port in (443, journal_service.PRIVATE_PORT):
            conn = transport.Tailnet("one.fixture.ts.net", port=port)
            with patch.object(transport, "address",return_value="100.64.0.1"), \
                    patch.object(socket, "create_connection",side_effect=StopDial) as dial:
                with self.assertRaises(StopDial):
                    conn.connect()
                dial.assert_called_once_with(("100.64.0.1",port),timeout=8)
        self.assertEqual(journal_service.PRIVATE_PORT,9443)
        self.assertNotIn(journal_service.PRIVATE_PORT, (443,8443,10000))
