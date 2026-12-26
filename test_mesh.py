import io
import os
import subprocess
import sys
import json
import hashlib
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
import zipfile

from meshlib import adapter, core, scheduler, state, transport, updater, doctor, dashboard

START = ("2025-01-01T00:00:00Z", None, None)
PEER = "https://one.example.ts.net"


def item(key="a", value="a", sec=1):
    return dict(id=key, text=value, updatedAt=f"2026-01-01T00:00:{sec:02d}.000Z")


def page(*items, cursor=None):
    return dict({k: [] for k in adapter.SCOPES}, memories=list(items), nextCursor=cursor)


def ack(n):
    return {"success": True, "accepted": n}


class Tests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "state"
        self.db = self.connect(self.path)

    def connect(self, path):
        db = state.connect(path)
        self.addCleanup(db.close)
        return db

    def test_restart(self):
        calls = []

        def api(host, route, body=None):
            if body is not None:
                if len(calls) == 2:
                    raise TimeoutError
                return ack(0)
            args = parse_qs(urlsplit(route).query)
            calls.append(args.get("cursor"))
            return page(item(str(len(calls))), cursor=None if "cursor" in args else "a+b")

        with self.assertRaises(TimeoutError):
            core.sync(self.db, "a", START, api)
        bound = self.db.execute("select boundary from progress").fetchone()[0]
        self.db.close()
        db = self.connect(self.path)
        core.sync(db, "a", START, api)
        self.assertEqual(calls, [None, ["a+b"], ["a+b"]])
        self.assertEqual(db.execute("select since,cursor from progress").fetchone(), (bound, None))

    def test_invalid_ack(self):
        for result in [{}, dict(ack(1), rejected=1), ack(False), ack(2), dict(ack(1), success=False)]:
            with self.assertRaises(transport.Failure):
                core.sync(self.db, "a", START, lambda h, r, body=None: result if body else page(item()))
        for name in ("progress", "versions"):
            self.assertIsNone(self.db.execute("select * from " + name).fetchone())

    def test_split(self):
        rows = []

        def api(host, route, data):
            if sum(map(len, data.values())) > 1:
                raise transport.Failure("HTTP 413")
            for values in data.values():
                rows.extend(values)
            return ack(1)

        self.assertEqual(adapter.receive({"memories": [1, 2], "actions": [3]}, api), 3)
        self.assertEqual(rows, [1, 2, 3])

    def test_cursor_loop(self):
        with self.assertRaises(transport.Failure):
            core.sync(self.db, "a", START, lambda *_: page(cursor="x"))

    def test_conflict(self):
        writes = []
        for peer, row in zip("abcde", [item(), item(), item(value="b"), item(sec=0), item(sec=2)]):
            def api(host, route, body=None):
                if body:
                    writes.append(body)
                    return ack(1)
                return page(row)
            core.sync(self.db, peer, START, api)
        self.assertEqual(len(writes), 2)
        self.assertEqual(self.db.execute("select origin,previous_origin from conflicts").fetchall(), [("c","a")])

    def test_four_nodes(self):
        stores = {name: {name: item(name)} for name in "abcd"}
        dbs = {name: self.connect(self.root / name) for name in stores}
        sends = []
        for turn in range(3):
            for local in stores:
                def api(source, route, body=None):
                    if body is None:
                        return page(*stores[source].values())
                    sends.append(turn)
                    writes = 0
                    for row in body["memories"]:
                        if row["id"] not in stores[local]:
                            stores[local][row["id"]] = row
                            writes += 1
                    return ack(writes)
                for peer in stores.keys() - {local}:
                    core.sync(dbs[local], peer, START, api)
        self.assertTrue(all(set(data) == set(stores) for data in stores.values()))
        self.assertNotIn(2, sends)
        for db in dbs.values():
            self.assertEqual(db.execute("select count(*) from progress").fetchone()[0], 3)

    def test_failure_isolated(self):
        barrier = threading.Barrier(3, timeout=5)
        def api(peer, route):
            barrier.wait()
            if peer == "a":
                raise TimeoutError
            return page()
        with patch.object(state, "DB", self.path), patch("sys.stderr", io.StringIO()):
            self.assertEqual(scheduler.run([(p, START) for p in "abc"], threading.Event(), True, api), 1)
            self.assertEqual(self.db.execute("select peer from progress order by peer").fetchall(), [("b",),("c",)])

    def test_events(self):
        stop, wake = threading.Event(), threading.Event()
        def stream(peer):
            yield b"audit"
            self.assertFalse(wake.is_set())
            yield b"memory"
            stop.set()
        with patch.object(state, "DB", self.path):
            scheduler.watch(PEER, wake, stop, stream, threading.Event(), None)
        self.assertTrue(wake.is_set())

    def test_invalid_pages(self):
        for value in [dict(memories=[]), dict(page(), error="failure"), page({}), page(item(), cursor=2)]:
            with self.assertRaises(transport.Failure):
                core.sync(self.db, "a", START, lambda *_: value)
        self.assertIsNone(self.db.execute("select * from progress").fetchone())

    def test_tailnet(self):
        for url in ["https://example.org", PEER + "/x", "http://one.example.ts.net"]:
            with self.assertRaises(transport.Failure):
                transport.endpoint(url)
        with patch("socket.getaddrinfo", return_value=[(0,0,0,0,("8.8.8.8",443))]):
            with self.assertRaises(transport.Failure):
                transport.address(transport.endpoint(PEER))

    def test_inventory(self):
        result = doctor.inventory(PEER, START[0], lambda *_: page(item()))
        self.assertEqual(len(result), 1)
        self.assertEqual(len(next(iter(result.values()))), 64)

    def test_exclusive(self):
        with patch.object(state, "ROOT", self.root), state.exclusive():
            with self.assertRaises(transport.Failure), state.exclusive():
                pass

    def test_config(self):
        config = self.root / "peers.json"
        with patch.object(state, "ROOT", self.root), patch.object(state, "CONFIG", config):
            state.prepare({PEER: START})
            with self.assertRaises(FileExistsError):
                state.prepare({PEER: START})
            self.assertEqual(state.jobs(), [(PEER, START)])
            with patch.object(state, "DB", self.path), patch("sys.stdout", io.StringIO()) as out:
                dashboard.show()
                self.assertIn("never", out.getvalue())

    def test_upgrade(self):
        archive = self.root / "release.zip"
        with zipfile.ZipFile(archive, "w") as z:
            for file in Path("meshlib").glob("*.py"):
                z.writestr(file.as_posix(), file.read_bytes().replace(b'VERSION = "0.0.1"', b'VERSION = "0.0.2"'))
        with self.assertRaises(transport.Failure):
            updater.release(archive, "wrong", True, self.root)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.assertEqual(updater.release(archive, digest, True, self.root), "0.0.2")
        pointer = self.root / "active.json"
        self.assertEqual(json.loads(pointer.read_text())["active"], digest)
        env = dict(os.environ, USERPROFILE=str(self.root), HOME=str(self.root))
        def launch(*args):
            return subprocess.check_output([sys.executable, "-B", "mesh.py", *args],
                                           env=env, text=True).strip()
        managed = self.root / ".agentmemory-mesh"
        managed.mkdir()
        (self.root / "releases").rename(managed / "releases")
        pointer.rename(managed / "active.json")
        pointer = managed / "active.json"
        self.assertEqual(launch("--version"), "0.0.2")
        launch("rollback")
        self.assertEqual(launch("--version"), "0.0.1")
        self.assertEqual(json.loads(pointer.read_text())["active"], "base")

    def test_events_during_history(self):
        core.sync(self.db, PEER, START, lambda *_: page(cursor="history"), pages=1)
        before = self.db.execute("select * from progress").fetchall()
        row = item()
        event = dict(data=dict(memoryId=row["id"], updatedAt=row["updatedAt"], memory=row))
        wire = b"event: memory.created\ndata: " + json.dumps(event).encode() + b"\n\n"
        frames = list(transport.frames(io.BytesIO(wire * 2)))
        self.assertEqual(frames, [row, row])
        writes = []
        def api(host, route, data):
            writes.append(data)
            return ack(1)
        for frame in frames:
            core.apply_event(self.db, PEER, frame, api)
        self.assertEqual(writes, [{"memories": [row]}])
        self.assertEqual(before, self.db.execute("select * from progress").fetchall())

    def test_idle(self):
        for active, seconds in [(True, 900), (False, 300)]:
            connected = threading.Event()
            if active:
                connected.set()
            with patch("meshlib.scheduler.time.monotonic", side_effect=[0, seconds-1, seconds]), \
                    patch.object(threading.Event, "wait", return_value=False) as wait:
                scheduler.wait_idle(threading.Event(), threading.Event(), connected)
                wait.assert_called_once_with(1)

    def test_cursor_cycle_across_worker_ticks(self):
        for cursor in ("a", "b"):
            core.sync(self.db, PEER, START, lambda *_: page(cursor=cursor), pages=1)
        with self.assertRaises(transport.Failure):
            core.sync(self.db, PEER, START, lambda *_: page(cursor="a"), pages=1)

    def test_live_stream(self):
        stop = threading.Event()
        def stream(peer):
            yield b"connected"
            yield item()
            yield item()
            stop.set()
        with patch.object(state, "DB", self.path):
            scheduler.watch(PEER, threading.Event(), stop, stream, threading.Event(), lambda *_: ack(1))
        self.assertEqual(self.db.execute("select events,accepted from stream").fetchone(), (2,1))

    def test_graph_and_relation_validation(self):
        relation = dict(sourceId="x", targetId="y", type="related", createdAt=START[0])
        self.assertEqual(adapter.identity("relations", relation)[0], ["x", "y", "related"])
        with self.assertRaises(transport.Failure):
            adapter.identity("graphNodes", item())
        node = dict(item(), name="n", properties={}, type="node")
        self.assertEqual(adapter.identity("graphNodes", node)[0], "a")
        edge = dict(item(), sourceNodeId="x", targetNodeId="y", type="related", createdAt=START[0])
        self.assertEqual(adapter.identity("graphEdges", edge)[0], "a")

    def test_stop_before_import(self):
        stop = threading.Event()
        def api(host, route):
            stop.set()
            return page(item())
        self.assertFalse(core.sync(self.db, PEER, START, api, stop=stop)[1])
        self.assertIsNone(self.db.execute("select * from progress").fetchone())
