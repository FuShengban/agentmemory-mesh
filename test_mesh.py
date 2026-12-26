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
                z.writestr(file.as_posix(), file.read_bytes().replace(b'VERSION = "0.0.2"', b'VERSION = "0.0.3"\r'))
        with self.assertRaises(transport.Failure):
            updater.release(archive, "wrong", True, self.root)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        self.assertEqual(updater.release(archive, digest, True, self.root), "0.0.3")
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
        self.assertEqual(launch("--version"), "0.0.3")
        launch("rollback")
        self.assertEqual(launch("--version"), "0.0.2")
        self.assertEqual(json.loads(pointer.read_text())["active"], "base")

    def test_events_during_history(self):
        core.sync(self.db, PEER, START, lambda *_: page(cursor="history"), pages=1)
        before = self.db.execute("select * from progress").fetchall()
        row = item()
        event = dict(data=dict(memoryId=row["id"], updatedAt=row["updatedAt"], memory=row))
        wire = b"event: memory.created\ndata: " + json.dumps(event).encode() + b"\n\n"
        frames = list(transport.frames(io.BytesIO(wire * 2)))
        self.assertEqual(frames, [('memories', row)] * 2)
        writes = []
        def api(host, route, data):
            writes.append(data)
            return ack(1)
        for frame in transport.batches(frames):
            core.apply_events(self.db, PEER, frame, api)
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
            yield {"memories": [item()]}
            yield {"memories": [item()]}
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

    def test_handover(self):
        (self.root / "mesh_sync.py").touch()
        lock = self.root / "mesh_sync.lock"
        with self.assertRaises(TimeoutError), state.legacy_guard(self.root):
            self.assertEqual((lock / "pid").read_text(), str(os.getpid()))
            with self.assertRaises(transport.Failure), state.legacy_guard(self.root):
                pass
            raise TimeoutError
        self.assertFalse(lock.exists())
        lock.mkdir()
        (lock / "pid").write_text("12345")
        with self.assertRaises(transport.Failure), state.legacy_guard(self.root):
            pass
        self.assertEqual((lock / "pid").read_text(), "12345")

    def test_handover_overlap(self):
        with patch.object(state, "discover", return_value={PEER: START}):
            self.assertEqual(state.migration_sources()[PEER][0], "2024-12-31T23:00:00.000Z")
        with patch.object(state, "discover", return_value={PEER: None}):
            with self.assertRaises(transport.Failure):
                state.migration_sources()

    def test_source_clock(self):
        value = transport.Reply(page())
        value.source_start = state.datetime.fromisoformat("2026-05-01T09:10:11Z")
        core.sync(self.db, PEER, START, lambda *_: value)
        self.assertEqual(self.db.execute("select since from progress").fetchone()[0],
                         "2026-05-01T09:09:11.000Z")

    def test_local_index(self):
        stop = threading.Event()
        def local(host, route):
            self.assertEqual(host, transport.LOCAL)
            self.assertTrue(route.startswith("export?"))
            return page(item())
        core.index_local(self.db, [(PEER, START)], stop, local)
        self.assertIsNone(self.db.execute("select * from progress").fetchone())
        stats, _ = core.sync(self.db, PEER, START, lambda h,r: page(item(), item(value="different")))
        self.assertEqual(stats, [2, 0, 0, 1])

    def test_replay_missing_and_conflicting(self):
        samples = {transport.LOCAL: [page(item())],
                   PEER: [page(item(value="tie"), item("b"))],
                   "third": [page(item("b"))]}
        with patch("sys.stdout", io.StringIO()):
            self.assertEqual(doctor.simulate(samples, START[0]), [(1,0), (1,1), (0,1)])

    def test_audit_read_only(self):
        calls = []
        def api(host, route):
            calls.append(host)
            self.assertTrue(route.startswith("export?"))
            return page(item()) if host != PEER else page()
        with patch("sys.stdout", io.StringIO()):
            self.assertEqual(doctor.audit([PEER,"b","c"], START[0], api, rehearse=True), 1)
            self.assertCountEqual(calls, [PEER, "b","c",transport.LOCAL])
            self.assertEqual(doctor.audit([PEER], START[0], lambda *_: page(cursor="x"), limit=1), 2)

    def test_loopback_http(self):
        from http.server import HTTPServer, BaseHTTPRequestHandler
        import http.client
        real = http.client.HTTPConnection
        writes = []
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def reply(self, data):
                payload = json.dumps(data).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_GET(self):
                self.reply(page(item(), item("b")))

            def do_POST(self):
                writes.append((self.path, json.loads(self.rfile.read(int(self.headers["Content-Length"])))))
                self.reply(ack(2))

        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            def redirect(*args, **kw):
                return real(*server.server_address, timeout=5)
            try:
                with patch.object(http.client, "HTTPConnection", redirect), \
                        patch.object(transport, "secret", return_value="test-only"):
                    for n in (2, 0):
                        stats, _ = core.sync(self.db, transport.LOCAL, START)
                        self.assertEqual(stats[2], n)
                self.assertEqual(writes, [("/agentmemory/mesh/receive", {"memories":[item(),item("b")]})])
            finally:
                server.shutdown()
                thread.join()

    def test_package_allowlist(self):
        archive = self.root / "runtime.zip"
        checksum = updater.pack(archive)
        self.assertEqual(checksum, hashlib.sha256(archive.read_bytes()).hexdigest())
        with zipfile.ZipFile(archive) as bundle:
            self.assertEqual(set(bundle.namelist()), updater.RUNTIME)
        with self.assertRaises(FileExistsError):
            updater.pack(archive)

    def test_event_throttle(self):
        wake, stop = threading.Event(), threading.Event()
        wake.set()
        with patch("meshlib.scheduler.time.monotonic", return_value=100), \
                patch.object(stop, "wait") as wait:
            scheduler.wait_idle(wake, stop, threading.Event(), 10)
            wait.assert_called_once_with(50)

    def test_failed_migration_leaves_legacy_intact(self):
        bridge = self.root / "bridge"
        bridge.mkdir()
        (bridge / "mesh_sync.py").touch()
        legacy = bridge / "mesh_state.json"
        legacy.write_text('{"old": {"pull": "2026-01-01T12:00:00Z"}}')
        with patch.object(state, "HOME", self.root), patch.object(state, "ROOT", self.root), \
                patch.object(state, "CONFIG", self.root / "peers.json"), \
                patch.object(state, "request", return_value={"peers":[dict(name="old",url=PEER)]}):
            before = legacy.read_bytes()
            with state.legacy_guard():
                state.prepare(state.migration_sources())
            self.assertEqual(state.jobs()[0][1][0], "2026-01-01T11:00:00.000Z")
            with self.assertRaises(FileExistsError), state.legacy_guard():
                state.prepare(state.migration_sources())
            self.assertEqual(legacy.read_bytes(), before)
            self.assertFalse((bridge / "mesh_sync.lock").exists())

    def test_mixed_events_and_replay(self):
        wire = bytearray()
        for entity in ("memory", "action", "semantic", "procedural"):
            for r in [item(), item(sec=2), item(sec=2)]:
                data = {entity: r, "id": r["id"], "memoryId": r["id"], "updatedAt": r["updatedAt"]}
                wire.extend(f"event: {entity}.updated\ndata: ".encode() + json.dumps({"data":data}).encode() + b"\n\n")
        writes = []
        def post(host, route, payload):
            self.assertEqual((host, route), (transport.LOCAL, "receive"))
            writes.append(payload)
            return ack(sum(map(len, payload.values())))
        for _ in range(2):
            for batch in transport.batches(transport.frames(io.BytesIO(wire)), interval=1):
                core.apply_events(self.db, PEER, batch, post)
        self.assertEqual(writes, [{scope: [item(sec=2)] for scope in adapter.SCOPES[:4]}])
        self.assertFalse(self.db.execute("select * from progress").fetchall())

    def test_event_version_and_missing_fields(self):
        wire = b'event: semantic.updated\ndata: {"data":{"id":"bad"}}\n\n'
        for direct in (True, False):
            self.assertEqual(list(transport.frames(io.BytesIO(wire), direct)), [b"semantic"])

    def test_bounded_batch_and_disconnect(self):
        def source():
            for n in range(146):
                yield "actions", item(str(n))
            yield b"memory"
            yield "semantic", item()
            raise TimeoutError
        result = []
        with self.assertRaises(TimeoutError):
            for batch in transport.batches(source(), interval=1):
                result.append(batch)
        self.assertEqual([len(b["actions"]) for b in result[:3]], [64,64,18])
        self.assertEqual(result[3:], [b"memory", {"semantic":[item()]}])

    def test_sparse_event_does_not_wait_for_next(self):
        unblock = threading.Event()
        def source():
            yield "actions", item()
            unblock.wait(3)
        try:
            stream = transport.batches(source(), interval=0.01)
            self.assertEqual(next(stream), {"actions":[item()]})
        finally:
            unblock.set()
            stream.close()

    def test_large_page_fallback(self):
        calls = []
        def api(peer, route):
            args = parse_qs(urlsplit(route).query)
            self.assertEqual(args["cursor"], ["a+b"])
            calls.append(int(args["limit"][0]))
            if len(calls) < 3:
                raise transport.Failure("response too large")
            return page()
        adapter.export(api, PEER, START[0], "a+b")
        self.assertEqual(calls, [5000,2500,1250])

    def test_profile_is_local_and_redacted(self):
        data = json.dumps(page(item(value="private-example"))).encode()
        with patch.object(transport, "response", return_value=io.BytesIO(data)) as call, \
                patch("sys.stdout", io.StringIO()) as out:
            doctor.profile(START[0])
        self.assertEqual(call.call_count, 1)
        self.assertEqual(call.call_args.args[0], transport.LOCAL)
        self.assertTrue(call.call_args.args[1].startswith("mesh/export?"))
        self.assertIn("rows=1", out.getvalue())
        self.assertNotIn("private-example", out.getvalue())
