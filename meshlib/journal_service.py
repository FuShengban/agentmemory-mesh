"""Opt-in journal service. Never expose the loopback listener without private TLS."""
import hmac
import http.client
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread, Event
import time

from . import daemon, journal, replica, scheduler, state, transport, lifecycle
from .transport import Failure, LOCAL

PATH = "/mesh-v1"
PRIVATE_PORT = 9443
DATABASE = state.ROOT / "journal.sqlite"


@contextmanager
def listener(store, token, port=43119, ready=None, *, staging=None):
    if not token or len(token) < 32 or not token.isascii() or not token.isalnum():
        raise Failure("expected separate alphanumeric journal token of at least 32 characters")
    auth = ("Bearer " + token).encode()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def log_message(self, *args):
            pass

        def setup(self):
            super().setup()
            self.connection.settimeout(30)

        def do_POST(self):
            if self.path != PATH or not hmac.compare_digest(
                    self.headers.get("Authorization", "").encode(), auth):
                self.send_error(403)
                return
            if stopped.is_set() or (ready is not None and not ready.is_set()):
                self.send_error(503)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 16384 or self.headers.get("Transfer-Encoding"):
                    self.send_error(413)
                    return
                msg = json.loads(self.rfile.read(length))
                if staging is not None:
                    if msg != {"op":"stage"}:
                        raise Failure("staging only")
                    payload = journal.encode(staging())
                else:
                    payload = journal.encode(replica.serve(store, msg))
            except (ValueError, TypeError, KeyError, Failure, RecursionError):
                self.send_error(409)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    stopped = Event()

    class Server(ThreadingHTTPServer):
        def handle_error(self, *args):
            pass

    with Server(("127.0.0.1", port), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.1,), daemon=True)
        thread.start()
        try:
            yield server.server_address
        finally:
            stopped.set()
            server.shutdown()
            thread.join()


def rpc(conn, token, msg):
    conn.request("POST", PATH, journal.encode(msg),
                 {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    response = conn.getresponse()
    if response.status != 200:
        conn.close()
        raise Failure(f"journal HTTP {response.status}")
    raw = response.read(journal.MAX_BYTES + 1)
    if len(raw) > journal.MAX_BYTES:
        raise Failure("oversized journal reply")
    return json.loads(raw)


def follow(store, peer, token, stop):
    delay = 5
    while not stop.is_set():
        try:
            with closing(transport.Tailnet(transport.endpoint(peer), port=PRIVATE_PORT, timeout=45)) as conn:
                result = replica.pull(store, peer, lambda msg: rpc(conn, token, msg), stop=stop)
            store.status(peer, f"seq={result['seq']} pending={result['pending']} conflicts={result['conflicts']}")
            delay = 5
            stop.wait(0.2 if result["pending"] else 30)
        except Exception as exc:
            store.status(peer, scheduler.reason(exc))
            stop.wait(delay)
            delay = min(delay * 2, 300)


def watch(store, stop, rescan, stream):
    while not stop.is_set():
        try:
            for frame in stream(LOCAL):
                if stop.is_set():
                    return
                if isinstance(frame, dict):
                    with store.writer:
                        if stop.is_set():
                            return
                        store.ingest(frame)
                elif isinstance(frame, transport.Removed):
                    store.hold(frame.scope, frame.ident)
                    if store.history:
                        rescan.set()
                elif frame == b"connected":
                    store.status("events", "connected")
                else:
                    rescan.set()
            if stop.is_set():
                return
            store.status("events", "disconnected")
        except Exception as exc:
            if stop.is_set():
                return
            store.status("events", scheduler.reason(exc))
        rescan.set()
        stop.wait(60)


def scans(store, stop, rescan, ready):
    retry = 15
    while not stop.is_set():
        try:
            rescan.clear()
            total = time.time() - store.meta()[4] >= 86400
            while not stop.is_set() and not store.scan_page(total):
                stop.wait(0.1)
            if stop.is_set():
                return
            if store.history:
                lifecycle.maintenance(store)
            ready.set()
            store.status("scan", "ok")
            retry = 15
            deadline = time.monotonic() + 900
            if stop.wait(60):
                return
            while not stop.is_set() and time.monotonic() < deadline and not rescan.wait(1):
                pass
        except Exception as exc:
            store.status("scan", scheduler.reason(exc))
            stop.wait(retry)
            retry = min(300, retry * 2)


def all_ready(store,peers,head):
    with store.lock:
        if store.db.execute("SELECT 1 FROM history_flags WHERE name='enabled'").fetchone():
            return True
    epochs={store.meta()[0]}
    for peer in peers:
        reply=head(peer)
        if (reply.get("start")!=journal.START or reply.get("v")!=replica.HISTORY_WIRE or
                not reply.get("epoch") or not reply.get("head")):
            return False
        epochs.add(reply["epoch"])
    if len(epochs)!=4 or len(peers)!=3:
        return False
    with store.lock,store.db:
        store.db.execute("INSERT OR REPLACE INTO history_flags VALUES('enabled',?)",(str(time.time()),))
    return True


def rendezvous(store,peers,token,stop):
    def head(peer):
        with closing(transport.Tailnet(transport.endpoint(peer),port=PRIVATE_PORT,timeout=10)) as conn:
            return rpc(conn,token,dict(v=replica.HISTORY_WIRE,start=journal.START,op="head"))
    while not stop.is_set():
        try:
            if all_ready(store,peers,head):
                store.status("history","enabled")
                return True
        except (Failure,OSError,http.client.HTTPException):
            pass
        store.status("history","waiting for compatible peers")
        stop.wait(15)
    return False


def upgrade_possible(store,peers,query):
    epochs={store.meta()[0]}
    for peer in peers:
        for wire,start in ((replica.WIRE,store.start),(replica.HISTORY_WIRE,journal.START)):
            try:
                reply=query(peer,dict(v=wire,start=start,op="head"))
            except (OSError,http.client.HTTPException,Failure):
                continue
            if (reply.get("history")!=replica.HISTORY_WIRE or reply.get("v")!=wire or
                    reply.get("start")!=start or not reply.get("epoch")):
                return False
            epochs.add(reply["epoch"])
            break
        else:
            return False
    return len(peers)==3 and len(epochs)==4


def await_upgrade(store,peers,token,stop,promote):
    def query(peer,msg):
        with closing(transport.Tailnet(transport.endpoint(peer),port=PRIVATE_PORT,timeout=10)) as conn:
            return rpc(conn,token,msg)
    while not stop.wait(20):
        if upgrade_possible(store,peers,query) and not stop.is_set() and not daemon.STOP.exists():
            promote.set()
            stop.set()
            return
        store.status("history","v3 active, waiting for all upgrades")


def run(*, port=43119, api=transport.request, start=journal.START, token=None, history=False, promote=None):
    if token is None:
        token = os.environ.get("MESH_JOURNAL_TOKEN", "")
    peers = json.loads((state.ROOT / "journal-peers.json").read_text("utf-8-sig"))
    if not isinstance(peers, list) or not peers or len(peers) != len(set(peers)):
        raise Failure("expected unique peer URLs")
    for peer in peers:
        transport.endpoint(peer)
    if not token or token == transport.secret():
        raise Failure("use a separate MESH_JOURNAL_TOKEN")
    if api(LOCAL, "health").get("version") != "0.9.40":
        raise Failure("unverified local journal storage semantics")
    stop, rescan, ready = Event(), Event(), Event()
    database = DATABASE
    if history:
        database=state.ROOT/"history.sqlite"
        start=journal.START
        if not database.is_file() or len(peers)!=3:
            raise Failure("incomplete history installation")
    with state.exclusive(), state.legacy_guard(), closing(
            journal.Journal(database, api, start=start, scan_crystals=True,history=history)) as store:
        if history and not store.db.execute("SELECT 1 FROM history_flags WHERE name='prepared'").fetchone():
            raise Failure("history preflight required")
        store.offers_history = promote is not None
        if history:
            store.reconcile()
        with listener(store, token, port=port, ready=ready):
            daemon.STOP.unlink(missing_ok=True)
            daemon.PID.write_text(str(os.getpid()))
            Thread(target=daemon.monitor, args=(stop,), daemon=True).start()
            workers = [Thread(target=scans, args=(store, stop, rescan, ready))]
            watcher = Thread(target=watch, args=(store, stop, rescan, transport.events), daemon=True)
            try:
                watcher.start()
                workers[0].start()
                while not ready.wait(0.5):
                    if stop.is_set():
                        return 0
                    if not workers[0].is_alive():
                        raise Failure("scanner stopped")
                if history and not rendezvous(store,peers,token,stop):
                    return 0
                if promote is not None:
                    worker=Thread(target=await_upgrade,args=(store,peers,token,stop,promote))
                    worker.start()
                    workers.append(worker)
                for peer in peers:
                    worker = Thread(target=follow, args=(store, peer, token, stop))
                    worker.start()
                    workers.append(worker)
                while not stop.wait(1):
                    if promote is not None and promote.is_set():
                        break
                    if not all(worker.is_alive() for worker in [watcher, *workers]):
                        raise Failure("journal worker stopped")
            finally:
                stop.set()
                for worker in workers:
                    if worker.ident is not None:
                        worker.join()
                watcher.join(timeout=0.25)
                daemon.PID.unlink(missing_ok=True)
                daemon.STOP.unlink(missing_ok=True)
    return 0


def acceptance(conn, token):
    request = dict(v=replica.HISTORY_WIRE, start=journal.START)
    head = rpc(conn, token, dict(request, op="head"))
    reply = rpc(conn, token, dict(request, op="acceptance", epoch=head["epoch"]))
    if (reply.get("epoch") != head["epoch"] or reply.get("start") != journal.START
            or reply.get("v") != replica.HISTORY_WIRE
            or not isinstance(reply.get("digest"), str) or not replica.valid_key(reply["digest"])
            or not replica.integer(reply.get("blocked")) or type(reply.get("healthy")) is not bool):
        raise Failure("invalid comparison reply")
    return reply


def compare_history():
    """Query running peers, not just locally cached offsets. Do not write verification flags."""
    peers = json.loads((state.ROOT / "journal-peers.json").read_text("utf-8-sig"))
    if not isinstance(peers, list) or len(peers) != 3 or len(set(peers)) != 3:
        raise Failure("expected three distinct peers")
    hosts = [transport.endpoint(p) for p in peers]
    token = (state.ROOT / "journal.key").read_text("ascii").strip()
    if not token.isascii() or not token.isalnum() or not 32 <= len(token) <= 128 or token == transport.secret():
        raise Failure("invalid journal key")
    reports = []
    for host in [None] + hosts:
        try:
            conn = (transport.Tailnet(host, port=PRIVATE_PORT, timeout=60) if host else
                    http.client.HTTPConnection("127.0.0.1", 43119, timeout=60))
            with closing(conn):
                report = acceptance(conn, token)
            reports.append(report)
            print(host or "local", "digest", report["digest"][:16],
                  "blocked rows", report["blocked"], "links healthy", report["healthy"])
        except (Failure, OSError, http.client.HTTPException, ValueError, KeyError, TypeError):
            print(host or "local", "comparison unavailable")
    if len(reports) != 4 or len({r["epoch"] for r in reports}) != 4:
        print("Four distinct journals not verified")
        return 2
    equal = len({r["digest"] for r in reports}) == 1
    print("Mesh contents identical:", equal, "(native stores not compared)")
    return 0 if equal and all(r["healthy"] and not r["blocked"] for r in reports) else 1


def show():
    history=(state.ROOT/"history.active").is_file()
    database=state.ROOT/"history.sqlite" if history else DATABASE
    if not database.exists():
        print("No journal history")
        return
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        if history:
            print("history scopes:",dict(db.execute("SELECT scope,count(*) FROM current_rows GROUP BY scope")))
            print("review:",dict(db.execute("SELECT reason,count(*) FROM review GROUP BY reason")))
            print("retained undo records:",db.execute("SELECT count(*) FROM trash").fetchone()[0])
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='sync_window'").fetchone():
            print("sync after UTC:", db.execute("SELECT start FROM sync_window").fetchone()[0])
        print("head, retained after, scan boundary, full scan UTC:",
              *db.execute("SELECT head,floor,scanned,datetime(complete,'unixepoch') FROM journal_meta").fetchone())
        for row in db.execute("SELECT peer,seq,datetime(audited,'unixepoch') FROM offsets"):
            print("peer, confirmed, last reconciliation UTC:", *row)
        for row in db.execute("SELECT name,datetime(at,'unixepoch'),outcome FROM health"):
            print(*row)
        print("held after disappearance:", db.execute("SELECT count(*) FROM missing").fetchone()[0])
        print("native graph differences:", db.execute("SELECT count(*) FROM native_edges").fetchone()[0])
        print("preserved graph alternatives:", db.execute("SELECT count(*) FROM graph_alternatives").fetchone()[0])
        print("unresolved keys:", db.execute("SELECT count(DISTINCT k) FROM variants").fetchone()[0])
        if history:
            from . import conflict
            ready, review = conflict.summary(db)
            print("eligible for Mesh reconciliation:", ready)
            print("needs review by scope:", review)
            if db.execute("SELECT 1 FROM sqlite_master WHERE name='reconciled'").fetchone():
                print("preserved prior Mesh versions:", db.execute("SELECT count(*) FROM reconciled").fetchone()[0])
            print("Peer pending/conflicts describe one pull, not four-way equality.")
        print("blocked crystals:", db.execute("SELECT count(DISTINCT k) FROM crystal_conflicts").fetchone()[0])
        print("Mesh-only crystal editions:", db.execute("SELECT count(*) FROM crystal_alternatives").fetchone()[0])
        print("historical peer conflicts:", db.execute("SELECT count(*) FROM collisions").fetchone()[0])
