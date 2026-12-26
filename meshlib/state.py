import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
import sqlite3
from contextlib import contextmanager, closing
from datetime import datetime, timezone
from .transport import HOME, ROOT, LOCAL, Failure, endpoint, request

DB = ROOT / "progress.sqlite"
CONFIG = ROOT / "peers.json"


def stamp(t):
    return t.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def baseline(entry):
    resume = entry.get("pull_resume") or {}
    since = resume.get("since") or entry.get("pull")
    if not since or datetime.fromisoformat(since).tzinfo is None:
        raise Failure("missing pull baseline")
    # The legacy page limit and snapshot time may differ. Replay this window.
    return since, None, None


def connect(path):
    db = sqlite3.connect(path, timeout=15)
    db.execute("CREATE TABLE IF NOT EXISTS progress(peer TEXT PRIMARY KEY, since TEXT, cursor TEXT, boundary TEXT)")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS versions(
        key TEXT PRIMARY KEY, ts INTEGER, digest TEXT, origin TEXT);
    CREATE TABLE IF NOT EXISTS conflicts(
        key TEXT, ts INTEGER, digest TEXT, origin TEXT, previous TEXT, previous_origin TEXT,
        PRIMARY KEY(key, ts, digest));
    CREATE TABLE IF NOT EXISTS status(
        peer TEXT PRIMARY KEY, checked TEXT, outcome TEXT, elapsed REAL,
        fetched INTEGER, sent INTEGER, accepted INTEGER, conflicts INTEGER);
    CREATE TABLE IF NOT EXISTS cursors(
        peer TEXT, cursor TEXT, PRIMARY KEY(peer,cursor));
    CREATE TABLE IF NOT EXISTS stream(
        peer TEXT PRIMARY KEY, checked TEXT, outcome TEXT, events INTEGER, accepted INTEGER);
    """)
    return db


def registered():
    """Obtain peer addresses from AgentMemory with no dependency on bridge files."""
    peers = {}
    for item in request(LOCAL, "peers")["peers"]:
        url = item["url"].rstrip("/")
        if url in peers:
            raise Failure("duplicate peer")
        peers[url] = item["name"]
    return peers


def discover():
    legacy = HOME / "bridge" / "mesh_state.json"
    state = json.loads(legacy.read_text("utf-8-sig")) if legacy.exists() else {}
    return {url: baseline(state[name]) if name in state else None
            for url,name in registered().items()}



def prepare(peers):
    if not peers or not all(peers.values()):
        raise Failure("missing legacy progress")
    for peer in peers:
        endpoint(peer)
    ROOT.mkdir(mode=0o700, exist_ok=True)
    with NamedTemporaryFile("w", dir=ROOT, delete=False, encoding="utf-8") as out:
        tmp = Path(out.name)
        json.dump({url: {"pull": pos[0]} for url, pos in peers.items()}, out, indent=2)
    try:
        os.link(tmp, CONFIG)  # Atomic publish; never replace an existing configuration.
    finally:
        tmp.unlink(missing_ok=True)


def jobs():
    config = json.loads(CONFIG.read_text("utf-8-sig"))
    if not isinstance(config, dict) or not config:
        raise Failure("missing peers")
    for peer in config:
        endpoint(peer)
    return [(peer, baseline(entry)) for peer, entry in config.items()]


@contextmanager
def exclusive():
    with closing(sqlite3.connect(ROOT / "lock.sqlite", timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError:
            raise Failure("another instance active") from None
        yield

@contextmanager
def legacy_guard(bridge=None):
    """Use the same mkdir + live PID protocol as the legacy Windows bridge."""
    bridge = bridge or HOME / "bridge"
    if not (bridge / "mesh_sync.py").exists():
        yield
        return
    lock = bridge / "mesh_sync.lock"
    pid = lock / "pid"
    owner = str(os.getpid())
    try:
        lock.mkdir()
    except FileExistsError:
        raise Failure("legacy mesh busy; wait for the current round") from None
    try:
        with pid.open("x", encoding="ascii") as f:
            f.write(owner)
        yield
    finally:
        if pid.exists() and pid.read_text("ascii") == owner:
            pid.unlink()
            lock.rmdir()


def migration_sources():
    from datetime import timedelta
    peers = discover()
    if not peers or not all(peers.values()):
        raise Failure("incomplete legacy ledger")
    # Replay a full hour across handover, including the old end-time checkpoint.
    return {p: (stamp(datetime.fromisoformat(pos[0]) - timedelta(hours=1)), None, None)
            for p, pos in peers.items()}
