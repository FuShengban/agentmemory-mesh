from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
from . import state, adapter, conflict
from .scheduler import reason
from .transport import LOCAL, request, endpoint, address


def probe(peer):
    try:
        health = request(peer, "health")
        print(peer, health.get("version", "?"), health.get("status", "?"))
        return bool(health.get("version")) and health.get("status") != "critical"
    except Exception as exc:
        print(peer, reason(exc))
        return False


def check(remote=False):
    peers = state.discover()
    print(f"registered={len(peers)} legacy_pull={sum(bool(v) for v in peers.values())}")
    ok = probe(LOCAL)
    if state.CONFIG.exists():
        peers = dict(state.jobs())
    if not peers:
        print("no registered or configured peers")
        ok = False
    if remote and not state.CONFIG.exists():
        raise state.Failure("remote checks need reviewed peers.json")
    for peer in peers:
        try:
            address(endpoint(peer))
            print(peer, "tailnet DNS ok")
        except Exception as exc:
            print(reason(exc))
            ok = False
    if remote:
        with ThreadPoolExecutor() as pool:
            results = list(pool.map(probe, dict(state.jobs())))
            ok = ok and all(results)
    if state.DB.exists():
        with closing(sqlite3.connect(state.DB.as_uri() + "?mode=ro", uri=True)) as db:
            integrity = db.execute("PRAGMA quick_check").fetchone()[0]
            print("ledger:", integrity)
            ok = ok and integrity == "ok"
    return int(not ok)


def inventory(peer, since, api=request):
    hashes, seen, cursor = {}, set(), None
    while True:
        page, cursor = adapter.export(api, peer, since, cursor)
        for scope, items in page.items():
            for item in items:
                key, _ = adapter.identity(scope, item)
                hashes[conflict.digest([scope, key])] = conflict.digest(item)
        if not cursor:
            return hashes
        if cursor in seen:
            raise state.Failure("cursor loop")
        seen.add(cursor)


def compare(since):
    state.baseline({"pull": since})
    local = inventory(LOCAL, since)
    mismatch = False
    for peer, _ in state.jobs():
        remote = inventory(peer, since)
        missing = len(remote.keys() - local.keys())
        extra = len(local.keys() - remote.keys())
        changed = sum(local[k] != remote[k] for k in local.keys() & remote.keys())
        print(peer, f"remote_only={missing} local_only={extra} different={changed}")
        mismatch |= bool(missing or extra or changed)
    return int(mismatch)
