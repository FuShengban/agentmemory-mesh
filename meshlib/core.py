from datetime import datetime, timezone, timedelta
from threading import Lock
from . import adapter, conflict
from .state import stamp
from .transport import Failure, request

# Concurrent network reads, serialized local merge and checkpoint.
merge = Lock()


def boundary():
    return stamp(datetime.now(timezone.utc) - timedelta(seconds=60))


def apply_event(db, peer, item, api=request, stop=None):
    """Event delivery never moves a scan checkpoint."""
    with merge:
        if stop and stop.is_set():
            return 0
        batch, versions, conflicts = conflict.select(db, peer, {"memories": [item]})
        accepted = adapter.receive(batch, api)
        with db:
            conflict.record(db, versions, conflicts)
        return accepted


def sync(db, peer, start, api=request, *, lane="", pages=None, stop=None):
    key = lane + peer
    row = db.execute("SELECT since,cursor,boundary FROM progress WHERE peer=?", (key,)).fetchone()
    since, cursor, bound = row or start
    bound = bound or boundary()
    seen = set()
    stats = [0, 0, 0, 0]
    while True:
        if stop and stop.is_set():
            return stats, False
        seen.add(cursor)
        page, nxt = adapter.export(api, peer, since, cursor)
        if nxt and (nxt in seen or db.execute(
                'SELECT 1 FROM cursors WHERE peer=? AND cursor=?', (key, nxt)).fetchone()):
            raise Failure("cursor loop")
        with merge:
            if stop and stop.is_set():
                return stats, False
            batch, versions, conflicts = conflict.select(db, peer, page)
            accepted = adapter.receive(batch, api)
            with db:
                conflict.record(db, versions, conflicts)
                if nxt:
                    db.execute("INSERT INTO cursors VALUES(?,?)", (key, nxt))
                else:
                    db.execute("DELETE FROM cursors WHERE peer=?", (key,))
                db.execute("INSERT OR REPLACE INTO progress VALUES(?,?,?,?)",
                           (key, since if nxt else bound, nxt, bound if nxt else None))
            stats[0] += sum(map(len, page.values()))
            stats[1] += sum(map(len, batch.values()))
            stats[2] += accepted
            stats[3] += len(conflicts)
        if not nxt:
            return stats, True
        if pages is not None and len(seen) >= pages:
            return stats, False
        cursor = nxt
