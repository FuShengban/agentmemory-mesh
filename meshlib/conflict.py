"""Compare observed versions without retaining memory bodies."""
from hashlib import sha256
import json
from .adapter import identity


def digest(value):
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return sha256(data.encode()).hexdigest()


def select(db, peer, page):
    pending, versions, conflicts = {}, {}, []
    for scope, rows in page.items():
        for row in rows:
            ident, ts = identity(scope, row)
            key, content = digest([scope, ident]), digest(row)
            prev = versions.get(key) or db.execute(
                "SELECT ts,digest,origin FROM versions WHERE key=?", (key,)).fetchone()
            if prev:
                if content == prev[1]:
                    continue
                if ts == prev[0] or scope == "relations":
                    conflicts.append((key, ts, content, peer, prev[1], prev[2]))
                    continue
                if ts < prev[0]:
                    continue
            versions[key] = (ts, content, peer)
            pending.setdefault(scope, {})[key] = row
    return {k: list(v.values()) for k, v in pending.items()}, versions, conflicts


def record(db, versions, conflicts):
    db.executemany("INSERT OR REPLACE INTO versions VALUES(?,?,?,?)",
                   ((key, *value) for key, value in versions.items()))
    db.executemany("INSERT OR IGNORE INTO conflicts VALUES(?,?,?,?,?,?)", conflicts)
