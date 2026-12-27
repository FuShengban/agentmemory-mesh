"""Compare observed versions without retaining memory bodies."""
from hashlib import sha256
from collections import Counter
from datetime import datetime
import re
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


def unchanged(rows, excluded):
    return len({digest({k: v for k, v in r.items() if k not in excluded})
                for r in rows}) == 1


def decay(row):
    value = row.get("strength")
    if type(value) not in (float, int) or not 0 <= value <= 1:
        return None
    if "lastDecayedAt" not in row:
        return float("-inf")
    try:
        when = datetime.fromisoformat(row["lastDecayedAt"])
        return when.timestamp() if when.tzinfo else None
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def decide(scope, rows):
    """Return a reproducible Mesh row, or None to keep all versions for review."""
    if scope in ("semantic", "procedural") and unchanged(rows, {"strength", "lastDecayedAt"}):
        dates = [decay(r) for r in rows]
        if None not in dates and len(set(dates)) > 1:
            newest = [r for r, t in zip(rows, dates) if t == max(dates)]
            if len({digest(r) for r in newest}) == 1:
                return newest[0]
    if scope in ("graphEdges", "graphNodes") and unchanged(rows, {"sourceObservationIds"}):
        ids = set()
        for r in rows:
            refs = r.get("sourceObservationIds")
            if (r.get("stale") or r.get("isLatest") is False or
                    not isinstance(refs, list) or not 0 < len(refs) <= 32 or
                    not all(isinstance(i, str) and i.strip() for i in refs)
                    or len(set(refs)) != len(refs)):
                return None
            ids.update(refs)
        # A full native sliding window loses ordering information on the next append.
        if len(ids) < 32:
            return dict(rows[0], sourceObservationIds=sorted(ids))
        # Keep a real window intact; archived editions retain the other sources.
        return max(rows, key=lambda r: (len(r["sourceObservationIds"]), digest(r)))
    if scope == "memories" and unchanged(rows, {"content"}):
        # Only accept an existing redacted edition with identical surrounding text.
        marker = "[REDACTED_SECRET]"
        for r in rows:
            body = r.get("content")
            if not isinstance(body, str) or body.count(marker) != 1:
                continue
            left, right = body.split(marker)
            if not left or not right:
                continue
            pattern = re.compile(re.escape(left) + r"[A-Za-z]{1,32}:<[A-Za-z]{1,32}>" + re.escape(right))
            if all(isinstance(x.get("content"), str) and
                   (x["content"] == body or pattern.fullmatch(x["content"])) for x in rows):
                return r
    if scope == "crystals":
        # Do not invent text, combine incompatible conclusions or change attribution.
        fields = ("lessons", "keyOutcomes", "filesAffected")
        if not unchanged(rows, fields):
            return None
        for r in rows:
            for field in fields:
                values = r.get(field)
                if field in r and (not isinstance(values, list) or
                        not all(isinstance(v, str) and v.strip() for v in values)):
                    return None
        for r in rows:
            if all(all(field not in x or (field in r and
                       r[field][:len(x[field])] == x[field]) for field in fields) for x in rows):
                return r
    return None


def candidates(db):
    return db.execute("""SELECT DISTINCT c.k,c.scope FROM variants v
        JOIN current_rows c ON c.k=v.k AND c.hash=v.local_hash""").fetchall()


def editions(db, key):
    return [json.loads(b) for b, in db.execute("""
        SELECT body FROM current_rows WHERE k=?
        UNION ALL SELECT body FROM variants WHERE k=?""", (key, key))]


def protected(db, key):
    return db.execute("""SELECT 1 FROM review WHERE k=?
        UNION ALL SELECT 1 FROM pending_delete WHERE k=?
        UNION ALL SELECT 1 FROM delete_intent WHERE k=?
        UNION ALL SELECT 1 FROM missing WHERE k=? LIMIT 1""", (key,)*4).fetchone()


def summary(db):
    ready, review = Counter(), Counter()
    for key, scope in candidates(db):
        rows = editions(db, key)
        times = {identity(scope, r)[1] for r in rows} if scope == "crystals" else {None}
        held = protected(db, key)
        target = ready if not held and len(times) == 1 and decide(scope, rows) is not None else review
        target[scope] += 1
    return dict(sorted(ready.items())), dict(sorted(review.items()))
