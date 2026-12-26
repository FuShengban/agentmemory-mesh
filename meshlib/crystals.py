"""Immutable AgentMemory 0.9.40 crystals. Never invoke the generation API."""
from .transport import LOCAL, Failure

LIMIT = 100000


def sources(row):
    if not isinstance(row, dict) or not isinstance(row.get("narrative"), str):
        raise Failure("invalid crystal")
    for name in ("sourceActionIds", "keyOutcomes", "lessons", "filesAffected"):
        values = row.get(name)
        if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
            raise Failure("invalid crystal array")
    ids = row["sourceActionIds"]
    if not ids or not all(ids) or len(set(ids)) != len(ids):
        raise Failure("invalid crystal sources")
    return tuple(sorted(ids))


def snapshot(api):
    # This endpoint has no cursor. Never treat a capped response as complete.
    result = api(LOCAL, f"crystals?limit={LIMIT}")
    rows = result.get("crystals")
    if (result.get("success") is not True or not isinstance(rows, list)
            or len(rows) >= LIMIT or result.get("hasMore") or result.get("nextCursor")):
        raise Failure("incomplete crystal list")
    index = {}
    for row in rows:
        sources(row)
        ident = row.get("id")
        if not isinstance(ident, str) or not ident or ident in index:
            raise Failure("invalid or repeated crystal ID")
        index[ident] = row
    return index


def receive(api, rows):
    current = snapshot(api)
    known = {sources(row) for row in current.values()}
    pending = []
    blocked = []
    alternatives = []
    for row in rows:
        ident = row["id"]
        if current.get(ident) == row:
            continue
        group = sources(row)
        if ident in current:
            blocked.append(row)
            continue
        if group in known:
            alternatives.append(row)
            continue
        known.add(group)
        pending.append(row)
    if not pending:
        return blocked, alternatives
    export = dict(version="0.9.40", sessions=[], observations={}, memories=[],
                  summaries=[], crystals=pending)
    result = api(LOCAL, "import", dict(strategy="skip", exportData=export))
    if result.get("success") is not True or result.get("strategy") != "skip":
        raise Failure("crystal import failed")
    actual = snapshot(api)
    if any(actual.get(row["id"]) != row for row in pending):
        raise Failure("crystal readback mismatch")
    return blocked, alternatives
