"""AgentMemory mesh wire formats. Reject ambiguous success responses."""
import re
from datetime import datetime
from urllib.parse import urlencode
from .transport import LOCAL, Failure

SCOPES = ("memories", "actions", "semantic", "procedural", "relations", "graphNodes", "graphEdges")


def export(api, peer, since, cursor, *, clock=None):
    query = dict(since=since, limit=5000)
    if cursor:
        query["cursor"] = cursor
    # Every page causes another collection scan. Preserve the same cursor
    # when reducing the row limit for unusually large responses.
    while True:
        try:
            page = api(peer, "export?" + urlencode(query))
            break
        except Failure as exc:
            if str(exc) not in {"response too large", "HTTP 413"} or query["limit"] == 1:
                raise
            query["limit"] = max(1, query["limit"] // 2)
    if clock is not None and getattr(page, "source_start", None):
        clock.append(page.source_start)
    nxt = page.get("nextCursor")
    if nxt is not None and (not isinstance(nxt, str) or not nxt):
        raise Failure("invalid cursor")
    if (page.get("success", True) is not True or page.get("ok", True) is not True
            or set(page) - set(SCOPES) - {"nextCursor", "success", "ok"}
            or not all(isinstance(page.get(k), list) for k in SCOPES)):
        raise Failure("unsupported export schema")
    return {k: page[k] for k in SCOPES}, nxt


def identity(scope, item):
    if not isinstance(item, dict):
        raise Failure("invalid record")
    fields = ["id"]
    ts = item.get("updatedAt")
    if scope == "crystals":
        ts = item.get("createdAt")
    elif scope == "relations":
        fields = ["sourceId", "targetId", "type"]
        ts = item.get("createdAt")
    elif scope == "graphEdges":
        fields += ["sourceNodeId", "targetNodeId", "type"]
        ts = item.get("createdAt")
    elif scope == "graphNodes":
        fields.append("type")
        ts = ts or item.get("createdAt")
        if not isinstance(item.get("name"), str) or not isinstance(item.get("properties"), dict):
            raise Failure("invalid node")
    if not all(isinstance(item.get(k), str) and item[k] for k in fields):
        raise Failure("invalid identity")
    try:
        date = datetime.fromisoformat(ts)
        if date.tzinfo is None:
            raise ValueError
    except (ValueError, TypeError):
        raise Failure("invalid record time") from None
    key = [item[k] for k in fields] if scope == "relations" else item["id"]
    return key, round(date.timestamp() * 1000)


def receive(payload, api):
    n = sum(map(len, payload.values()))
    if not n:
        return 0
    try:
        result = api(LOCAL, "receive", payload)
    except Failure as exc:
        if str(exc) != "HTTP 413" or n < 2:
            raise
        left, right = {}, {}
        cut = n // 2
        for key, rows in payload.items():
            left[key], right[key] = rows[:cut], rows[cut:]
            cut = max(0, cut - len(rows))
        return receive(left, api) + receive(right, api)
    count = result.get("accepted")
    if (result.get('success') is not True or type(count) is not int or not 0 <= count <= n or result.get("error") or
            result.get("errors") or result.get("rejected") or result.get("ok") is False):
        raise Failure("invalid acknowledgement")
    return count


def stored_form(scope, row):
    """0.9.40 persistGraphRecords/bounded: insertion-order uniqueness, then tail 32."""
    if scope not in ("graphNodes", "graphEdges"):
        return row
    ids = row.get("sourceObservationIds", [])
    if not isinstance(ids, list) or not all(isinstance(value, str) for value in ids):
        raise Failure("unsupported graph provenance")
    return {**row, "sourceObservationIds": list(dict.fromkeys(ids))[-32:]}


def edge_extension(short, long):
    """True only when one real, current edge adds evidence without losing or reordering it."""
    field = "sourceObservationIds"
    a, b = short.get(field), long.get(field)
    if not isinstance(a, list) or not isinstance(b, list) or not 0 < len(a) < len(b) <= 32:
        return False
    if short.get("stale") or short.get("isLatest") is False:
        return False
    if not all(isinstance(x, str) and x.strip() for x in a + b):
        return False
    keys = set(a)
    if len(keys) != len(a) or len(set(b)) != len(b) or [x for x in b if x in keys] != a:
        return False
    def other(row):
        import json
        return json.dumps({k:v for k,v in row.items() if k != field},
                          sort_keys=True, separators=(",", ":"), allow_nan=False)
    return other(short) == other(long)


def portable(scope, row):
    """0.9.40 creates machine-local crystal objects outside the seven mesh scopes."""
    if scope == "actions" and "crystallizedInto" in row:
        ref = row["crystallizedInto"]
        if not isinstance(ref, str) or not re.fullmatch(r"crys_[a-z0-9]+_[0-9a-f]{12}", ref):
            raise Failure("unrecognized crystal reference")
        return {k:v for k,v in row.items() if k != "crystallizedInto"}
    return row
