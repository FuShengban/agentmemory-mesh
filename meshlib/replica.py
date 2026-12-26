"""Mesh v1 read-only protocol. A puller owns its durable cursor for each source."""
import json
import re
import time
from .journal import PAGE, MAX_BYTES, describe
from .conflict import digest as fingerprint
from .adapter import portable
from .transport import Failure, LOCAL

WIRE = 3
HISTORY_WIRE = 4
HISTORY_INDEX_PAGE = 1024


def protocol(j):
    return HISTORY_WIRE if j.history else WIRE


HEX = re.compile("[a-f0-9]{64}")
BUDGET = MAX_BYTES - 2048


def check(ok):
    if not ok:
        raise Failure("invalid replication response or request")


def integer(n):
    return type(n) is int and 0 <= n < 2**63


def valid_key(k):
    return isinstance(k, str) and HEX.fullmatch(k)


def serve(j, message):
    """No writes, file access, arbitrary SQL or proxying offered to peers."""
    with j.lock:
        epoch, head, floor, scanned, _ = j.meta()
        if not scanned:
            raise Failure("source still indexing")
        check(message["v"] == protocol(j) and message.get("start") == j.start)
        op = message["op"]
        reply = dict(v=protocol(j), start=j.start, epoch=epoch, head=head, floor=floor)
        if op == "head":
            if j.history or getattr(j,"offers_history",False):
                reply["history"] = HISTORY_WIRE
            return reply
        check(message["epoch"] == epoch)
        if op == "acceptance":
            rows = j.db.execute("SELECT name,at,outcome FROM health WHERE name LIKE 'https://%'").fetchall()
            reply["healthy"] = len(rows) == 3 and all(
                0 <= time.time()-at <= 120 and re.fullmatch(r"seq=\d+ pending=0 conflicts=0", outcome)
                for _,at,outcome in rows)
            reply["blocked"] = sum(j.db.execute("SELECT COUNT(*) FROM "+name).fetchone()[0]
                                   for name in ("variants","crystal_conflicts","missing"))
            if j.history:
                reply["blocked"] += j.db.execute("SELECT count(*) FROM review").fetchone()[0]
            reply["digest"] = fingerprint(j.manifest())
            proof = j.db.execute("SELECT at,outcome FROM health WHERE name='verified'").fetchone()
            reply["verified"] = bool(proof and 0 <= time.time()-proof[0] < 900 and proof[1] == reply["digest"])
            return reply
        if op=="replacement" and j.history:
            key=message["key"]
            check(valid_key(key))
            rows=j.db.execute("""SELECT c.body FROM replacements r JOIN current_rows c ON c.k=r.child
                 WHERE r.parent=? AND c.scope='memories' AND json_extract(CAST(c.body AS TEXT),'$.isLatest') IS NOT 0
                 LIMIT 2""",(key,)).fetchall()
            reply["child"] = json.loads(rows[0][0]) if len(rows)==1 else None
        elif op == "manifest":
            reply["roots"] = j.manifest()
        elif op == "index":
            buckets, after = message["buckets"], message["after"]
            check(isinstance(buckets, list) and 0 < len(buckets) <= 32)
            check(after == "" or valid_key(after) and len(buckets) == 1 and after.startswith(buckets[0]))
            result = {}
            for prefix in buckets:
                check(re.fullmatch("[a-f0-9]{2}", prefix))
                result[prefix] = j.items(prefix, after,HISTORY_INDEX_PAGE if j.history else PAGE)
            reply["index"] = result
            if j.history:
                live=j.manifest()
                reply["roots"]={b:live.get(b) for b in buckets}
        elif op == "rows":
            keys = message["keys"]
            check(isinstance(keys, list) and 0 < len(keys) <= PAGE and all(map(valid_key, keys)))
            rows, size = [], 0
            for k in keys:
                value = j.db.execute("SELECT scope,body FROM current_rows WHERE k=?", (k,)).fetchone()
                if value is None:
                    raise Failure("snapshot moved")
                size += len(value[1]) + 128
                if size > BUDGET:
                    break
                rows.append([value[0], portable(value[0], json.loads(value[1]))])
            reply["rows"] = rows
        elif op == "changes":
            after = message["after"]
            check(integer(after) and floor <= after <= head)
            # Keep repeated and relayed payloads off the wire. Superseded
            # sequence numbers are explicit placeholders, never silent gaps.
            reply["changes"] = j.db.execute("""
                SELECT c.seq,r.k,r.ts,r.hash FROM changes c
                LEFT JOIN current_rows r ON c.seq=r.rev AND c.k=r.k
                WHERE c.seq>? ORDER BY c.seq LIMIT ?""", (after, PAGE)).fetchall()
        else:
            raise Failure("unknown operation")
        return reply


def apply_diff(j, peer, call, entries, checkpoint=None, stop=None):
    wanted = {}
    with j.lock:
        for key, ts, h in entries:
            check(valid_key(key) and type(ts) is int and ts > j.start_ms and valid_key(h))
            if j.held(key, 0) and not j.history:
                continue
            found = j.db.execute("SELECT ts,hash,scope FROM current_rows WHERE k=?", (key,)).fetchone()
            if found and h != found[1] and j.db.execute(
                    "SELECT 1 FROM variants WHERE k=? AND local_hash=? AND other_hash=?",
                    (key, found[1], h)).fetchone():
                with j.db:
                    j.db.execute("INSERT OR IGNORE INTO collisions VALUES(?,?,?,?)",
                                 (key, found[1], h, peer))
                continue
            if not found or (h != found[1] and (ts >= found[0] or found[2] in ("relations", "crystals")
                                                or j.history and found[2] in ("memories","lessons"))):
                wanted[key] = (ts, h)
    if not wanted and checkpoint:
        j.save(*checkpoint)
    sent = conflicts = 0
    while wanted:
        if stop and stop.is_set():
            raise Failure("stopped")
        keys = list(wanted)[:PAGE]
        rows = call("rows", keys=keys)["rows"]
        check(isinstance(rows, list) and 0 < len(rows) <= len(keys))
        page = {}
        for k, (scope, row) in zip(keys, rows):
            key, ts, h = describe(scope, row)
            check(key == k and wanted.pop(key) == (ts, h))
            if j.history and scope=="memories" and row.get("isLatest") is False:
                from . import lifecycle
                child = call("replacement",key=k)["child"]
                if not lifecycle.publish_first(j,peer,row,child):
                    lifecycle.review(j,k,"unconfirmed replacement",row)
                    conflicts += 1
                    continue
            page.setdefault(scope, []).append(row)
        n, c = j.ingest(page, peer, checkpoint if not wanted else None)
        sent += n
        conflicts += c
    return sent, conflicts


def repair(j, peer, call, stop=None):
    page_size=HISTORY_INDEX_PAGE if j.history else PAGE
    roots = call("manifest")["roots"]
    local = j.manifest()
    check(isinstance(roots, dict) and len(roots) <= 256)
    missing = []
    for bucket, digest in roots.items():
        check(re.fullmatch("[a-f0-9]{2}", bucket) and valid_key(digest))
        if local.get(bucket) != digest:
            missing.append(bucket)
    sent = conflicts = 0
    for start in range(0, len(missing), 32):
        if stop and stop.is_set():
            raise Failure("stopped")
        buckets = missing[start:start+32]
        reply = call("index", buckets=buckets, after="")
        indexes = reply["index"]
        check(isinstance(indexes, dict) and set(indexes) == set(buckets))
        group = []
        for bucket in buckets:
            index = indexes[bucket]
            observed, after = [], ""
            while True:
                check(isinstance(index, list) and len(index) <= page_size)
                for key, ts, h in index:
                    check(valid_key(key) and key.startswith(bucket) and key > after)
                    after = key
                    observed.append([key, ts, h])
                if len(index) < page_size:
                    break
                if stop and stop.is_set():
                    raise Failure("stopped")
                index = call("index", buckets=[bucket], after=after)["index"][bucket]
            # V4 provides the bucket digest under the same read lock as the
            # first page. Concurrent changes still follow the sampled head.
            expected=reply["roots"][bucket] if j.history else roots[bucket]
            check((fingerprint(observed) if observed else None) == expected)
            group.extend(observed)
        n, c = apply_diff(j, peer, call, group, stop=stop)
        sent += n
        conflicts += c
    return sent, conflicts


def pull(j, peer, remote, *, audit=False, stop=None, pages=16):
    """One worker per source. Bound each tick so a large backlog cannot starve checks."""
    check(peer != LOCAL)
    wire = protocol(j)
    info = remote({"v": wire, "op": "head", "start": j.start})
    epoch, target, floor = info["epoch"], info["head"], info["floor"]
    check(info["v"] == wire and info.get("start") == j.start and re.fullmatch("[0-9a-f]{32}", epoch) and
          integer(target) and integer(floor) and floor <= target)
    if epoch == j.meta()[0]:
        raise Failure("self or cloned source")

    def call(op, **params):
        reply = remote(dict(v=wire, start=j.start, op=op, epoch=epoch, **params))
        check(reply["v"] == wire and reply.get("start") == j.start and reply["epoch"] == epoch and
              integer(reply["head"]) and reply["head"] >= target)
        return reply

    pos = j.offset(peer)
    reset = not pos or pos[0] != epoch or not floor <= pos[1] <= target
    sent = conflicts = 0
    if reset or audit or pos[2] < j.meta()[4] or time.time() - pos[2] >= 86400:
        # Snapshot covers all changes through the head sampled BEFORE the scan.
        # Anything concurrent remains in the next delta, even when the snapshot
        # happened to include it already.
        sent, conflicts = repair(j, peer, call, stop)
        pos = (epoch, target, time.time())
        j.save(peer, *pos)
    _, seq, audited = pos
    for _ in range(pages):
        if seq >= target or (stop and stop.is_set()):
            break
        reply = call("changes", after=seq)
        changes = reply["changes"]
        if not (integer(reply["floor"]) and reply["floor"] <= seq and
                isinstance(changes, list) and 0 < len(changes) <= PAGE and
                all(isinstance(change, (tuple, list)) and len(change) == 4 and
                    integer(change[0]) and change[0] == seq + i
                    for i, change in enumerate(changes, 1))):
            # Preserve the last confirmed offset; next poll must reconcile.
            j.save(peer, epoch, seq, 0)
            raise Failure("sequence gap; reconciliation required")
        entries = []
        for serial, key, ts, h in changes:
            check(serial <= reply["head"])
            seq = serial
            if key is None:
                check(ts is None and h is None)
            else:
                entries.append((key, ts, h))
        n, c = apply_diff(j, peer, call, entries, (peer, epoch, seq, audited), stop)
        sent += n
        conflicts += c
    return dict(seq=seq, head=target, received=sent, conflicts=conflicts,
                pending=max(0, target-seq), reset=reset)
