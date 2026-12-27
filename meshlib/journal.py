"""Private local replica index, durable sequence log and inbound acknowledgements."""
import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone, timedelta
from threading import RLock

from . import adapter, conflict, crystals, lifecycle
from .transport import Failure, LOCAL, request
from .state import stamp

START = "1970-01-01T00:00:00.000Z"
PAGE = 64
MAX_BYTES = 16 * 1024 * 1024


def encode(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def describe(scope, row):
    if scope == "tombstones":
        ident,ts = lifecycle.check_marker(row)
        return conflict.digest([row["target"],ident]),ts,conflict.digest(row)
    if scope == "lessons":
        lifecycle.validate(row)
        if row.get("deleted"):
            raise Failure("soft deletion requires a tombstone")
    elif scope == "crystals":
        crystals.sources(row)
    elif scope not in adapter.SCOPES:
        raise Failure("unknown collection")
    ident, ts = adapter.identity(scope, row)
    return conflict.digest([scope, ident]), ts, conflict.digest(adapter.portable(scope, adapter.stored_form(scope, row)))


def cutoff(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None or dt.microsecond % 1000 or dt < datetime.fromtimestamp(0, timezone.utc):
        raise Failure("start-after must be a timezone-aware date with millisecond precision")
    return stamp(dt)


def open_db(path, start):
    db = sqlite3.connect(path, timeout=20, check_same_thread=False)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS sync_window(singleton INTEGER PRIMARY KEY CHECK(singleton=1), start TEXT);
        CREATE TABLE IF NOT EXISTS journal_meta(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), epoch TEXT,
            head INTEGER, floor INTEGER, scanned TEXT, complete REAL);
        CREATE TABLE IF NOT EXISTS changes(seq INTEGER PRIMARY KEY, k TEXT);
        CREATE TABLE IF NOT EXISTS current_rows(
            k TEXT PRIMARY KEY, scope TEXT, ts INTEGER, hash TEXT, body BLOB,
            rev INTEGER, origin TEXT);
        CREATE TABLE IF NOT EXISTS offsets(
            peer TEXT PRIMARY KEY, epoch TEXT, seq INTEGER, audited REAL, checked REAL);
        CREATE TABLE IF NOT EXISTS missing(k TEXT PRIMARY KEY, observed REAL);
        CREATE TABLE IF NOT EXISTS native_edges(
            k TEXT PRIMARY KEY, body BLOB);
        CREATE TABLE IF NOT EXISTS graph_alternatives(
            k TEXT, hash TEXT, body BLOB, PRIMARY KEY(k,hash));
        CREATE TABLE IF NOT EXISTS crystal_conflicts(
            k TEXT, hash TEXT, peer TEXT, body BLOB, PRIMARY KEY(k,hash,peer));
        CREATE TABLE IF NOT EXISTS crystal_alternatives(
            k TEXT PRIMARY KEY, source_group TEXT);
        CREATE TABLE IF NOT EXISTS variants(
            k TEXT, local_hash TEXT, other_hash TEXT, body BLOB,
            PRIMARY KEY(k,local_hash,other_hash));
        CREATE TABLE IF NOT EXISTS collisions(
            k TEXT, local_hash TEXT, other_hash TEXT, peer TEXT,
            PRIMARY KEY(k,local_hash,other_hash,peer));
        CREATE TABLE IF NOT EXISTS scan_progress(
            singleton INTEGER PRIMARY KEY, since TEXT, cursor TEXT, boundary TEXT, full INTEGER,
            initial INTEGER);
        CREATE TABLE IF NOT EXISTS scanned_keys(k TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS scan_cursors(cursor TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS health(
            name TEXT PRIMARY KEY, at REAL, outcome TEXT);
    """)
    saved = db.execute("SELECT start FROM sync_window").fetchone()
    previous = db.execute("SELECT 1 FROM journal_meta").fetchone()
    if (saved and saved[0] != start) or (not saved and previous and start != START):
        db.close()
        raise Failure("journal already belongs to another start time")
    with db:
        db.execute("INSERT OR IGNORE INTO sync_window VALUES(1,?)", (start,))
        db.execute("INSERT OR IGNORE INTO journal_meta VALUES(1,?,0,0,NULL,0)", (uuid.uuid4().hex,))
    return db


class Journal:
    def __init__(self, path, api=request, retain=50000, start=START, *, scan_crystals=False, history=False):
        self.history = history
        self.scan_crystals = scan_crystals or history
        self.start = cutoff(start)
        self.start_ms = round(datetime.fromisoformat(self.start).timestamp()*1000)
        self.db = open_db(path, self.start)
        if history:
            lifecycle.init(self.db)
            self.db.execute("""CREATE TABLE IF NOT EXISTS reconciled(
                k TEXT, hash TEXT, body BLOB, PRIMARY KEY(k,hash))""")
        self.api = api
        self.retain = max(1, retain)
        self.lock = RLock()
        self.writer = RLock()
        self.scan_lock = RLock()
        self.roots = {}

    def close(self):
        with self.writer, self.lock:
            self.db.close()

    def meta(self):
        with self.lock:
            return self.db.execute("SELECT epoch,head,floor,scanned,complete FROM journal_meta").fetchone()

    def status(self, name, outcome):
        with self.lock, self.db:
            self.db.execute("INSERT OR REPLACE INTO health VALUES(?,?,?)", (name, time.time(), outcome))

    def hold(self, scope, ident):
        """A local disappearance is not permission to restore or propagate a delete."""
        key = conflict.digest([scope, ident])
        with self.writer, self.lock, self.db:
            if self.history:
                if self.db.execute("SELECT 1 FROM current_rows WHERE k=? AND scope='tombstones'",(key,)).fetchone():
                    return
                if self.db.execute("SELECT 1 FROM variants WHERE k=?",(key,)).fetchone():
                    lifecycle.review(self,key,"local disappearance during conflict",{"id":ident})
                    return
                lifecycle.remember(self,key)
            self.db.execute("INSERT OR REPLACE INTO missing VALUES(?,?)", (key, time.time()))
            self.db.execute("DELETE FROM current_rows WHERE k=?", (key,))
            self.db.execute("DELETE FROM variants WHERE k=?", (key,))
            self.db.execute("DELETE FROM native_edges WHERE k=?", (key,))
            self.roots.pop(key[:2], None)

    def held(self, key, observed):
        row = self.db.execute("SELECT observed FROM missing WHERE k=?", (key,)).fetchone()
        return bool(row and row[0] >= observed)

    def _put(self, key, scope, ts, digest, row, origin):
        # The event references the current version. Superseded versions remain
        # numbered but carry no payload. A later sequence always covers them.
        _, head, previous_floor, _, _ = self.meta()
        rev = head + 1
        raw = encode(row)
        if len(raw) > MAX_BYTES - 4096:
            raise Failure("record exceeds transfer limit")
        floor = max(previous_floor, rev - self.retain)
        self.db.execute("UPDATE journal_meta SET head=?,floor=?", (rev, floor))
        self.db.execute("INSERT INTO changes VALUES(?,?)", (rev, key))
        if floor > previous_floor:
            self.db.execute("DELETE FROM changes WHERE seq<=?", (floor,))
        self.db.execute("INSERT OR REPLACE INTO current_rows VALUES(?,?,?,?,?,?,?)",
                        (key, scope, ts, digest, raw, rev, origin))
        self.db.execute("DELETE FROM variants WHERE k=? AND local_hash<>?", (key, digest))
        if origin == LOCAL:
            self.db.execute("DELETE FROM missing WHERE k=?", (key,))
            if self.history:
                self.db.execute("DELETE FROM pending_delete WHERE k=?",(key,))
        if self.history and scope=="memories":
            self.db.execute("DELETE FROM replacements WHERE child=?",(key,))
            self.db.executemany("INSERT OR IGNORE INTO replacements VALUES(?,?)",
                ((conflict.digest(["memories",p]),key) for p in row.get("supersedes") or []
                 if isinstance(p,str) and p!=row["id"]))
        self.roots.pop(key[:2], None)
        if scope == "crystals":
            self.db.execute("DELETE FROM crystal_conflicts WHERE k=? AND hash=?", (key, digest))

    def _select(self, page, origin, observed):
        accepted, ties = {}, []
        for scope, rows in page.items():
            if scope=="tombstones" or (scope=="lessons" and not self.history):
                raise Failure("lifecycle protocol required")
            for row in rows:
                key, ts, digest = describe(scope, row)
                if ts <= self.start_ms:
                    if origin != LOCAL:
                        raise Failure("received record outside sync window")
                    continue
                if self.held(key, observed if origin == LOCAL else 0):
                    continue
                if self.history and scope in ("memories","lessons"):
                    if self.db.execute("SELECT 1 FROM delete_intent WHERE k=?",(key,)).fetchone():
                        continue
                    retired=self.db.execute("SELECT ts FROM current_rows WHERE k=? AND scope='tombstones'",(key,)).fetchone()
                    if retired:
                        if ts>=retired[0]:
                            lifecycle.review(self,key,"edit after deletion",row)
                        continue
                prev = accepted.get(key)
                prior = prev[1:3] if prev else self.db.execute(
                    "SELECT ts,hash FROM current_rows WHERE k=?", (key,)).fetchone()
                if prior:
                    if digest == prior[1]:
                        continue
                    if prior[0] == ts or scope in ("relations", "crystals"):
                        ties.append((key, prior[1], digest, origin, row))
                        continue
                    if ts < prior[0]:
                        continue
                if scope == "actions" and origin != LOCAL:
                    row = adapter.portable(scope, row)
                    native = self.db.execute("SELECT body FROM current_rows WHERE k=?", (key,)).fetchone()
                    ref = json.loads(native[0]).get("crystallizedInto") if native else None
                    if ref:
                        row = dict(row, crystallizedInto=ref)
                accepted[key] = (scope, ts, digest, row)
        return accepted, ties

    def reconcile(self):
        """Replay old ties under the single writer before starting history workers."""
        with self.writer, self.lock, self.db:
            if not self.history:
                return 0
            return sum(self._resolve(k, scope) for k, scope in conflict.candidates(self.db))

    def _resolve(self, key, scope):
        rows = conflict.editions(self.db, key)
        winner = conflict.decide(scope, rows)
        if winner is None:
            return False
        versions = [describe(scope, r) for r in rows]
        k, ts, h = describe(scope, winner)
        if k != key or any(v[:2] != (key, ts) for v in versions):
            return False
        if conflict.protected(self.db, key):
            return False
        for row, (_, _, old) in zip(rows, versions):
            if old != h:
                # No additional plaintext copy of a potentially sensitive value.
                self.db.execute("INSERT OR IGNORE INTO reconciled VALUES(?,?,?)",
                                (key, old, None if scope == "memories" else encode(row)))
        if h != versions[0][2]:
            if scope in ("graphNodes", "graphEdges"):
                self.db.execute("INSERT OR IGNORE INTO native_edges VALUES(?,?)",
                                (key, encode(rows[0])))
            self._put(key, scope, ts, h, winner, "mesh:reconciled")
        self.db.execute("DELETE FROM variants WHERE k=?", (key,))
        return True

    def _graph_tie(self, key, prior, peer, incoming, *, single_variant=False):
        current = self.db.execute(
            "SELECT body,scope FROM current_rows WHERE k=? AND hash=? AND scope IN ('graphEdges','graphNodes')",
            (key, prior)).fetchone()
        if not current:
            return False
        existing = json.loads(current[0])
        scope = current[1]
        winner = adapter.preferred_graph(scope, existing, incoming)
        if winner is None:
            return False
        if not single_variant and self.db.execute("SELECT 1 FROM variants WHERE k=?", (key,)).fetchone():
            return False
        other = incoming if winner is existing else existing
        self.db.execute("INSERT OR IGNORE INTO graph_alternatives VALUES(?,?,?)",
                        (key, conflict.digest(other), encode(other)))
        if winner is existing:
            if peer == LOCAL:
                self.db.execute("INSERT OR REPLACE INTO native_edges VALUES(?,?)",
                                (key, encode(incoming)))
            return True
        # The native LWW endpoint ignores equal timestamps. Promote the richer
        # observed version only in Mesh and retain proof of the native difference.
        if peer == LOCAL:
            self.db.execute("DELETE FROM native_edges WHERE k=?", (key,))
        else:
            self.db.execute("INSERT OR IGNORE INTO native_edges VALUES(?,?)", (key, current[0]))
        _, ts, digest = describe(scope, incoming)
        self._put(key, scope, ts, digest, incoming, peer)
        return True

    def ingest(self, page, origin=LOCAL, checkpoint=None, observed=None):
        # Source scans and SSE are observations. Only inbound remote rows POST.
        # Do not hold the SQLite transaction or block HTTP readers during the POST.
        with self.writer:
            with self.lock:
                tombs = []
                if self.history and "tombstones" in page:
                    page = dict(page)
                    tombs = page.pop("tombstones")
                changes, ties = self._select(page, origin, time.time() if observed is None else observed)
            rejected = 0
            for event in tombs:
                key,_,_ = describe("tombstones",event)
                if key in changes:
                    raise Failure("ambiguous deletion batch")
                reason = lifecycle.erase(self,key,event,origin)
                if reason:
                    lifecycle.review(self,key,reason,event)
                    rejected += 1
            blocked = []
            alternatives = []
            if origin != LOCAL and changes:
                payload = {}
                for scope, _, _, row in changes.values():
                    payload.setdefault(scope, []).append(row)
                batch = payload.pop("crystals", [])
                lessons = payload.pop("lessons", [])
                native = {k:v for k,v in changes.items() if v[0] in adapter.SCOPES}
                count = adapter.receive(payload, self.api)
                if count != len(native):
                    # A count alone cannot tell a lost reply from a newer local row.
                    self.verify(native)
                if batch:
                    blocked, alternatives = crystals.receive(self.api, batch)
                if lessons:
                    with self.lock:
                        previous = {}
                        for row in lessons:
                            prior=self.db.execute("SELECT body FROM current_rows WHERE k=?",
                                (describe("lessons",row)[0],)).fetchone()
                            if prior:
                                previous[row["id"]]=json.loads(prior[0])
                    for row in lifecycle.import_lessons(self.api,lessons,previous):
                        key=describe("lessons",row)[0]
                        lifecycle.review(self,key,"lesson conflict",row)
                        del changes[key]
                        rejected += 1
            with self.lock, self.db:
                for row in blocked:
                    key, _, digest = describe("crystals", row)
                    self.db.execute("INSERT OR IGNORE INTO crystal_conflicts VALUES(?,?,?,?)",
                                    (key, digest, origin, encode(row)))
                    del changes[key]
                for k, args in changes.items():
                    self._put(k, *args, origin)
                    if args[0] in ("graphEdges", "graphNodes"):
                        self.db.execute("DELETE FROM native_edges WHERE k=?", (k,))
                for row in alternatives:
                    key = describe("crystals", row)[0]
                    self.db.execute("INSERT OR REPLACE INTO crystal_alternatives VALUES(?,?)",
                                    (key, conflict.digest(crystals.sources(row))))
                if origin == LOCAL:
                    self.db.executemany("DELETE FROM crystal_alternatives WHERE k=?",
                        ((describe("crystals", r)[0],) for r in page.get("crystals", [])))
                    # Crystallization can update only the local pointer without
                    # changing updatedAt. Refresh it without issuing a new sequence.
                    for action in page.get("actions", []):
                        k, _, h = describe("actions", action)
                        if k not in changes:
                            self.db.execute("UPDATE current_rows SET body=? WHERE k=? AND hash=? AND body<>?",
                                            (encode(action), k, h, encode(action)))
                    for scope in ("graphEdges", "graphNodes"):
                        for row in page.get(scope, []):
                            k, _, h = describe(scope, row)
                            self.db.execute("""DELETE FROM native_edges WHERE k=? AND EXISTS
                                (SELECT 1 FROM current_rows WHERE k=? AND hash=?)""", (k,k,h))
                unresolved = len(blocked)+rejected
                revisit = {}
                for key, local, other, peer, row in ties:
                    if not self.history and self._graph_tie(key, local, peer, row):
                        continue
                    unresolved += 1
                    self.db.execute("INSERT OR IGNORE INTO collisions VALUES(?,?,?,?)",
                                    (key, local, other, peer))
                    self.db.execute("""INSERT OR IGNORE INTO variants
                        SELECT k,hash,?,? FROM current_rows WHERE k=? AND hash=?""",
                        (other, encode(row), key, local))
                    if self.history:
                        revisit.setdefault(key, []).append((local, peer, row))
                for key, group in revisit.items():
                    current = self.db.execute("SELECT scope,hash FROM current_rows WHERE k=?", (key,)).fetchone()
                    if not current or any(local != current[1] for local, _, _ in group):
                        continue
                    if conflict.protected(self.db, key):
                        continue
                    if self._resolve(key, current[0]):
                        unresolved -= len(group)
                        if current[0] in ("graphEdges", "graphNodes"):
                            for _, peer, row in group:
                                if peer == LOCAL:
                                    self.db.execute("""INSERT OR REPLACE INTO native_edges
                                        SELECT k,? FROM current_rows WHERE k=? AND hash<>?""",
                                        (encode(row), key, describe(current[0], row)[2]))
                    elif len(group) == 1 and current[0] in ("graphNodes", "graphEdges"):
                        local, peer, row = group[0]
                        if self.db.execute("SELECT count(*) FROM variants WHERE k=?", (key,)).fetchone()[0] == 1:
                            if self._graph_tie(key, local, peer, row, single_variant=True):
                                self.db.execute("DELETE FROM variants WHERE k=?", (key,))
                                unresolved -= 1
                if checkpoint:
                    self._save(*checkpoint)
            return len(changes)+len(tombs), unresolved

    def verify(self, changes):
        earliest = min(v[1] for v in changes.values())
        since = stamp(datetime.fromtimestamp((earliest-1)/1000, timezone.utc))
        cursor, seen, remaining = None, set(), set(changes)
        while remaining:
            page, cursor = adapter.export(self.api, LOCAL, since, cursor)
            observed = {}
            for scope, rows in page.items():
                for row in rows:
                    key, ts, digest = describe(scope, row)
                    if key in remaining:
                        if digest == changes[key][2]:
                            remaining.remove(key)
                        else:
                            observed.setdefault(scope, []).append(row)
            if observed:
                self.ingest(observed)
            if not cursor or cursor in seen:
                break
            seen.add(cursor)
        if remaining:
            raise Failure("partial receipt; retry after local verification")

    def offset(self, peer):
        with self.lock:
            return self.db.execute("SELECT epoch,seq,audited FROM offsets WHERE peer=?", (peer,)).fetchone()

    def _save(self, peer, epoch, seq, audited):
        self.db.execute("INSERT OR REPLACE INTO offsets VALUES(?,?,?,?,?)",
                        (peer, epoch, seq, audited, time.time()))

    def save(self, peer, epoch, seq, audited):
        with self.lock, self.db:
            self._save(peer, epoch, seq, audited)

    def items(self, bucket, after="", limit=PAGE):
        with self.lock:
            return self.db.execute(
                "SELECT k,ts,hash FROM current_rows WHERE k>=? AND k<? AND k>? ORDER BY k LIMIT ?",
                (bucket, bucket+"g", after, limit)).fetchall()

    def manifest(self):
        with self.lock:
            for i in range(256):
                bucket = f"{i:02x}"
                if bucket not in self.roots:
                    rows = self.items(bucket, limit=-1)
                    self.roots[bucket] = conflict.digest(rows) if rows else None
            return {k:v for k,v in self.roots.items() if v}

    def scan_page(self, full=False):
        """Read one upstream page. Persist progress only after successful ingestion."""
        with self.scan_lock:
            with self.lock, self.db:
                pos = self.db.execute("SELECT since,cursor,boundary,full,initial FROM scan_progress").fetchone()
                if not pos:
                    _, head, _, previous, _ = self.meta()
                    full = full or not previous
                    since = self.start if full else max(previous, self.start)
                    bound = max(self.start, stamp(datetime.now(timezone.utc) - timedelta(minutes=5)))
                    pos = (since, None, bound, int(full), head)
                    self.db.execute("INSERT INTO scan_progress VALUES(1,?,?,?,?,?)", pos)
            since, cursor, bound, full, initial = pos
            observed = time.time()
            page, nxt = adapter.export(self.api, LOCAL, since, cursor)
            if self.scan_crystals and not nxt:
                page["crystals"] = list(crystals.snapshot(self.api).values())
            if self.history and not nxt:
                raw = lifecycle.lessons(self.api, bool(full))
                page["lessons"] = [r for r in raw if not r.get("deleted")]
                for row in raw:
                    if row.get("deleted"):
                        self.hold("lessons",row["id"])
                if not full:
                    live={conflict.digest(["lessons",r["id"]]) for r in page["lessons"]}
                    with self.lock:
                        absent=[json.loads(body) for key,body in self.db.execute(
                            "SELECT k,body FROM current_rows WHERE scope='lessons' AND rev<=?",(initial,))
                            if key not in live]
                    for row in absent:
                        if lifecycle.lookup(self.api,"lessons",row) is None:
                            self.hold("lessons",row["id"])
            with self.writer:
                if nxt:
                    with self.lock:
                        if self.db.execute("SELECT 1 FROM scan_cursors WHERE cursor=?", (nxt,)).fetchone():
                            with self.db:
                                self.db.execute("DELETE FROM scanned_keys")
                                self.db.execute("DELETE FROM scan_progress")
                                self.db.execute("DELETE FROM scan_cursors")
                            raise Failure("local scan cursor loop; window reset")
                self.ingest(page, observed=observed)
                with self.lock, self.db:
                    if full:
                        self.db.executemany("INSERT OR IGNORE INTO scanned_keys VALUES(?)",
                            ((describe(s, r)[0],) for s, rows in page.items() for r in rows))
                    if nxt:
                        self.db.execute("INSERT INTO scan_cursors VALUES(?)", (nxt,))
                        self.db.execute("UPDATE scan_progress SET cursor=?", (nxt,))
                        return False
                    if full:
                        # Keep non-native editions only while their action set is
                        # still represented locally. Never resurrect deleted groups.
                        groups = {conflict.digest(crystals.sources(r)) for r in page.get("crystals", [])}
                        aliases = self.db.execute("SELECT k,source_group FROM crystal_alternatives").fetchall()
                        self.db.executemany("INSERT OR IGNORE INTO scanned_keys VALUES(?)",
                                            ((k,) for k,g in aliases if g in groups))
                        # A vanished local record is no longer advertised. Never
                        # turn absence in a non-snapshot scan into a remote DELETE.
                        if self.history:
                            self.db.execute("""INSERT OR IGNORE INTO review
                                SELECT k,'local disappearance during conflict',body FROM current_rows
                                WHERE k IN (SELECT k FROM variants) AND rev<=?
                                AND k NOT IN (SELECT k FROM scanned_keys)""",(initial,))
                            self.db.execute("""INSERT OR IGNORE INTO pending_delete SELECT k,body FROM current_rows
                                WHERE scope IN ('memories','lessons') AND rev<=?
                                AND k NOT IN (SELECT k FROM scanned_keys)""",(initial,))
                        self.db.execute("""INSERT OR REPLACE INTO missing SELECT k,? FROM current_rows
                                        WHERE scope!='tombstones' AND rev<=? AND k NOT IN (SELECT k FROM scanned_keys)""",
                                        (time.time(), initial))
                        self.db.execute("DELETE FROM current_rows WHERE k IN (SELECT k FROM missing)")
                        self.db.execute("DELETE FROM crystal_alternatives WHERE k IN (SELECT k FROM missing)")
                        self.db.execute("DELETE FROM variants WHERE k IN (SELECT k FROM missing)")
                        self.db.execute("DELETE FROM native_edges WHERE k IN (SELECT k FROM missing)")
                        self.roots.clear()
                        self.db.execute("DELETE FROM scanned_keys")
                        self.db.execute("UPDATE journal_meta SET complete=?", (time.time(),))
                    self.db.execute("UPDATE journal_meta SET scanned=?", (bound,))
                    self.db.execute("DELETE FROM scan_progress")
                    self.db.execute("DELETE FROM scan_cursors")
                    return True
