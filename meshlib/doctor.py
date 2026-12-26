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

def audit(peers, since, api=request, limit=20, rehearse=False, trial=False):
    """One read per node per page. Compare all directions without storing payloads."""
    import time
    from itertools import combinations

    state.baseline({"pull": since})
    nodes = [LOCAL, *peers]
    if len(nodes) < 2 or len(set(nodes)) != len(nodes):
        raise state.Failure("missing or duplicate peers")

    def inspect(node):
        started = time.monotonic()
        inventory = {}
        pages = []
        size = 0
        seen = set()
        cursor = None
        for _ in range(limit):
            page, cursor = adapter.export(api, node, since, cursor)
            if rehearse or trial:
                import json
                size += len(json.dumps(page))
                if size > 16_000_000:
                    raise state.Failure("rehearsal exceeds memory budget")
                pages.append(dict(page, nextCursor=cursor))
            for scope, records in page.items():
                for item in records:
                    key, ts = adapter.identity(scope, item)
                    ident = conflict.digest([scope, key])
                    value = (ts, conflict.digest(item))
                    if ident in inventory and inventory[ident] != value:
                        raise state.Failure("unstable snapshot")
                    inventory[ident] = value
            if not cursor:
                return inventory, round(time.monotonic() - started, 2), pages
            if cursor in seen:
                raise state.Failure("cursor loop")
            seen.add(cursor)
        raise state.Failure("scan limit reached, narrow window")

    snapshots, samples = {}, {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks = {node: pool.submit(inspect, node) for node in nodes}
        for node, task in tasks.items():
            try:
                snapshots[node], elapsed, samples[node] = task.result()
                print(node, "records", len(snapshots[node]), "seconds", elapsed)
            except Exception as exc:
                print(node, reason(exc))
    if len(snapshots) != len(nodes):
        return 2
    if trial:
        trial_result = journal_trial(samples, state.stamp(state.datetime.fromisoformat(since)))
        print("in-memory journal trial", trial_result)
        differences = conflict_summary(samples)
        if differences:
            print("raw differences at equal versions", differences)
            print("differences after 0.9.40 storage rules", conflict_summary(samples, stored=True))
            print("portable field differences", conflict_summary(samples, stored=True, portable=True))
    if rehearse:
        simulate(samples, since)
        if snapshots[LOCAL]:
            print("empty-target drill")
            simulate({**samples, LOCAL: [dict.fromkeys(adapter.SCOPES, [])]}, since)
    mismatch = False
    for a, b in combinations(nodes, 2):
        x, y = snapshots[a], snapshots[b]
        left, right = len(x.keys() - y.keys()), len(y.keys() - x.keys())
        changed = [k for k in x.keys() & y.keys() if x[k] != y[k]]
        ties = sum(x[k][0] == y[k][0] for k in changed)
        print("local" if a == LOCAL else a, b, "only-left", left, "only-right", right,
              "newer-version", len(changed)-ties, "same-time-conflict", ties)
        mismatch |= bool(left or right or changed)
    if trial and (not trial_result["converged"] or trial_result["repeat_writes"]):
        return 3
    return int(mismatch)


def conflict_summary(samples, stored=False, portable=False):
    """Only counts and known schema field names; never expose keys, custom names or values."""
    from collections import Counter
    from .journal import describe
    allowed = set("id createdAt updatedAt sourceId targetId type weight confidence metadata properties "
                  "accessCount lastAccessedAt strength importance content tags title status project "
                  "crystallizedInto sketchId description priority assignedTo result createdBy parentId sourceObservationIds lastUsedAt stale version isLatest sourceMemoryIds".split())
    seen, diffs = {}, {}
    for pages in samples.values():
        for page in pages:
            for scope in adapter.SCOPES:
                for record in page[scope]:
                    if stored:
                        record = adapter.stored_form(scope, record)
                    if portable:
                        record = adapter.portable(scope, record)
                    key, stamp, _ = describe(scope, record)
                    token = (scope, key, None if scope == "relations" else stamp)
                    before = seen.setdefault(token, record)
                    if conflict.digest(before) == conflict.digest(record):
                        continue
                    fields = diffs.setdefault(token, set())
                    for field in before.keys() | record.keys():
                        if (field not in before or field not in record or
                                conflict.digest(before[field]) != conflict.digest(record[field])):
                            fields.add(field if field in allowed else "other")
    return dict(Counter(scope + "/" + ",".join(sorted(fields))
                        for (scope, _, _), fields in diffs.items()))


def simulate(samples, since):
    """Run real merge/checkpoint logic offline. Network access is impossible via replay."""
    from . import core
    totals = []
    with closing(state.connect(":memory:")) as db:
        for cycle in range(3):
            sent = conflicts = 0
            for node, pages in samples.items():
                if (cycle == 0) != (node == LOCAL):
                    continue
                replay = iter(pages)

                def offline(host, route, payload=None):
                    if host == LOCAL and route == "receive":
                        return {"success": True, "accepted": sum(map(len, payload.values()))}
                    if host == node and route.startswith("export?"):
                        return next(replay)
                    raise state.Failure("unexpected simulation route")

                stats, _ = core.sync(db, node, (since, None, None), offline)
                sent += stats[1]
                conflicts += stats[3]
            totals.append((sent, conflicts))
        print("simulation: local", totals[0][0], "would send", totals[1][0],
              "conflicts", totals[1][1], "replay sends", totals[2][0])
        if totals[2][0]:
            raise state.Failure("non-idempotent replay")
    return totals


def profile(since):
    """Profile one read-only local page, without printing or saving its contents."""
    import json
    from time import perf_counter
    from .transport import response

    state.baseline({"pull": since})
    with closing(state.connect(":memory:")) as db:
        def timed(peer, route):
            start = perf_counter()
            with response(peer, "mesh/" + route) as result:
                headers = perf_counter()
                raw = result.read(16_777_217)
                body = perf_counter()
            if len(raw) > 16_777_216:
                print("oversized page, reducing limit")
                raise state.Failure("response too large")
            data = json.loads(raw)
            decoded = perf_counter()
            print(f"bytes={len(raw)} headers_ms={(headers-start)*1000:.2f} "
                  f"body_ms={(body-headers)*1000:.2f} json_ms={(decoded-body)*1000:.2f}")
            return data

        page, more = adapter.export(timed, LOCAL, since, None)
        start = perf_counter()
        batch, versions, conflicts = conflict.select(db, LOCAL, page)
        with db:
            conflict.record(db, versions, conflicts)
        indexed = perf_counter()
        conflict.select(db, LOCAL, page)
        repeated = perf_counter()
        print(f"rows={sum(map(len, page.values()))} more={bool(more)} "
              f"index_ms={(indexed-start)*1000:.2f} dedup_ms={(repeated-indexed)*1000:.2f}")


def journal_trial(samples, start="1970-01-01T00:00:00.000Z"):
    """No listener or real receive API. Replay a delayed node against isolated replicas."""
    from contextlib import ExitStack
    from .journal import Journal
    from .replica import pull, serve

    writes = []
    def receive(host, route, payload):
        if (host, route) != (LOCAL, "receive"):
            raise state.Failure("unexpected trial call")
        n = sum(map(len, payload.values()))
        writes.append(n)
        return dict(success=True, accepted=n)

    with ExitStack() as stack:
        nodes = []
        for _ in samples:
            j = stack.enter_context(closing(Journal(":memory:", api=receive, start=start)))
            with j.db:
                j.db.execute("UPDATE journal_meta SET scanned='isolated', complete=1")
            nodes.append(j)
        pairs = [(i,k) for i in range(len(nodes)) for k in range(len(nodes)) if i != k]

        def exchange(i, k, audit=False):
            def remote(msg):
                return serve(nodes[k], msg)
            while True:
                result = pull(nodes[i], f"fixture-{k}", remote, audit=audit)
                if not result["pending"]:
                    return

        for i,k in pairs:
            exchange(i,k)
        expected = set()
        for node, pages in zip(nodes, samples.values()):
            for page in pages:
                node.ingest({s:page[s] for s in adapter.SCOPES})
            expected.update(k for k, in node.db.execute("SELECT k FROM current_rows"))
        for i,k in pairs:
            if i and k:
                exchange(i,k)
        for i,k in pairs:
            exchange(i,k)
        for i,k in pairs:
            exchange(i,k)
        initial = sum(writes)
        for i,k in pairs:
            exchange(i,k,True)
        roots = [j.manifest() for j in nodes]
        complete = all(j.db.execute("SELECT count(*) FROM current_rows").fetchone()[0]
                       == len(expected) for j in nodes)
        caught_up = all(nodes[i].offset(f"fixture-{k}")[1] == nodes[k].meta()[1] for i,k in pairs)
        collisions = sum(j.db.execute("SELECT count(*) FROM collisions").fetchone()[0] for j in nodes)
        unresolved = {k for j in nodes for k, in j.db.execute("SELECT DISTINCT k FROM variants")}
        return dict(nodes=len(nodes), directions=len(pairs), keys=len(expected), simulated_writes=initial,
                    native_graph_differences=sum(j.db.execute("SELECT count(*) FROM native_edges").fetchone()[0] for j in nodes),
                    unresolved_keys=len(unresolved),
                    repeat_writes=sum(writes)-initial, conflicts=collisions,
                    converged=complete and caught_up and not unresolved and all(m == roots[0] for m in roots))
