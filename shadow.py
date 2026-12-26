"""Time-limited shadow of a four-node mesh. No native receive calls or service locks."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
import time

from meshlib import adapter, conflict, doctor, state, transport

BASE = state.ROOT / "shadow"
PERIOD = 3600
WINDOW = timedelta(hours=2)


def now():
    return datetime.now(timezone.utc)


def metrics():
    try:
        import psutil
        info = psutil.Process().memory_info()
        return dict(rss_mb=round(info.rss / 1048576, 1),
                    peak_mb=round(getattr(info, "peak_wset", info.rss) / 1048576, 1))
    except Exception:
        return {}


def export_only(host, route):
    if not route.startswith("export?"):
        raise ValueError("shadow permits export only")
    return transport.request(host, route)


def sample(peers, get=export_only):
    start = now()
    since = state.stamp(start-WINDOW)
    nodes = [transport.LOCAL, *sorted(peers)]

    def snapshot(node):
        began = time.monotonic()
        cursor, seen, rows, pages, size = None, set(), {}, [], 0
        for _ in range(8):
            page, cursor = adapter.export(get, node, since, cursor)
            size += len(json.dumps(page))
            if size > 16000000:
                raise ValueError("sample too large")
            for scope, group in page.items():
                for item in group:
                    key, ts = adapter.identity(scope, item)
                    ident = conflict.digest([scope,key])
                    value = (ts, conflict.digest(item))
                    if rows.setdefault(ident, value) != value:
                        raise ValueError("snapshot changed")
            pages.append(page)
            if not cursor:
                return rows, pages, round(time.monotonic()-began, 2)
            if cursor in seen:
                raise ValueError("cursor loop")
            seen.add(cursor)
        raise ValueError("page limit")

    with ThreadPoolExecutor(4) as pool:
        snapshots = list(pool.map(snapshot, nodes))
    samples = {node: result[1] for node,result in zip(nodes,snapshots)}
    trial = doctor.journal_trial(samples)
    differences = doctor.conflict_summary(samples, stored=True, portable=True)
    local = snapshots[0][0]
    missing, newer, ties = {}, {}, set()
    for rows, _, _ in snapshots[1:]:
        for k,(stamp, digest) in rows.items():
            if k not in local:
                missing[k] = max(missing.get(k,stamp),stamp)
            elif stamp > local[k][0]:
                newer[k] = max(newer.get(k,stamp),stamp)
            elif stamp == local[k][0] and digest != local[k][1]:
                ties.add(k)
    cutoff = (start-timedelta(minutes=30)).timestamp()*1000
    return dict(since=since, counts=[len(s[0]) for s in snapshots],
                export_seconds=[s[2] for s in snapshots], remote_only=len(missing),
                remote_newer=len(newer), raw_equal_time_differences=len(ties),
                older_than_30m=sum(t<cutoff for t in [*missing.values(),*newer.values()]),
                fields=differences, graph=edge_counts(samples), trial=trial)


def edge_counts(samples):
    from collections import Counter
    from itertools import combinations
    grouped = {}
    for pages in samples.values():
        for page in pages:
            for edge in page["graphEdges"]:
                group = grouped.setdefault((edge["id"], edge["createdAt"]), {})
                group[conflict.digest(edge)] = edge
    counts = Counter()
    for versions in grouped.values():
        for a,b in combinations(versions.values(), 2):
            if adapter.edge_extension(a,b) or adapter.edge_extension(b,a):
                counts["strict_extension"] += 1
                continue
            x,y = [set(e.get("sourceObservationIds", [])) for e in (a,b)]
            if a.get("stale") or b.get("stale") or a.get("isLatest") is False or b.get("isLatest") is False:
                reason = "inactive"
            elif not x or not y:
                reason = "empty_sources"
            elif x == y:
                reason = "same_set"
            elif x < y or y < x:
                reason = "subset_not_eligible"
            elif not x & y:
                reason = "disjoint"
            else:
                reason = "partial_overlap"
            counts[reason] += 1
    return dict(counts)


def validate(pin):
    peers = state.discover()
    if len(peers) != 3 or not all(peers.values()) or conflict.digest(sorted(peers)) != pin:
        raise ValueError("peer set changed")
    for p in peers:
        transport.endpoint(p)
    return peers


def observe(name, pin):
    folder = BASE / name
    folder.mkdir(mode=0o700, parents=True, exist_ok=False)
    started = time.monotonic()
    wall = now()
    stop = folder / "stop"
    report = folder / "events.jsonl"

    def log(kind, **values):
        with report.open("a", encoding="utf8") as f:
            f.write(json.dumps(dict(at=state.stamp(now()), event=kind, **values))+"\n")

    log("start", pid=os.getpid(), until=state.stamp(wall+timedelta(hours=24)))
    # Schedule by absolute slots; do not replay missed scans after suspend.
    for slot in range(25):
        due = wall + timedelta(seconds=slot*PERIOD)
        while now() < due and not stop.exists():
            time.sleep(2)
            if time.monotonic()-started > 25*PERIOD:
                log("clock_limit")
                return
        if stop.exists():
            log("stopped")
            return
        if (now()-due).total_seconds() > 300:
            log("missed", slot=slot)
            continue
        cpu, clock = time.process_time(), time.monotonic()
        log("sampling", slot=slot)
        try:
            peers = validate(pin)
            checked = now()
            lag = [(checked-datetime.fromisoformat(peers[p][0])).total_seconds() for p in sorted(peers)]
            result = sample(peers)
            log("sample", slot=slot, **result, legacy_checkpoint_age_s=[round(n) for n in lag],
                seconds=round(time.monotonic()-clock,2), cpu_s=round(time.process_time()-cpu,3),
                **metrics())
        except Exception as exc:
            log("error", slot=slot, reason=type(exc).__name__)
    log("finished")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("observe","status","stop"))
    parser.add_argument("name")
    parser.add_argument("--pin")
    args = parser.parse_args()
    if not args.name.isalnum():
        parser.error("use an alphanumeric run name")
    folder = BASE / args.name
    if args.action == "observe":
        if not args.pin:
            parser.error("missing peer pin")
        observe(args.name, args.pin)
    elif args.action == "stop":
        (folder/"stop").touch()
    else:
        rows = [json.loads(line) for line in (folder/"events.jsonl").read_text().splitlines()]
        samples = [r for r in rows if r["event"] == "sample"]
        print(rows[0], rows[-1]["event"])
        print("samples",len(samples),"errors",sum(r["event"]=="error" for r in rows),
              "missed",sum(r["event"]=="missed" for r in rows),
              "converged",sum(r["trial"]["converged"] for r in samples))
        if samples:
            print(json.dumps(samples[-1]))


if __name__ == "__main__":
    main()
