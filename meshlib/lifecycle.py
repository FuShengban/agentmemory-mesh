"""AgentMemory 0.9.40 local adapters. No mutation on an inferred absence."""
import json
import math
import re
import time
from urllib.parse import quote

from . import adapter, conflict
from .transport import Failure, LOCAL

LIMIT = 100000
RETENTION = 7 * 86400


def require(ok, reason):
    if not ok:
        raise Failure(reason)


def validate(row):
    require(isinstance(row, dict) and isinstance(row.get("content"), str) and
            row["content"].strip() and isinstance(row.get("project", ""), str) and
            type(row.get("deleted", False)) is bool and
            type(row.get("confidence")) in (float,int) and math.isfinite(row["confidence"]) and
            0 <= row["confidence"] <= 1 and type(row.get("reinforcements")) is int and
            row["reinforcements"] >= 0, "invalid lesson")
    return adapter.identity("lessons", row)


def lessons(api, full=False):
    if not full:
        try:
            result = api(LOCAL, f"lessons?limit={LIMIT}")
            rows = result.get("lessons")
            require(result.get("success") is True and isinstance(rows,list), "lesson list failed")
            if len(rows)<LIMIT and not result.get("hasMore"):
                require(len({validate(r)[0] for r in rows})==len(rows),"duplicate lesson")
                return rows
        except Failure as exc:
            if str(exc) not in ("HTTP 413","response too large"):
                raise
    rows, ids, total, limit = [], set(), None, 12000
    while True:
        offset = len(rows)
        try:
            result = api(LOCAL, "export?collections=lessons&maxSessions=1"
                         f"&collectionLimit={limit}&collectionOffset={offset}")
        except Failure as exc:
            if str(exc) not in ("HTTP 413","response too large") or limit==1:
                raise
            limit = max(1,limit//2)
            continue
        meta = result["collectionPagination"]
        count = meta["totals"]["lessons"]
        page = result.get("lessons",[])
        require(result.get("version")=="0.9.40" and meta["offset"]==offset and
                type(count) is int and count>=0 and (total is None or total==count) and
                isinstance(page,list) and len(page)==min(limit,count-offset) and
                meta["hasMore"] is (offset+len(page)<count), "unstable lesson export")
        total = count
        for row in page:
            ident,_ = validate(row)
            require(ident not in ids,"duplicate lesson page")
            ids.add(ident)
        rows.extend(page)
        if len(rows)==total:
            return rows


def lookup(api, scope, row):
    ident = row["id"]
    require(isinstance(ident,str) and ident.strip()==ident and ident not in ("",".",".."),
            "invalid target")
    try:
        if scope=="lessons":
            result = api(LOCAL,"lessons/get",dict(lessonId=ident,project=row.get("project","")))
            value = result["lesson"]
        else:
            require(scope=="memories" and re.fullmatch("[a-zA-Z0-9_-]+",ident),"unsupported target")
            value = api(LOCAL,"memories/"+quote(ident,safe=""))["memory"]
    except Failure as exc:
        if str(exc)=="HTTP 404":
            return None
        raise
    require(value["id"]==ident,"readback ID mismatch")
    return value


def import_lessons(api, rows, previous):
    """Use skip for new records. Update only an unchanged local preimage."""
    new, updates, conflicts = [], [], []
    for row in rows:
        validate(row)
        require(not row.get("deleted"),"unexpected deleted lesson")
        prior = previous.get(row["id"])
        if prior is None:
            new.append(row)
            continue
        if (prior.get("project")!=row.get("project") or prior["content"]!=row["content"]
                or row["reinforcements"]<prior["reinforcements"]
                or not set(prior.get("sourceIds",[])) <= set(row.get("sourceIds",[]))):
            conflicts.append(row)
            continue
        current = lookup(api,"lessons",prior)
        if current==row:
            continue
        if current!=prior:
            conflicts.append(row)
        else:
            updates.append(row)
    for strategy,batch in (("skip",new),("merge",updates)):
        if not batch:
            continue
        export = dict(version="0.9.40",sessions=[],summaries=[],observations={},memories=[],lessons=batch)
        receipt = api(LOCAL,"import",dict(strategy=strategy,exportData=export))
        require(receipt.get("success") is True and receipt.get("strategy")==strategy,"lesson import failed")
        for row in batch:
            if lookup(api,"lessons",row)!=row:
                conflicts.append(row)
    return conflicts


def init(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS history_flags(name TEXT PRIMARY KEY,value TEXT);
        CREATE TABLE IF NOT EXISTS review(k TEXT,reason TEXT,body BLOB,PRIMARY KEY(k,reason));
        CREATE TABLE IF NOT EXISTS trash(k TEXT PRIMARY KEY,body BLOB,at REAL);
        CREATE TABLE IF NOT EXISTS pending_delete(k TEXT PRIMARY KEY,body BLOB);
        CREATE TABLE IF NOT EXISTS replacements(parent TEXT, child TEXT, PRIMARY KEY(parent,child));
        CREATE TABLE IF NOT EXISTS delete_intent(k TEXT PRIMARY KEY, event BLOB, at REAL);
    """)


def marker(scope, prior, at):
    return dict(id=prior["id"],target=scope,updatedAt=at,before=conflict.digest(prior))


def check_marker(row):
    require(isinstance(row,dict) and set(row)=={"id","target","updatedAt","before"} and
            row["target"] in ("memories","lessons") and
            isinstance(row["before"],str) and re.fullmatch("[0-9a-f]{64}",row["before"]),
            "invalid tombstone")
    return adapter.identity("tombstones",row)


def remember(j, key):
    j.db.execute("""INSERT OR IGNORE INTO pending_delete
                 SELECT k,body FROM current_rows WHERE k=? AND scope IN ('memories','lessons')""",(key,))


def review(j,key,reason,row):
    with j.lock,j.db:
        j.db.execute("INSERT OR IGNORE INTO review VALUES(?,?,?)",(key,reason,json.dumps(row)))


def publish_first(j,peer,parent,child):
    if (not isinstance(child,dict) or child.get("isLatest") is False or
            child.get("id")==parent["id"] or not isinstance(child.get("supersedes"),list)
            or parent["id"] not in child["supersedes"]):
        return False
    key=conflict.digest(["memories",parent["id"]])
    with j.writer:
        _,blocked=j.ingest({"memories":[child]},peer)
        if blocked or lookup(j.api,"memories",child)!=child:
            return False
        with j.lock,j.db:
            j.db.execute("DELETE FROM review WHERE k=? AND reason='unconfirmed replacement'",(key,))
        return True


def evidence(api, operation):
    result = api(LOCAL,"audit?operation="+operation+"&limit=1000")
    require(result.get("success") is True and isinstance(result.get("entries"),list),"audit unavailable")
    require(len(result["entries"])<1000,"audit window saturated")
    for entry in result["entries"]:
        ids=entry.get("targetIds",[])
        if entry.get("operation")!=operation or not isinstance(ids,list) or len(ids)!=1:
            continue
        if operation=="forget":
            details=entry.get("details") or {}
            if (entry.get("functionId")!="mem::forget" or details.get("memoriesDeleted")!=1
                    or details.get("failed")!=0 or details.get("sessionId")):
                continue
        elif entry.get("functionId")!="mem::lesson-delete":
            continue
        yield ids[0],entry["timestamp"]


def confirm(j):
    with j.lock:
        pending = dict(j.db.execute("SELECT k,body FROM pending_delete"))
    if not pending:
        return
    for scope,op in (("memories","forget"),("lessons","lesson_delete")):
        if not any(key==conflict.digest([scope,json.loads(raw)["id"]]) for key,raw in pending.items()):
            continue
        for ident,at in evidence(j.api,op):
            key=conflict.digest([scope,ident])
            if key not in pending:
                continue
            prior=json.loads(pending[key])
            event=marker(scope,prior,at)
            if check_marker(event)[1] <= adapter.identity(scope,prior)[1]:
                continue
            if lookup(j.api,scope,prior) is None:
                j.ingest({"tombstones":[event]})


def guard_history(j):
    """A prior explicit forget with no surviving preimage must not be re-imported."""
    for scope,op in (("memories","forget"),("lessons","lesson_delete")):
        for ident,at in evidence(j.api,op):
            key=conflict.digest([scope,ident])
            indexed=j.db.execute("SELECT body FROM current_rows WHERE k=? AND scope=?",(key,scope)).fetchone()
            if indexed:
                row=json.loads(indexed[0])
                if check_marker(marker(scope,row,at))[1] > adapter.identity(scope,row)[1]:
                    if lookup(j.api,scope,row) is None:
                        j.hold(scope,ident)
                        j.ingest({"tombstones":[marker(scope,row,at)]})
                continue
            with j.lock,j.db:
                j.db.execute("""INSERT OR IGNORE INTO missing SELECT ?,? WHERE NOT EXISTS
                             (SELECT 1 FROM current_rows WHERE k=?)""",(key,time.time(),key))


def maintenance(j):
    with j.lock:
        intents=j.db.execute("SELECT event FROM delete_intent").fetchall()
    for event, in intents:
        j.ingest({"tombstones":[json.loads(event)]},"retry")
    confirm(j)
    with j.lock,j.db:
        j.db.execute("DELETE FROM trash WHERE at<? AND k NOT IN (SELECT k FROM delete_intent)",
                     (time.time()-RETENTION,))


def erase(j,key,event,origin):
    """A missing ID alone never originates a deletion. Persist intent before HTTP."""
    scope=event["target"]
    _,ts=check_marker(event)
    with j.lock:
        current=j.db.execute("SELECT scope,body FROM current_rows WHERE k=?",(key,)).fetchone()
        pending=j.db.execute("SELECT body FROM pending_delete WHERE k=?",(key,)).fetchone()
        if current and current[0]=="tombstones":
            old=json.loads(current[1])
            if old["before"]!=event["before"]:
                return "different deletion base"
            if ts>check_marker(old)[1]:
                with j.db:
                    j._put(key,"tombstones",ts,conflict.digest(event),event,origin)
            return None
        raw=current[1] if current else pending[0] if pending else None
        prior=json.loads(raw) if raw else None
        if prior and (conflict.digest(prior)!=event["before"] or ts<=adapter.identity(scope,prior)[1]):
            return "concurrent edit"
        if j.db.execute("SELECT 1 FROM variants WHERE k=?",(key,)).fetchone():
            return "conflicting versions"
        if j.db.execute("SELECT 1 FROM review WHERE k=?",(key,)).fetchone():
            return "review required"
        if origin!=LOCAL and prior:
            n=j.db.execute("SELECT count(*) FROM trash WHERE at>?",(time.time()-3600,)).fetchone()[0]
            if n>=8 and not j.db.execute("SELECT 1 FROM delete_intent WHERE k=?",(key,)).fetchone():
                return "delete burst"
    if prior:
        live=lookup(j.api,scope,prior)
        if live is not None:
            if origin==LOCAL or conflict.digest(live)!=event["before"]:
                return "native edit"
            with j.lock,j.db:
                j.db.execute("INSERT OR IGNORE INTO delete_intent VALUES(?,?,?)",
                             (key,json.dumps(event),time.time()))
                j.db.execute("INSERT OR IGNORE INTO trash VALUES(?,?,?)",(key,raw,time.time()))
            route,payload=(("forget",{"memoryId":prior["id"]}) if scope=="memories"
                           else ("lessons/delete",{"lessonId":prior["id"]}))
            result=j.api(LOCAL,route,payload)
            require(result.get("success") is True and lookup(j.api,scope,prior) is None,
                    "delete not verified")
    with j.lock,j.db:
        if raw:
            j.db.execute("INSERT OR IGNORE INTO trash VALUES(?,?,?)",(key,raw,time.time()))
        for table in ("missing","pending_delete","delete_intent"):
            j.db.execute("DELETE FROM "+table+" WHERE k=?",(key,))
        j._put(key,"tombstones",ts,conflict.digest(event),event,origin)
    return None
