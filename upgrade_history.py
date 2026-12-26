"""Build the complete index beside v3, then switch the existing Windows login task."""
import argparse
from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time

from meshlib import journal, journal_service as service, lifecycle, replica, state, transport
from meshlib.lifecycle import require

ROOT = state.ROOT
OLD = ROOT/"journal.sqlite"
NEW = ROOT/"history.sqlite"
ACTIVE = ROOT/"history.active"
PENDING = ROOT/"history.pending"
TASK = "AgentMemoryMeshJournal"


def report(stage, **fields):
    data = dict(stage=stage, at=int(time.time()), **fields)
    tmp = ROOT/"history-progress.tmp"
    tmp.write_text(json.dumps(data),encoding="ascii")
    tmp.replace(ROOT/"history-progress.json")
    if sys.stdout:
        print(json.dumps(data),flush=True)


def readonly(host,route,body=None):
    require(host==transport.LOCAL and (route=="lessons/get" or (body is None and
            route.startswith(("audit?","export?","lessons?","crystals?","memories/")))),"read-only migration")
    return transport.request(host,route,body)


def migrate(j, old):
    """Bring forward only verified v3 native differences and suppression keys."""
    with closing(sqlite3.connect(old.as_uri()+"?mode=ro",uri=True)) as db:
        db.execute("BEGIN")
        require(db.execute("PRAGMA quick_check").fetchone()==("ok",),"v3 journal is damaged")
        with j.db:
            for k,at in db.execute("SELECT k,observed FROM missing"):
                existing=j.db.execute("SELECT scope,body FROM current_rows WHERE k=?",(k,)).fetchone()
                if existing and existing[0]=="memories":
                    row=json.loads(existing[1])
                    if lifecycle.lookup(j.api,"memories",row) is None:
                        j.hold("memories",row["id"])
                j.db.execute("""INSERT OR IGNORE INTO missing SELECT ?,? WHERE NOT EXISTS
                              (SELECT 1 FROM current_rows WHERE k=?)""",(k,at,k))
            for k,body in db.execute("""SELECT k,body FROM current_rows WHERE scope='crystals'
                                        AND k IN (SELECT k FROM crystal_alternatives)"""):
                row=json.loads(body)
                if j.db.execute("SELECT 1 FROM current_rows WHERE k=?",(k,)).fetchone():
                    continue
                group=db.execute("SELECT source_group FROM crystal_alternatives WHERE k=?",(k,)).fetchone()[0]
                key,ts,h=journal.describe("crystals",row)
                require(k==key,"inconsistent edition")
                if not j.held(k,0):
                    j._put(k,"crystals",ts,h,row,"migration")
                    j.db.execute("INSERT OR IGNORE INTO crystal_alternatives VALUES(?,?)",(k,group))
        for scope,body in db.execute("SELECT scope,body FROM current_rows WHERE k IN (SELECT k FROM native_edges)"):
            row=json.loads(body)
            k,ts,_=journal.describe(scope,row)
            if j.db.execute("SELECT 1 FROM current_rows WHERE k=? AND ts=?",(k,ts)).fetchone():
                j.ingest({scope:[row]},"migration")


def build():
    require(not ACTIVE.exists(),"already running history")
    require(shutil.disk_usage(ROOT).free>2*1024**3,"insufficient free space")
    with closing(journal.Journal(NEW,readonly,history=True)) as j:
        while not j.meta()[4] or j.db.execute("SELECT 1 FROM scan_progress").fetchone():
            done=j.scan_page(True)
            report("indexing",head=j.meta()[1])
            if done:
                break
        prepared=j.db.execute("SELECT value FROM history_flags WHERE name='prepared'").fetchone()
        if not prepared or not 0<=time.time()-float(prepared[0])<1800:
            report("checking-deletions")
            lifecycle.guard_history(j)
        migrate(j,OLD)
        counts=dict(j.db.execute("SELECT scope,count(*) FROM current_rows GROUP BY scope"))
        require(counts.get("memories") and counts.get("lessons"),"empty core collections")
        require(j.db.execute("PRAGMA quick_check").fetchone()==("ok",),"index check failed")
        with j.db:
            j.db.execute("INSERT OR REPLACE INTO history_flags VALUES('prepared',?)",(str(time.time()),))
        report("prepared",counts=counts)


def ps(command):
    return subprocess.check_output(["powershell.exe","-NoProfile","-NonInteractive","-Command",
        "$ErrorActionPreference='Stop';"+command],timeout=40,stderr=subprocess.PIPE,
        creationflags=subprocess.CREATE_NO_WINDOW).decode().strip()


def restart():
    ps("Start-ScheduledTask -TaskPath '\\' -TaskName "+TASK)


def finalize():
    require(PENDING.exists() and NEW.is_file(),"missing history index")
    with closing(journal.Journal(NEW,readonly,history=True)) as j:
        require(j.db.execute("SELECT 1 FROM history_flags WHERE name='prepared'").fetchone(),
                "index not prepared")
        migrate(j,OLD)
        lifecycle.guard_history(j)
    ACTIVE.touch(exist_ok=False)
    report("history-selected")


def wait_for(predicate,timeout):
    until=time.monotonic()+timeout
    while not predicate():
        require(time.monotonic()<until,"task timeout")
        time.sleep(2)


def stop():
    pid = ROOT/"daemon.pid"
    if pid.exists():
        (ROOT/"stop").touch()
    wait_for(lambda:not pid.exists() and ps("(Get-ScheduledTask -TaskPath '\\' -TaskName "+TASK+").State")=="Ready",600)


def online():
    try:
        with closing(sqlite3.connect(OLD.as_uri()+"?mode=ro",uri=True)) as db:
            window=db.execute("SELECT start FROM sync_window").fetchone()[0]
        with closing(http.client.HTTPConnection("127.0.0.1",43119,timeout=8)) as conn:
            msg=(dict(v=replica.HISTORY_WIRE,op="head",start=journal.START) if ACTIVE.exists()
                 else dict(v=replica.WIRE,op="head",start=window))
            result=service.rpc(conn,(ROOT/"journal.key").read_text().strip(),msg)
            return result.get("history")==replica.HISTORY_WIRE and result.get("head",0)>0
    except (OSError,transport.Failure,http.client.HTTPException):
        return False


def switch():
    with closing(sqlite3.connect(NEW.as_uri()+"?mode=ro",uri=True)) as db:
        require(db.execute("SELECT 1 FROM history_flags WHERE name='prepared'").fetchone(),"not prepared")
    try:
        stop()
        PENDING.touch(exist_ok=False)
        restart()
        wait_for(online,900)
    except Exception:
        # Never revert another participant after peers have begun writing.
        with closing(sqlite3.connect(NEW.as_uri()+"?mode=ro",uri=True)) as db:
            if db.execute("SELECT 1 FROM history_flags WHERE name='enabled'").fetchone():
                raise
        stop()
        ACTIVE.unlink(missing_ok=True)
        PENDING.unlink(missing_ok=True)
        restart()
        report("v3-restarted")
        raise
    report("history-online" if ACTIVE.exists() else "v3-online-waiting-for-peers")


def status():
    path=ROOT/"history-progress.json"
    data=json.loads(path.read_text()) if path.is_file() else dict(stage="not started")
    data["mode"]="history" if ACTIVE.exists() else "window"
    data["pending"]=PENDING.exists() and not ACTIVE.exists()
    if NEW.is_file():
        with closing(sqlite3.connect(NEW.as_uri()+"?mode=ro",uri=True)) as db:
            data["counts"]=dict(db.execute("SELECT scope,count(*) FROM current_rows GROUP BY scope"))
            data["reviews"]=dict(db.execute("SELECT reason,count(*) FROM review GROUP BY reason"))
            data["conflicts"]=db.execute("SELECT count(DISTINCT k) FROM variants").fetchone()[0]
            data["missing"]=db.execute("SELECT count(*) FROM missing").fetchone()[0]
            data["enabled"]=bool(ACTIVE.exists() and db.execute(
                "SELECT 1 FROM history_flags WHERE name='enabled'").fetchone())
            if data["enabled"]:
                data["stage"]="v4-enabled"
                data["peers"]=list(db.execute(
                    "SELECT round(?-at),outcome FROM health WHERE name LIKE 'https://%'",(time.time(),)))
    return data


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("mode",choices=("prepare","upgrade","status","rollback"))
    mode=parser.parse_args().mode
    require(ROOT.name=="live" and OLD.exists(),"expected active handover installation")
    if mode=="status":
        print(json.dumps(status()))
        return
    require(transport.request(transport.LOCAL,"health").get("version")=="0.9.40","unsupported upstream")
    with closing(sqlite3.connect(ROOT/"history-upgrade.lock",timeout=0)) as lock:
        lock.execute("BEGIN EXCLUSIVE")
        if mode!="prepare":
            action=ps("(Get-ScheduledTask -TaskPath '\\' -TaskName "+TASK+").Actions[0].Arguments")
            require(str(Path(__file__).resolve().with_name("journal_task.py")).lower() in action.lower()
                    and "--staged" in action,"wrong task installation")
        if mode=="rollback":
            require(ACTIVE.exists() or PENDING.exists(),"not on history")
            with closing(sqlite3.connect(NEW.as_uri()+"?mode=ro",uri=True)) as db:
                require(not db.execute("SELECT 1 FROM history_flags WHERE name='enabled'").fetchone(),
                        "v4 writes enabled; coordinated recovery required")
            stop()
            ACTIVE.unlink(missing_ok=True)
            PENDING.unlink(missing_ok=True)
            restart()
            report("v3-restarted")
        else:
            require(not PENDING.exists(),"upgrade already armed")
            build()
            if mode=="upgrade":
                switch()


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        if ROOT.is_dir() and ROOT.name=="live":
            report("held",error=type(exc).__name__,
                   reason=str(exc) if isinstance(exc,transport.Failure) else "inspect locally")
        raise
