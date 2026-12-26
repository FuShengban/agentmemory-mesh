"""One-shot Windows handover. Peers expose status only, never a command channel."""
import argparse
from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time

import phase2
import restore_check as recovery
from meshlib import adapter, conflict, crystals, journal, journal_service as svc
from meshlib import replica, state, transport

BASE = Path.home()/".agentmemory-mesh"
LIVE = BASE/"live"
BRIDGE = state.HOME/"bridge"
OLD = BRIDGE/"mesh_sync.py"
CODE = Path(__file__).resolve().parent
TASK = "AgentMemoryMeshJournal"
check = recovery.require


def run(*cmd):
    return subprocess.check_output(cmd, cwd=CODE, stderr=subprocess.PIPE,
        creationflags=getattr(subprocess,"CREATE_NO_WINDOW",0), timeout=90).decode().strip()


def powershell(*args):
    return run("powershell.exe","-NoProfile","-NonInteractive",*args)


def write(path, value):
    with path.open("x",encoding="ascii") as f:
        f.write(value)


def report(stage, **fields):
    data = dict(stage=stage, at=int(time.time()), **fields)
    tmp = LIVE/"handover.tmp"
    tmp.write_text(json.dumps(data),encoding="ascii")
    tmp.replace(LIVE/"handover.json")
    if sys.stdout:
        print(stage,flush=True)


def wait(predicate, seconds, interval=5):
    deadline = time.monotonic()+seconds
    while True:
        if predicate():
            return
        check(time.monotonic()<deadline,"deadline")
        time.sleep(interval)


def ready(status, phase, identity):
    return (status.get("identity")==identity and type(status.get("phase")) is int
            and phase <= status["phase"] <= 3)


def unanimous(rows, proof=False):
    return (len(rows)==4 and len({r["epoch"] for r in rows})==4
            and len({r["digest"] for r in rows})==1
            and all(r["healthy"] and r["blocked"]==0 and r["head"]>0
                    and (not proof or r["verified"]) for r in rows))


def stop_lab():
    path = phase2.ROOT/"lab.json"
    def lab():
        return json.loads(path.read_text("utf8"))
    info = lab()
    check(len(info["results"])==3 and all(v.startswith("PASS") for v in info["results"].values()),
          "incomplete private rehearsal")
    if info["listener"]:
        (phase2.ROOT/"stop").touch()
        wait(lambda: not lab()["listener"],120,2)


def retired():
    check(not OLD.exists() and not (BRIDGE/"mesh_sync.lock").exists(),"legacy active")
    output = powershell("-Command", """$ErrorActionPreference='Stop'
    $x=Get-CimInstance Win32_Process | Where-Object {
      $_.Name -match '^pythonw?\.exe$' -and $_.CommandLine -match 'mesh_sync\.py'
    }
    @($x).Count""")
    check(output=="0","legacy process")


def retire():
    deadline = time.monotonic()+1800
    while True:
        try:
            with state.legacy_guard():
                check(OLD.is_file() and not OLD.is_symlink(),"missing driver")
                OLD.rename(LIVE/"retired.py")
            break
        except transport.Failure:
            check(time.monotonic()<deadline,"legacy busy")
            time.sleep(3)
    retired()


def signatures():
    return {name: (BRIDGE/name).stat().st_mtime_ns for name in ("mesh_state.json","mesh_sync.log")
            if (BRIDGE/name).is_file()}


def verify_native(start):
    # Re-read after the first convergence. Ignore only recorded native graph
    # differences and non-native editions, never missing ordinary rows.
    from datetime import datetime
    cutoff_ms = round(datetime.fromisoformat(start).timestamp()*1000)
    expected = {}
    path = LIVE/"journal.sqlite"
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
        for key,h in db.execute("SELECT k,hash FROM current_rows WHERE k NOT IN (SELECT k FROM crystal_alternatives)"):
            expected[key] = h
        for key,scope,raw in db.execute("SELECT n.k,c.scope,n.body FROM native_edges n JOIN current_rows c USING(k)"):
            expected[key] = journal.describe(scope,json.loads(raw))[2]
    cursor = None
    seen = set()
    matched = set()
    while True:
        page,cursor = adapter.export(transport.request,transport.LOCAL,start,cursor)
        if not cursor:
            page["crystals"] = list(crystals.snapshot(transport.request).values())
        for scope,rows in page.items():
            for row in rows:
                k,ts,h = journal.describe(scope,row)
                if ts<=cutoff_ms:
                    continue
                if expected.get(k)==h:
                    matched.add(k)
                else:
                    return False
        if not cursor:
            break
        check(cursor not in seen,"cursor repeated")
        seen.add(cursor)
    return bool(expected) and matched==set(expected)


class Exchange:
    def __init__(self, hosts, token, identity, start):
        self.hosts,self.token,self.identity,self.start = hosts,token,identity,start
        self.phase = 0

    def status(self):
        return dict(phase=self.phase,identity=self.identity)

    def connect(self,host):
        if host is None:
            return http.client.HTTPConnection("127.0.0.1",phase2.LOOP,timeout=10)
        return transport.Tailnet(host,port=phase2.PORT,timeout=10)

    def rpc(self,host,op,**extra):
        with closing(self.connect(host)) as conn:
            msg = dict(op=op)
            if op!="stage":
                msg.update(v=replica.WIRE,start=self.start,**extra)
            return svc.rpc(conn,self.token,msg)

    def barrier(self,phase,timeout):
        self.phase = phase
        def reached():
            for host in self.hosts:
                try:
                    value = self.rpc(host,"stage")
                    check(value.get("identity")==self.identity,"different candidate")
                    if not ready(value,phase,self.identity):
                        return False
                except (OSError,http.client.HTTPException,transport.Failure):
                    # A sealed peer may already have switched listeners.
                    if phase!=3:
                        return False
                    try:
                        if self.rpc(host,"head").get("start")!=self.start:
                            return False
                    except (OSError,http.client.HTTPException,transport.Failure):
                        return False
            return True
        wait(reached,timeout)

    def audit(self,proof=False):
        try:
            rows = []
            for host in [None,*self.hosts]:
                epoch = self.rpc(host,"head")["epoch"]
                rows.append(self.rpc(host,"acceptance",epoch=epoch))
            return rows[0]["digest"] if unanimous(rows,proof) else None
        except (OSError,http.client.HTTPException,transport.Failure):
            return None


def authorize_cleanup(exchange):
    deadline = time.monotonic()+3600
    while time.monotonic()<deadline:
        digest = exchange.audit()
        if digest:
            if verify_native(exchange.start) and exchange.audit()==digest:
                with closing(sqlite3.connect(LIVE/"journal.sqlite",timeout=20)) as db, db:
                    db.execute("INSERT OR REPLACE INTO health VALUES('verified',?,?)",(time.time(),digest))
                for _ in range(50):
                    if exchange.audit(True)==digest:
                        time.sleep(35)
                        if exchange.audit(True)==digest:
                            return
                    if exchange.audit()!=digest:
                        break
                    time.sleep(8)
        time.sleep(10)
    raise RuntimeError("acceptance pending")


def archive_cleanup(backup, hashes, driver, previous, lab):
    retired()
    check(previous==signatures(),"old ledger changed")
    check(backup == LIVE/"rollback" and backup.resolve()==backup and
          recovery.inventory(backup)==hashes,"unrecognized backup")
    check((LIVE/"retired.py").read_bytes()==driver,"legacy driver changed")
    # Only exact files recorded in this run. Never enumerate shared bridge for deletion.
    for name in hashes:
        check(Path(name).name==name and name.endswith(".bin"),"invalid backup entry")
    for name in hashes:
        (backup/name).unlink()
    backup.rmdir()
    (LIVE/"retired.py").unlink()
    for name in previous:
        item = BRIDGE/name
        if name in ("mesh_state.json","mesh_sync.log") and not item.is_symlink():
            item.unlink()
    for item in (phase2.KEY, Path.home()/"Downloads"/"mesh-lab.key"):
        if item.is_file() and not item.is_symlink() and item.read_bytes()==lab:
            item.unlink()


def prepare(args,hosts,leader):
    receipt = Path.home()/"Downloads"/("mesh-"+args.session+".key")
    if args.lead:
        key = secrets.token_hex(32)
        write(LIVE/"journal.key",key)
        for host in hosts:
            phase2.ts("file","cp","--name="+receipt.name,"-",
                      transport.address(host)+":",data=key.encode("ascii"))
    else:
        check(leader in hosts,"unexpected coordinator")
        check(receipt.is_file() and not receipt.is_symlink(),"missing session key")
        key = receipt.read_text("ascii")
        check(len(key)==64 and all(c in "abcdef0123456789" for c in key),"invalid session key")
        write(LIVE/"journal.key",key)
        receipt.unlink()
    check(key!=transport.secret() and key!=phase2.KEY.read_text("ascii").strip(),"credential reuse")
    write(LIVE/"journal-peers.json",json.dumps(["https://"+host for host in hosts]))
    return key


def resume_key(hosts):
    status=json.loads((LIVE/"handover.json").read_text())
    check(status.get("stage")=="held" and status.get("step")=="task-setup","wrong restart stage")
    check(set(p.name for p in LIVE.iterdir())=={"handover.json","journal.key","journal-peers.json"},
          "unexpected restart state")
    check(json.loads((LIVE/"journal-peers.json").read_text())==["https://"+host for host in hosts],
          "peer list changed")
    key=(LIVE/"journal.key").read_text("ascii")
    check(len(key)==64 and all(c in "abcdef0123456789" for c in key),"unexpected key")
    return key


def execute(args):
    check(os.name=="nt" and sys.version_info>=(3,11),"requires Windows and Python 3.11+")
    check(len(args.session)==16 and all(c in "0123456789abcdef" for c in args.session),"invalid session")
    check(journal.cutoff(args.start)==args.start and args.start!=journal.START,"bad window")
    check(run("git","rev-parse","HEAD")==args.revision and not run("git","status","--porcelain"),
          "not a clean candidate")
    hosts = phase2.peers(args.staging,args.roster)
    me = json.loads(phase2.ts("status","--json"))["Self"]["DNSName"].lower().rstrip(".")
    check((me==args.coordinator)==args.lead,"wrong coordinator")
    check(phase2.private_route() and transport.request(transport.LOCAL,"health").get("version")=="0.9.40",
          "preflight failed")
    check(state.ROOT==BASE and OLD.is_file() and not OLD.is_symlink(),"unexpected deployment")
    check(not any((BASE/name).exists() for name in ("journal.sqlite","journal-peers.json","daemon.pid")),
          "production already configured")
    lab = phase2.KEY.read_bytes()
    check(len(lab)==64,"missing lab credential")
    args.iii = args.iii.resolve(strict=True)
    args.worker = args.worker.resolve(strict=True)
    args.store = args.store.resolve(strict=True)
    check(args.store.name=="state_store.db" and args.store.is_dir(),"unknown storage")
    if args.resume_setup:
        token = resume_key(hosts)
    else:
        report("restore-test")
        with tempfile.TemporaryDirectory(dir=LIVE) as tmp:
            recovery.probe(args.iii,args.worker,Path(tmp))
            recovery.drill(args.iii,args.worker,Path(tmp),args.store)
        token = prepare(args,hosts,args.coordinator)
    identity = conflict.digest([args.session,args.roster,args.revision,args.start])
    exchange = Exchange(hosts,token,identity,args.start)
    if not args.lead:
        wait(lambda: coordinator_ready(exchange,args.coordinator),300)
    report("task-setup")
    python = Path(sys.executable).with_name("python.exe")
    if not args.resume_setup:
        powershell("-File",str(CODE/"journal-task.ps1"),"install","-StartAfter",args.start,
                   "-LoginOnly","-Staged","-PythonPath",str(python))
    else:
        run(str(python),"-B","-E","-s","journal_task.py","--staged","--check","--start-after",args.start)
    powershell("-Command", """$ErrorActionPreference='Stop'
    $t=Get-ScheduledTask -TaskPath '\\' -TaskName AgentMemoryMeshJournal
    if($t.State -ne 'Ready' -or $t.Actions[0].Arguments -notlike '* --staged'){throw 'not ready'}""")
    stop_lab()
    with svc.listener(None,token,staging=exchange.status):
        report("waiting-for-four")
        exchange.barrier(1,21600)
        report("drain")
        driver = OLD.read_bytes()
        retire()
        previous = signatures()
        check(previous,"missing old state")
        report("quiet")
        exchange.barrier(2,2400)
        time.sleep(610)
        retired()
        check(signatures()==previous,"legacy resumed")
        report("backup")
        backup = LIVE/"rollback"
        with tempfile.TemporaryDirectory(dir=LIVE) as tmp:
            hashes = recovery.drill(args.iii,args.worker,Path(tmp),args.store,backup=backup)
        retired()
        check(signatures()==previous and phase2.private_route(),"pre-activation failed")
        report("sealed",files=len(hashes))
        exchange.barrier(3,1800)
    report("activating")
    write(LIVE/"active",identity)
    powershell("-Command","$ErrorActionPreference='Stop'; Start-ScheduledTask -TaskPath '\\' -TaskName "+TASK)
    report("verifying")
    authorize_cleanup(exchange)
    report("accepted")
    archive_cleanup(backup,hashes,driver,previous,lab)
    report("complete")


def coordinator_ready(exchange,leader):
    try:
        return ready(exchange.rpc(leader,"stage"),1,exchange.identity)
    except (OSError,http.client.HTTPException,transport.Failure):
        return False


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    for flag in ("session","revision","staging","roster","start","coordinator"):
        parser.add_argument("--"+flag,required=True)
    for flag in ("iii","worker","store"):
        parser.add_argument("--"+flag,type=Path,required=True)
    parser.add_argument("--lead",action="store_true")
    parser.add_argument("--resume-setup",action="store_true")
    args=parser.parse_args()
    if not args.resume_setup:
        LIVE.mkdir()
        recovery.private_workspace(LIVE)
    else:
        check(LIVE.resolve()==LIVE and not (LIVE/"active").exists(),"cannot resume")
        resume_key(phase2.peers(args.staging,args.roster))
    try:
        execute(args)
    except Exception as exc:
        path=LIVE/"handover.json"
        step=json.loads(path.read_text())["stage"] if path.exists() else "preflight"
        report("held",step=step,error=type(exc).__name__)
        raise
