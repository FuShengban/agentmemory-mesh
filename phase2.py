"""Isolated 24-hour private network trial. No AgentMemory API or live database."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

from meshlib import adapter, conflict, journal, journal_service as svc, replica, state, transport

ROOT = state.ROOT / "phase2"
KEY = ROOT / "mesh-lab.key"
PORT = svc.PRIVATE_PORT
LOOP = 43119


def ts(*args, data=None):
    return subprocess.check_output(["tailscale.exe", *args], input=data, timeout=45,
                                   stderr=subprocess.PIPE).decode("utf8")


def check(ok, why):
    if not ok:
        raise transport.Failure(why)


def peers(revision, expected):
    check(revision.isalnum() and len(revision) == 40, "invalid staged revision")
    path = state.ROOT / "staging" / revision / "journal-peers.json"
    urls = json.loads(path.read_text("utf8"))
    info = json.loads(ts("status", "--json"))
    me = info["Self"]
    hosts = [transport.endpoint(url) for url in urls]
    names = hosts + [me["DNSName"].lower().rstrip(".")]
    check(len(names) == len(set(names)) == 4 and conflict.digest(sorted(names)) == expected,
          "staged roster mismatch")
    by_host = {p["DNSName"].lower().rstrip("."):p for p in info["Peer"].values()}
    for host in hosts:
        p = by_host[host]
        check(p["UserID"] == me["UserID"] and transport.address(host) in p["TailscaleIPs"],
              "identity mismatch")
    return hosts


def private_route():
    config = json.loads(ts("serve", "status", "--json") or "{}")
    routes = [v for k,v in (config.get("Web") or {}).items() if k.endswith(f":{PORT}")]
    public = [k for k,v in (config.get("AllowFunnel") or {}).items() if v and k.endswith(f":{PORT}")]
    check(not public, "public route forbidden")
    if not routes:
        check(str(PORT) not in (config.get("TCP") or {}), "occupied HTTPS port")
        return False
    check(len(routes) == 1 and routes[0]["Handlers"] == {"/":{"Proxy":f"http://127.0.0.1:{LOOP}"}},
          "unexpected Serve target")
    return True


def fixture(host, n):
    return {"id":conflict.digest([host,n]),"updatedAt":"2026-01-01T00:00:01.000Z","text":"mesh-lab"}


def source(host):
    def empty(node, route):
        return {k:[] for k in adapter.SCOPES}
    db = journal.Journal(":memory:", empty)
    db.scan_page(True)
    db.ingest({"memories":[fixture(host,i) for i in range(130)]})
    return db


def probe(host, token, connect):
    with closing(connect()) as conn:
        try:
            svc.rpc(conn, "wrong", dict(v=replica.WIRE,op="head",start=journal.START))
        except transport.Failure as exc:
            check(str(exc) == "journal HTTP 403", "expected 403")
        else:
            raise transport.Failure("unauthorized request accepted")
    writes = []
    def sink(node, route, payload):
        check(route == "receive" and set(payload)=={"memories"}, "unexpected collection")
        for row in payload["memories"]:
            check(row == fixture(host,len(writes)), "unexpected simulated data")
            writes.append(row["id"])
        return dict(success=True,accepted=len(payload["memories"]))
    with closing(journal.Journal(":memory:", sink)) as target:
        with closing(connect()) as conn:
            def call(msg):
                return svc.rpc(conn,token,msg)
            info = call(dict(v=replica.WIRE,op="head",start=journal.START))
            check(info["head"] == 130 and not info["floor"], "unexpected test source")
            target.save(host,info["epoch"],0,time.time())
            check(replica.pull(target,host,call,pages=1)["seq"]==64,"first page failed")
        # Drop the connection deliberately and resume on a new TLS session.
        with closing(connect()) as conn:
            check(replica.pull(target,host,call)["seq"]==130, "resume failed")
            check(replica.pull(target,host,call,audit=True)["received"]==0 and len(writes)==130,
                  "repeat or integrity error")
    return "PASS 403 64+66 replay=0"


def report(data):
    path = ROOT / "lab.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data), encoding="utf8")
    tmp.replace(path)


def run(hosts):
    token = KEY.read_text(encoding="ascii").strip()
    me = json.loads(ts("status","--json"))["Self"]["DNSName"].lower().rstrip(".")
    stop = ROOT / "stop"
    until = time.time()+86400
    with closing(source(me)) as db, svc.listener(db,token,LOOP):
        stop.unlink(missing_ok=True)
        results = {}
        try:
            while time.time()<until and not stop.exists():
                report(dict(pid=os.getpid(),listener=True,results=results))
                for host in hosts:
                    if host in results and results[host].startswith("PASS"):
                        continue
                    try:
                        results[host] = probe(host,token,lambda:transport.Tailnet(host,port=PORT,timeout=12))
                    except Exception as exc:
                        results[host] = str(exc) if isinstance(exc,transport.Failure) else type(exc).__name__
                    report(dict(pid=os.getpid(),listener=True,results=results))
                for _ in range(30):
                    if stop.exists():
                        break
                    time.sleep(1)
        finally:
            report(dict(pid=os.getpid(),listener=False,results=results))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=["distribute","listen","status","stop","enable","start"])
    parser.add_argument("--received-file",type=Path)
    parser.add_argument("revision")
    parser.add_argument("roster")
    args = parser.parse_args()
    if args.action=="stop":
        (ROOT/"stop").touch()
        return
    hosts = peers(args.revision,args.roster)
    ROOT.mkdir(mode=0o700,parents=True,exist_ok=True)
    if args.action=="distribute":
        with KEY.open("x",encoding="ascii") as f:
            f.write(secrets.token_hex(32))
        for host in hosts:
            ts("file","cp","--name=mesh-lab.key","-",transport.address(host)+":",data=KEY.read_bytes())
            print(host.split(".")[0],"sent")
    elif args.action=="start":
        check(not private_route(),"route already exists; inspect before starting")
        if args.received_file:
            raw = args.received_file.read_bytes().strip()
            check(len(raw)==64 and all(c in b"0123456789abcdef" for c in raw),"invalid lab key file")
            with KEY.open("xb") as f:
                f.write(raw)
        check(KEY.is_file(),"lab key not received")
        child = subprocess.Popen([sys.executable,"-B",str(Path(__file__).resolve()),"listen",
                                  args.revision,args.roster],creationflags=subprocess.CREATE_NO_WINDOW,
                                 stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        for _ in range(40):
            check(child.poll() is None,"listener failed; check last-error.txt")
            try:
                report_data = json.loads((ROOT/"lab.json").read_text("utf8"))
                if report_data["pid"] == child.pid and report_data["listener"]:
                    break
            except (FileNotFoundError, json.JSONDecodeError):
                pass
            time.sleep(0.5)
        else:
            raise transport.Failure("listener not ready")
        subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"enable",
                        args.revision,args.roster],check=True)
    elif args.action=="listen":
        run(hosts)
    else:
        status = json.loads((ROOT/"lab.json").read_text("utf8"))
        if args.action=="enable" and not private_route():
            check(status["listener"],"listener not ready")
            import http.client
            with closing(http.client.HTTPConnection("127.0.0.1", LOOP, timeout=5)) as conn:
                head = svc.rpc(conn, KEY.read_text("ascii").strip(), dict(v=replica.WIRE,op="head",start=journal.START))
                check(head["head"]==130,"unexpected local database")
            ts("serve","--bg",f"--https={PORT}",f"http://127.0.0.1:{LOOP}")
        print("private_route",private_route(),"listener",status["listener"],"pid",status["pid"])
        for host in hosts:
            print(host.split(".")[0],status["results"].get(host,"pending"))


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        reason = str(exc) if isinstance(exc,transport.Failure) else type(exc).__name__
        ROOT.mkdir(mode=0o700,parents=True,exist_ok=True)
        (ROOT/"last-error.txt").write_text(reason,encoding="utf8")
        raise SystemExit(reason)
