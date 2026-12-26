"""Isolated iii state-worker recovery drill. No live service calls or in-place restore."""
import argparse
from contextlib import contextmanager, ExitStack
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
import sys


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def inventory(root):
    result = {}
    for path in root.iterdir():
        require(path.is_file() and not path.is_symlink() and path.suffix == ".bin",
                "unexpected store entry")
        with path.open("rb") as f:
            result[path.name] = hashlib.file_digest(f, "sha256").hexdigest()
    require(result, "empty store")
    return result


def private_workspace(work):
    if os.name != "nt":
        work.chmod(0o700)
        return
    import csv
    system = Path(os.environ["SystemRoot"]) / "System32"
    sid = next(csv.reader([subprocess.check_output(
        [system/"whoami.exe","/user","/fo","csv","/nh"]).decode("ascii", "replace").strip()]))[1]
    require(sid.startswith("S-1-"), "account lookup failed")
    subprocess.run([system/"icacls.exe",work,"/inheritance:r","/grant:r",
                    "*"+sid+":(OI)(CI)F","*S-1-5-18:(OI)(CI)F"],
                   capture_output=True,check=True)


@contextmanager
def isolated(iii, worker, work, store):
    work.mkdir()
    cfg = work / "config"
    cfg.mkdir()
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    url = f"ws://127.0.0.1:{port}"
    env = {k:v for k,v in os.environ.items() if k.upper() in
           ("SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT", "SYSTEMDRIVE")}
    env.update({key:str(work) for key in ("HOME","USERPROFILE","TEMP","TMP","APPDATA","LOCALAPPDATA")})
    env.update(III_URL=url, NO_COLOR="1")
    engine = dict(workers=[
        dict(name="configuration", config=dict(adapter=dict(name="fs", config=dict(directory=str(cfg))))),
        dict(name="iii-worker-manager", config=dict(host="127.0.0.1", port=port))])
    state = dict(adapter=dict(name="kv", config=dict(store_method="file_based",
                 file_path=str(store), save_interval_ms=500)))
    (work/"engine.yaml").write_text(json.dumps(engine))
    (work/"seed.yaml").write_text(json.dumps(state))
    opts = dict(cwd=work, env=env, stdin=subprocess.DEVNULL,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    with ExitStack() as stack:
        def start(*cmd):
            proc = subprocess.Popen(cmd, **opts, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            def stop():
                if proc.poll() is None:
                    proc.terminate()
                proc.wait(timeout=10)
            stack.callback(stop)
            return proc
        server = start(iii, "--no-update-check", "--config", "engine.yaml")
        for _ in range(60):
            require(server.poll() is None, "isolated engine exited")
            with socket.socket() as sock:
                sock.settimeout(.15)
                if sock.connect_ex(("127.0.0.1", port)) == 0:
                    break
            time.sleep(.15)
        else:
            raise RuntimeError("isolated engine unavailable")
        child = start(worker, "--url", url, "--config", "seed.yaml")
        def call(fn, **payload):
            require(server.poll() is None and child.poll() is None, "isolated worker exited")
            r = subprocess.run([iii, "--no-update-check", "trigger", "state::"+fn,
                "--engine", url, "--json", json.dumps(payload)], **opts,
                capture_output=True, timeout=15)
            if r.returncode:
                raise RuntimeError("worker not ready")
            return json.loads(r.stdout)
        for _ in range(40):
            try:
                call("list", scope="mesh_recovery_probe")
                break
            except RuntimeError:
                time.sleep(.25)
        else:
            raise RuntimeError("isolated state unavailable")
        yield call


def probe(iii, worker, work):
    path = work / "synthetic"
    path.mkdir()
    marker = os.urandom(12).hex()
    with isolated(iii, worker, work/"first", path) as call:
        call("set", scope="mesh_recovery_probe", key="probe", value=dict(marker=marker))
        for _ in range(60):
            if any(path.glob("*.bin")):
                time.sleep(1)
                break
            time.sleep(.2)
        require(any(path.glob("*.bin")), "worker ignored isolated store")
    copy = work / "synthetic-copy"
    shutil.copytree(path, copy)
    with isolated(iii, worker, work/"second", copy) as call:
        rows = call("list", scope="mesh_recovery_probe")
        require(rows == [dict(marker=marker)], "synthetic reload mismatch")
    print("isolated reload OK")


def drill(iii, worker, work, source, *, backup=None):
    require(source.name == "state_store.db" and source.is_dir(), "unexpected source")
    backup, restored = backup or work/"copy", work/"restored"
    before = inventory(source)
    shutil.copytree(source, backup, symlinks=True, copy_function=shutil.copyfile)
    for _ in range(4):
        copied = inventory(backup)
        after = inventory(source)
        if before == copied == after:
            break
        require(set(copied) <= set(after), "source lost files during copy")
        before = after
        for name, digest in before.items():
            if copied.get(name) != digest:
                shutil.copyfile(source/name, backup/name)
    else:
        raise RuntimeError("store changed during copy")
    shutil.copytree(backup, restored, copy_function=shutil.copyfile)
    require(before == inventory(restored), "restore digest mismatch")
    counts = {}
    with isolated(iii, worker, work/"verify", restored) as call:
        for scope in ("mem:actions","mem:crystals","mem:memories"):
            if scope.replace(":", "%3A")+".bin" not in before:
                continue
            rows = call("list", scope=scope)
            require(isinstance(rows, list) and rows and all(isinstance(r,dict) and
                    isinstance(r.get("id"),str) for r in rows), "invalid restored rows")
            require(len({r["id"] for r in rows}) == len(rows), "non-unique ID")
            counts[scope] = len(rows)
    require(len(counts) >= 2, "insufficient scopes")
    require(inventory(backup) == before, "backup changed")
    print(json.dumps(dict(files=len(before), restored_counts=counts)))
    return before


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--iii", type=Path, required=True)
    parser.add_argument("--worker", type=Path, required=True)
    parser.add_argument("--drill-source", type=Path)
    args = parser.parse_args()
    if sys.version_info < (3,11):
        parser.error("requires Python 3.11+")
    with tempfile.TemporaryDirectory(prefix="mesh-check-") as tmp:
        work = Path(tmp).resolve()
        private_workspace(work)
        iii, worker = args.iii.resolve(strict=True), args.worker.resolve(strict=True)
        probe(iii, worker, work)
        if args.drill_source:
            drill(iii, worker, work, args.drill_source.resolve(strict=True))
    print("temporary drill directory removed")
