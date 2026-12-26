"""Non-activating Windows readiness check for a four-device cutover."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys

from meshlib import conflict, journal_service, state, transport

HERE = Path(__file__).resolve().parent
PORT = journal_service.PRIVATE_PORT
LOOPBACK = 43119


def require(ok, msg):
    if not ok:
        raise transport.Failure(msg)


def command(*args):
    return subprocess.check_output(args, cwd=HERE, stderr=subprocess.DEVNULL,
                                   timeout=20, encoding="utf-8").strip()


def roster(status, registered, names):
    require(status.get("BackendState") == "Running", "Tailscale offline")
    own = status["Self"]["DNSName"].rstrip(".").lower()
    transport.endpoint("https://" + own)
    space = own.split(".",1)[1]
    require(len(names) == len(set(names)) == 4, "need four unique device names")
    hosts = sorted(n.lower() + "." + space for n in names)
    require(len(set(hosts)) == 4 and own in hosts, "unexpected local identity")
    expected = sorted("https://" + h for h in hosts if h != own)
    require(sorted(registered) == expected, "peer registry mismatch; do not edit automatically")
    live = {p.get("DNSName","").rstrip(".").lower():p for p in status["Peer"].values()}
    for url in expected:
        h = transport.endpoint(url)
        require(h in live and live[h].get("Online") is True, "expected peer offline or absent")
        require(transport.address(h) in live[h].get("TailscaleIPs",[]), "DNS and tailnet address disagree")
    return own.split(".")[0], expected, conflict.digest(hosts)


def routes(config):
    def uses(host):
        return host.rsplit(":",1)[-1] == str(PORT)
    public = [k for k,v in (config.get("AllowFunnel") or {}).items() if v]
    require(not any(map(uses,public)), "target port is public")
    require(str(PORT) not in (config.get("TCP") or {}), "target port is occupied")
    handlers = config.get("Web") or {}
    require(not any(map(uses,handlers)), "target route already exists")
    require(not any(":" + str(LOOPBACK) in json.dumps(item) for item in handlers.values()),
            "journal loopback already proxied")
    return any(key.endswith(":443") for key in public)


def stage(root, revision, peers):
    folder = root / "staging" / revision
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    dest = folder / "journal-peers.json"
    require(not dest.is_symlink(), "candidate is a symlink")
    if dest.exists():
        require(json.loads(dest.read_text(encoding="utf-8")) == peers,
                "different staged roster; review before changing")
    else:
        with dest.open("x", encoding="utf-8") as f:
            json.dump(peers, f, indent=2)
    return dest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--nodes", nargs=4, required=True)
    parser.add_argument("--stage", action="store_true")
    args = parser.parse_args()
    require(sys.version_info >= (3,11), "Python 3.11+ required")
    revision = command("git","rev-parse","HEAD")
    require(not command("git","status","--porcelain"), "working tree has changes")
    ts = shutil.which("tailscale.exe") or shutil.which("tailscale")
    require(ts, "Tailscale CLI missing")
    status = json.loads(command(ts,"status","--json"))
    serve = json.loads(command(ts,"serve","status","--json") or "{}")
    require(isinstance(serve,dict), "unknown Serve configuration")
    local, peers, group = roster(status, state.registered(), args.nodes)
    funnel = routes(serve)
    health = transport.request(transport.LOCAL,"health")
    require(health.get("version") == "0.9.40" and health.get("status") == "healthy",
            "need healthy local AgentMemory 0.9.40")
    for port in (LOOPBACK,PORT):
        with closing(socket.socket(socket.AF_INET,socket.SOCK_STREAM)) as sock:
            if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
                sock.setsockopt(socket.SOL_SOCKET,socket.SO_EXCLUSIVEADDRUSE,1)
            sock.bind(("127.0.0.1",port))
    require(not (state.ROOT/"journal.sqlite").exists(), "journal exists; do not reset")
    require(not (state.ROOT/"journal-peers.json").exists(), "active roster exists; do not overwrite")
    guard = state.HOME/"guard"/"agentmemory-ensure.ps1"
    embedded = guard.exists() and b"mesh_sync.py" in guard.read_bytes()
    if args.stage:
        stage(state.ROOT,revision,peers)
    print(json.dumps(dict(node=local, revision=revision, roster=group,
        python=sys.version.split()[0], agentmemory=health["version"], online_peers=len(peers),
        available_https_port=PORT, available_loopback_port=LOOPBACK, funnel_443=funnel,
        legacy_guard_calls_mesh=embedded, staged=args.stage, activated=False,
        free_gib=shutil.disk_usage(Path.home()).free//(1024**3))))


if __name__ == "__main__":
    try:
        main()
    except transport.Failure as exc:
        sys.exit(str(exc))
    except Exception as exc:
        sys.exit("preflight failed: " + type(exc).__name__)
