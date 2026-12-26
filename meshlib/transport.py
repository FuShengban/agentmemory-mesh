"""Only local HTTP or direct tailnet HTTPS. No redirects, proxies or public DNS fallback."""
from dataclasses import dataclass
import http.client
import ipaddress
import json
import os
import re
from queue import Queue, Empty, Full
from threading import Event, Thread
import socket
import time
from email.utils import parsedate_to_datetime
from datetime import timedelta
import ssl
from pathlib import Path
from contextlib import contextmanager

HOME = Path.home() / ".agentmemory"
ROOT = Path.home() / ".agentmemory-mesh"
if (ROOT / "live" / "active").is_file():
    ROOT = ROOT / "live"
LOCAL = "http://127.0.0.1:3111"


class Failure(Exception):
    pass


def secret():
    key = os.getenv("AGENTMEMORY_SECRET", "").strip()
    if not key and (HOME / ".env").exists():
        for line in (HOME / ".env").read_text("utf-8-sig").splitlines():
            if line.startswith("AGENTMEMORY_SECRET="):
                key = line.partition("=")[2].strip().strip("\"'")
                break
    return key or (HOME / "secret").read_text().strip()


def endpoint(base):
    if not re.fullmatch(r"https://[a-z0-9-]+\.[a-z0-9-]+\.ts\.net", base):
        raise Failure("invalid peer URL")
    return base[8:]


def address(host):
    for info in socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM):
        ip = ipaddress.ip_address(info[4][0])
        if ip in ipaddress.ip_network("100.64.0.0/10") or ip in ipaddress.ip_network("fd7a:115c:a1e0::/48"):
            return str(ip)
    raise Failure("no tailnet address")


class Tailnet(http.client.HTTPSConnection):
    def connect(self):
        target = address(self.host)
        with socket.create_connection((target, self.port), timeout=8) as raw:
            self.sock = ssl.create_default_context().wrap_socket(raw, server_hostname=self.host)
        self.sock.settimeout(self.timeout)


@contextmanager
def response(base, path, data=None, timeout=180):
    conn = (http.client.HTTPConnection("127.0.0.1", 3111, timeout=timeout)
            if base == LOCAL else Tailnet(endpoint(base), timeout=timeout))
    try:
        key = secret()
        if not key:
            raise Failure("empty secret")
        headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json"}
        body = json.dumps(data, ensure_ascii=False, allow_nan=False).encode() if data is not None else None
        conn.request("POST" if body else "GET", "/agentmemory/" + path, body, headers)
        result = conn.getresponse()
        if result.status != 200:
            raise Failure(f"HTTP {result.status}")
        yield result
    finally:
        conn.close()


class Reply(dict):
    source_start = None


def request(base, route, data=None):
    native = (route in ("import","forget","lessons/get","lessons/delete") or
              route.startswith(("crystals?", "lessons?", "audit?", "memories/", "export?collections=")))
    if native and base != LOCAL:
        raise Failure("local API only")
    path = route if route == "health" or native else "mesh/" + route
    started = time.monotonic()
    with response(base, path, data, 10 if route == "health" else 180) as result:
        raw = result.read(16_777_217)
        if len(raw) > 16_777_216:
            raise Failure("response too large")
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise Failure("invalid response")
        reply = Reply(value)
        if route.startswith("export?") and result.headers.get("Date"):
            remote = parsedate_to_datetime(result.headers["Date"])
            if remote.tzinfo is not None:
                reply.source_start = remote - timedelta(seconds=time.monotonic() - started)
        return reply


SCOPES = {b"memory": "memories", b"action": "actions",
          b"semantic": "semantic", b"procedural": "procedural"}


@dataclass(frozen=True)
class Removed:
    scope: str
    ident: str


def frames(stream, direct=True):
    """Read complete 0.9.40 rows only. Other supported changes request a scan."""
    kind = b""
    while line := stream.readline(1048577):
        if len(line) > 1048576:
            raise Failure("oversized event")
        if line.startswith(b"event:"):
            kind = line[6:].strip()
        elif line.startswith(b"data:") and kind:
            entity, _, op = kind.partition(b".")
            kind = b""
            if entity not in SCOPES:
                continue
            if direct and op == b"deleted":
                key = "memoryId" if entity == b"memory" else "id"
                ident = json.loads(line[5:])["data"].get(key)
                if isinstance(ident, str) and ident:
                    yield Removed(SCOPES[entity], ident)
                    continue
            if direct and op in (b"created", b"updated"):
                data = json.loads(line[5:])["data"]
                row = data.get(entity.decode())
                key = "memoryId" if entity == b"memory" else "id"
                if (isinstance(row, dict) and row.get("id") and row["id"] == data.get(key)
                        and row.get("updatedAt") and
                        (entity != b"memory" or row["updatedAt"] == data.get("updatedAt"))):
                    yield SCOPES[entity], row
                    continue
            yield entity
        elif not line.strip():
            kind = b""


def batches(source, interval=0.075, limit=64):
    """A bounded reader allows a sparse stream to flush without waiting for a heartbeat."""
    inbox = Queue(maxsize=limit)
    closed = Event()
    end = object()

    def put(value):
        while not closed.is_set():
            try:
                inbox.put(value, timeout=0.2)
                return True
            except Full:
                pass
        return False

    def read():
        try:
            for value in source:
                if not put(value):
                    return
        except Exception as exc:
            put(exc)
        finally:
            put(end)

    Thread(target=read, daemon=True).start()
    try:
        while True:
            item = inbox.get()
            batch = {}
            deadline = time.monotonic() + interval
            for index in range(limit):
                if not isinstance(item, tuple):
                    break
                scope, row = item
                batch.setdefault(scope, []).append(row)
                item = None
                remaining = deadline - time.monotonic()
                if remaining <= 0 or index == limit - 1:
                    break
                try:
                    item = inbox.get(timeout=remaining)
                except Empty:
                    break
            if batch:
                yield batch
            if item is end:
                return
            if isinstance(item, Exception):
                raise item
            if isinstance(item, (bytes, Removed)):
                yield item
    finally:
        closed.set()


def events(base):
    direct = request(base, "health").get("version") == "0.9.40"
    with response(base, "viewer/events", timeout=90) as stream:
        if stream.headers.get_content_type() != "text/event-stream":
            raise Failure("SSE unavailable")
        yield b"connected"
        yield from batches(frames(stream, direct))
