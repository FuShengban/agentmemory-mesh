"""Only local HTTP or direct tailnet HTTPS. No redirects, proxies or public DNS fallback."""
import http.client
import ipaddress
import json
import os
import re
import socket
import ssl
from pathlib import Path
from contextlib import contextmanager

HOME = Path.home() / ".agentmemory"
ROOT = Path.home() / ".agentmemory-mesh"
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
        with socket.create_connection((target, 443), timeout=8) as raw:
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


def request(base, route, data=None):
    path = route if route == "health" else "mesh/" + route
    with response(base, path, data, 10 if route == "health" else 180) as result:
        raw = result.read(16_777_217)
        if len(raw) > 16_777_216:
            raise Failure("response too large")
        value = json.loads(raw)
        if not isinstance(value, dict):
            raise Failure("invalid response")
        return value


def frames(stream):
    kind = b""
    while line := stream.readline(1048577):
        if len(line) > 1048576:
            raise Failure("oversized event")
        if line.startswith(b"event:"):
            kind = line[6:].strip()
        elif line.startswith(b"data:") and kind:
            if kind in (b"memory.created", b"memory.updated"):
                data = json.loads(line[5:])["data"]
                record = data.get("memory")
                if (isinstance(record, dict) and record.get("id") == data.get("memoryId")
                        and record.get("updatedAt") == data.get("updatedAt")):
                    yield record
                else:
                    yield b"memory"
            else:
                yield kind.split(b".")[0]
            kind = b""
        elif not line.strip():
            kind = b""


def events(base):
    # Only accept full event bodies from the reviewed wire version.
    direct = request(base, "health").get("version") == "0.9.40"
    with response(base, "viewer/events", timeout=90) as stream:
        if stream.headers.get_content_type() != "text/event-stream":
            raise Failure("SSE unavailable")
        yield b"connected"
        for frame in frames(stream):
            yield b"memory" if isinstance(frame, dict) and not direct else frame
