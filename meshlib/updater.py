"""Stage trusted, digest-pinned local releases. Activation on next launch."""
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import json
import re
import tempfile
import zipfile
from . import VERSION, state


RUNTIME = {"meshlib/" + name + ".py" for name in (
            "__init__", "cli", "core", "transport", "adapter", "crystals", "lifecycle", "scheduler", "state",
            "journal", "journal_service", "replica", "conflict", "daemon", "doctor", "dashboard", "updater")}

def version(value):
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", value):
        raise state.Failure("invalid version")
    return tuple(map(int, value.split(".")))


def activate(root, target, previous):
    path = root / "active.json"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"active": target, "previous": previous}), encoding="utf8")
    tmp.replace(path)


def release(path, expected, install=False, root=state.ROOT):
    data = Path(path).read_bytes()
    if sha256(data).hexdigest() != expected.lower():
        raise state.Failure("release checksum mismatch")
    with zipfile.ZipFile(BytesIO(data)) as archive:
        names = archive.namelist()
        required = RUNTIME
        if set(names) != required or len(names) != len(required) or sum(
                m.file_size for m in archive.infolist()) > 4_000_000:
            raise state.Failure("invalid release contents")
        files = {name: archive.read(name) for name in names}
    for name, source in files.items():
        compile(source, name, "exec")
    match = re.search(rb'^VERSION = "([0-9.]+)"\r?$', files["meshlib/__init__.py"], re.M)
    if not match:
        raise state.Failure("missing version")
    target = match[1].decode()
    if version(target) <= version(VERSION):
        raise state.Failure("not a newer version")
    if install:
        releases = root / "releases"
        releases.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=releases) as temp:
            package = Path(temp) / "meshlib"
            package.mkdir()
            for name, contents in files.items():
                (Path(temp) / name).write_bytes(contents)
            destination = releases / expected.lower()
            if not destination.exists():
                Path(temp).rename(destination)
            elif any((destination / k).read_bytes() != v for k, v in files.items()):
                raise state.Failure("installed files changed")
        pointer = root / "active.json"
        old = json.loads(pointer.read_text())["active"] if pointer.exists() else "base"
        activate(root, expected.lower(), old)
    return target


def rollback(root=state.ROOT):
    pointer = json.loads((root / "active.json").read_text())
    old = pointer["previous"]
    if old != "base" and (not re.fullmatch("[a-f0-9]{64}", old)
                          or not (root / "releases" / old / "meshlib/cli.py").exists()):
        raise state.Failure("previous release missing")
    activate(root, old, pointer["active"])


def pack(output):
    """Build an upgrade archive with exactly the supported runtime files."""
    root = Path(__file__).parent
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(RUNTIME):
            archive.write(root / Path(name).name, name)
    return sha256(output.read_bytes()).hexdigest()
