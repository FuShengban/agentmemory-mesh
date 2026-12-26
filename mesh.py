"""Stable entry point. --base bypasses a broken installed release."""
import json
from pathlib import Path
import re
import sys


def launch():
    root = Path.home() / ".agentmemory-mesh"
    pointer = root / "active.json"
    if sys.argv[1:2] == ["--base"]:
        sys.argv.pop(1)
    elif pointer.exists():
        active = json.loads(pointer.read_text())["active"]
        if active != "base":
            if not re.fullmatch("[a-f0-9]{64}", active):
                raise ValueError
            package = root / "releases" / active
            if not (package / "meshlib/__init__.py").is_file():
                raise FileNotFoundError
            sys.path.insert(0, str(package))
    from meshlib.cli import main
    from meshlib.transport import Failure
    try:
        return main()
    except Failure as exc:
        sys.exit(str(exc))


if __name__ == "__main__":
    try:
        sys.exit(launch())
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception as exc:
        sys.exit(type(exc).__name__)
