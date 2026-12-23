#!/usr/bin/env python3
"""Start the MCP server: the deployed release (releases/current) if there is one, else this folder's code.

"1 Setup and Start.command" runs this, and the server runs it again to restart itself after
deploy.py switches releases. Keep it small and free of imports from the project, so a broken
working copy can never stop the deployed release from starting.
"""
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def main() -> None:
    try:
        rel = (HERE / "releases" / "current").read_text().strip()
    except OSError:
        rel = ""
    entry = HERE / "releases" / rel / "server.py" if rel else None
    env = dict(os.environ, CSM_HOME=str(HERE))
    if entry is not None and entry.is_file():
        env["CSM_RELEASE"] = rel
    else:
        entry = HERE / "server.py"
        env.pop("CSM_RELEASE", None)
    os.chdir(HERE)
    os.execve(sys.executable, [sys.executable, str(entry), *sys.argv[1:]], env)


if __name__ == "__main__":
    main()
