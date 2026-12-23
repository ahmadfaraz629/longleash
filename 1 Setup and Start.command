#!/bin/bash
# Installs (first time) and starts the Longleash MCP server in the background (see service/control.sh).
cd "$(dirname "$0")" || exit 1

find_python() {
  for p in python3.13 python3.12 python3.11 python3.10 \
           /opt/homebrew/bin/python3.13 /opt/homebrew/bin/python3.12 /opt/homebrew/bin/python3.11 \
           /usr/local/bin/python3.12 /usr/local/bin/python3.11 python3; do
    if command -v "$p" >/dev/null 2>&1 && "$p" -c 'import sys; sys.exit(0 if sys.version_info >= (3,10) else 1)' 2>/dev/null; then
      command -v "$p"; return 0
    fi
  done
  return 1
}

if [ ! -x .venv/bin/python ]; then
  PY=$(find_python)
  if [ -z "$PY" ]; then
    BREW=$(command -v brew || ls /opt/homebrew/bin/brew /usr/local/bin/brew 2>/dev/null | head -1)
    if [ -n "$BREW" ]; then
      echo "Installing Python 3.12 with Homebrew..."; "$BREW" install python@3.12 && PY=$(find_python)
    fi
  fi
  if [ -z "$PY" ]; then
    echo "Python 3.10 or newer is needed. Install it from https://www.python.org/downloads/ and run this again."
    read -n1 -p "Press any key to close."; exit 1
  fi
  echo "Using $PY"
  "$PY" -m venv .venv && .venv/bin/pip install -q --upgrade pip && .venv/bin/pip install -q -r requirements.txt || { read -n1 -p "Install failed. Press any key."; exit 1; }
fi

if [ ! -s .token ]; then
  .venv/bin/python -c "import secrets;print(secrets.token_urlsafe(32))" > .token
  chmod 600 .token
fi
if [ "$1" = "--foreground" ]; then
  # the old way, for troubleshooting: the server runs in this window and stops when it closes
  export CSM_TOKEN=$(cat .token)
  echo "Running in this window; close it or press Ctrl-C to stop the server. The key is in the .token file."
  # launch.py runs the deployed release (releases/current, made by deploy.py), or server.py if none yet
  exec .venv/bin/python launch.py
fi
# runs in the background: closing this window doesn't stop it, and it restarts itself after a crash
service/control.sh start server
echo
service/control.sh status
echo
echo "The server runs in the background, so you can close this window."
echo "'3 Server Control.command' shows it, stops it, starts it, and sets whether it starts at login. The key is in the .token file."
echo "To connect ChatGPT, also double-click '2 Start ChatGPT Tunnel.command'."
