#!/bin/bash
# Runs the server or the tunnel itself; service/supervise.sh runs this, through a login shell.
# No secrets in here: the server's key is read from .token at start.
cd "$(dirname "$0")/.." || exit 1

case "$1" in
  server)
    CSM_TOKEN=$(cat .token 2>/dev/null)
    if [ ${#CSM_TOKEN} -lt 24 ]; then
      echo "$(date '+%F %T') no key in .token: run '1 Setup and Start.command' once"; exit 78
    fi
    export CSM_TOKEN
    # deploy.py runs this if the server stops instead of restarting, instead of opening a Terminal window
    export CSM_START_COMMAND="'$PWD/service/control.sh' start server"
    echo "$(date '+%F %T') starting the server"
    exec .venv/bin/python launch.py
    ;;
  tunnel)
    echo "$(date '+%F %T') starting the tunnel"
    exec cloudflared tunnel --config cloudflared.yml run
    ;;
  *)
    echo "usage: service/run.sh server|tunnel"; exit 64
    ;;
esac
