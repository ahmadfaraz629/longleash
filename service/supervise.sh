#!/bin/bash
# Keeps one service (server or tunnel) running in the background, detached from any Terminal window:
# if it stops by itself (a crash), it's started again; service/control.sh stop ends both.
# control.sh starts this in its own session, so closing Terminal doesn't stop it. It isn't run by launchd:
# macOS doesn't let launchd services into the Documents folder without Full Disk Access, while processes
# started from Terminal keep Terminal's access, for the server and for the Claude jobs it runs.
cd "$(dirname "$0")/.." || exit 1
n=$1
STATE=data/service
mkdir -p "$STATE" data/logs
LOG=data/logs/$n.log
say() { echo "$(date '+%F %T') supervisor: $*" >>"$LOG"; }

echo $$ >"$STATE/$n.supervisor"
child=
trap 'touch "$STATE/$n.stop"; [ -n "$child" ] && kill -TERM "$child" 2>/dev/null' TERM INT
trap '' HUP

while :; do
  started=$SECONDS
  # keep the log under 5 MB (the previous one is kept as .1); rotated here, while nothing has it open
  if [ -f "$LOG" ] && [ "$(stat -f %z "$LOG")" -gt 5242880 ]; then mv -f "$LOG" "$LOG.1"; fi
  # a login shell gives the service, and the jobs the server starts, your usual PATH (Homebrew, nvm)
  /bin/zsh -lic 'exec "$0" "$1"' "$PWD/service/run.sh" "$n" </dev/null >>"$LOG" 2>&1 &
  child=$!
  echo "$child" >"$STATE/$n.pid"
  wait "$child"; rc=$?
  while kill -0 "$child" 2>/dev/null; do wait "$child"; rc=$?; done   # a trapped signal ends wait early
  [ -f "$STATE/$n.stop" ] && break
  if [ $((SECONDS - started)) -lt 30 ]; then pause=10; else pause=1; fi
  say "the $n stopped (exit $rc); starting it again in $pause s"
  sleep "$pause"
  [ -f "$STATE/$n.stop" ] && break
done
say "stopped"
rm -f "$STATE/$n.pid" "$STATE/$n.supervisor" "$STATE/$n.stop"
