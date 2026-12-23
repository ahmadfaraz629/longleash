#!/bin/bash
# The server and the Cloudflare tunnel, run in the background: closing Terminal doesn't stop them, and
# each has a supervisor that starts it again if it crashes.
#
#   service/control.sh [status]                      what's running, and whether ChatGPT can reach it
#   service/control.sh start|stop|restart [server|tunnel|all]
#   service/control.sh logs server|tunnel [lines|-f]
#   service/control.sh url                           copy the ChatGPT connector URL to the clipboard
#   service/control.sh login on|off                  start both when you log in to the Mac, or not
#   "3 Server Control.command"                       the same, as a menu
#
# Start them from Terminal (the .command files do): macOS gives background processes started there
# Terminal's access to Documents and Desktop, which the server and its Claude jobs need. A launchd
# service started directly would get none (macOS refuses it without Full Disk Access). So "start at login"
# is a launchd item that only opens Terminal at login, with a small script outside Documents that runs
# 'control.sh boot' here.
# Nothing here prints the server's key.
DIR=$(cd "$(dirname "$0")/.." && pwd)
STATE="$DIR/data/service"
LOGS="$DIR/data/logs"
LOGIN_LABEL=local.longleash.login
LOGIN_PLIST="$HOME/Library/LaunchAgents/$LOGIN_LABEL.plist"
# outside Documents, where launchd may look: it only holds the path of this script
LOGIN_SCRIPT="$HOME/Library/Application Support/longleash/start-at-login.command"

names() {
  case "${1:-all}" in
    server|tunnel) echo "$1" ;;
    all|both) echo "server tunnel" ;;
    *) echo "Unknown service '$1': use server, tunnel or all." >&2; exit 64 ;;
  esac
}
alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }
gone() { ! alive "$1"; }
sup_pid() {   # the supervisor keeping $1 running, if there is one
  local p; p=$(cat "$STATE/$1.supervisor" 2>/dev/null)
  alive "$p" && ps -o command= -p "$p" | grep -q "supervise.sh $1" && echo "$p"
}
pid_of() {    # the supervised server or tunnel process
  local p; [ -n "$(sup_pid "$1")" ] || return 0
  p=$(cat "$STATE/$1.pid" 2>/dev/null); alive "$p" && echo "$p"
}
port() { sed -n 's/.*"port": \([0-9]*\).*/\1/p' "$DIR/data/server.json" 2>/dev/null | grep . ||
  sed -n 's/^[[:space:]]*CSM_PORT=\([0-9]*\).*/\1/p' "$DIR/settings.env" 2>/dev/null | tail -1 | grep . || echo 8765; }
host() { sed -n 's/^[[:space:]]*-[[:space:]]*hostname:[[:space:]]*//p' "$DIR/cloudflared.yml" 2>/dev/null | head -1 | tr -d "\"' "; }
other_server_pid() {   # this folder's server, started the old way (in a Terminal window), holding the port
  local p; p=$(lsof -nP -iTCP:"$(port)" -sTCP:LISTEN -t 2>/dev/null | head -1)
  [ -n "$p" ] && [ "$p" != "$(pid_of server)" ] && ps -o command= -p "$p" | grep -qF "$DIR" && echo "$p"
}
foreign_port_pid() {   # another program holding the server's port
  local p; p=$(lsof -nP -iTCP:"$(port)" -sTCP:LISTEN -t 2>/dev/null | head -1)
  [ -n "$p" ] && [ "$p" != "$(pid_of server)" ] && ! ps -o command= -p "$p" | grep -qF "$DIR" && echo "$p"
}
other_tunnel_pids() {   # this folder's tunnels started the old way
  local p
  for p in $(pgrep -f "cloudflared tunnel --config cloudflared.yml run"); do
    [ "$p" = "$(pid_of tunnel)" ] && continue
    [ "$(lsof -a -p "$p" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')" = "$DIR" ] && echo "$p"
  done
}
server_tools() {   # how many tools the server lists, asked with the key (sent on stdin, not the command line)
  local tok; tok=$(cat "$DIR/.token" 2>/dev/null) || return 1
  printf 'header = "Authorization: Bearer %s"\n' "$tok" |
    curl -s -m 8 -K - -X POST "http://127.0.0.1:$(port)/mcp" -H 'Content-Type: application/json' \
      -H 'Accept: application/json, text/event-stream' -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' |
    grep -o '"inputSchema"' | wc -l | tr -d ' '
}
tunnel_connections() {   # connections to Cloudflare, from the tunnel's local metrics page
  local p m; p=${1:-$(pid_of tunnel)}; [ -n "$p" ] || { echo 0; return; }
  m=$(lsof -nP -a -p "$p" -iTCP -sTCP:LISTEN 2>/dev/null | awk 'NR>1{print $9; exit}')
  [ -n "$m" ] && curl -s -m 3 "http://$m/ready" | sed -n 's/.*"readyConnections":\([0-9]*\).*/\1/p' | grep . || echo 0
}
server_up() { [ "$(server_tools)" -gt 0 ] 2>/dev/null; }
tunnel_up() { [ "$(tunnel_connections)" -gt 0 ] 2>/dev/null; }
wait_until() {   # wait_until SECONDS COMMAND...: true once COMMAND succeeds
  local end=$((SECONDS + $1)); shift
  while [ $SECONDS -lt $end ]; do "$@" && return 0; sleep 1; done; return 1
}
stop_pids() {   # stop_pids PID...: SIGTERM, then SIGKILL whatever is left after 25 s
  local p; [ -n "$*" ] || return 0
  kill -TERM "$@" 2>/dev/null
  for p in "$@"; do wait_until 25 gone "$p" || kill -KILL "$p" 2>/dev/null; done
}

spawn() {   # start the supervisor in its own session, with a clean environment (the login shell fills it in)
  mkdir -p "$STATE" "$LOGS"; rm -f "$STATE/$1.stop"
  "$DIR/.venv/bin/python" -c '
import os, subprocess, sys
subprocess.Popen(sys.argv[1:], start_new_session=True, stdin=subprocess.DEVNULL,
                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)' \
    /usr/bin/env -i HOME="$HOME" USER="$USER" LOGNAME="${LOGNAME:-$USER}" SHELL=/bin/zsh \
      TMPDIR="${TMPDIR:-$(getconf DARWIN_USER_TEMP_DIR)}" LANG="${LANG:-en_US.UTF-8}" \
      ${SSH_AUTH_SOCK:+SSH_AUTH_SOCK=$SSH_AUTH_SOCK} \
      /bin/bash "$DIR/service/supervise.sh" "$1"
}

start_one() {
  local n=$1 old
  if [ -n "$(sup_pid "$n")" ]; then
    if [ "$n" = server ]; then wait_until 60 server_up; else wait_until 30 tunnel_up; fi
    echo "The $n is already running."; return 0
  fi
  if [ "$n" = server ]; then
    [ -n "$(foreign_port_pid)" ] && { echo "Port $(port) is used by another program (process $(foreign_port_pid))."; return 1; }
    old=$(other_server_pid)
    [ -n "$old" ] && { echo "Stopping the server running in a Terminal window (process $old)..."; stop_pids "$old"; }
    spawn server
    wait_until 60 server_up && echo "Server started." || { echo "The server didn't answer within a minute: see 'service/control.sh logs server'."; return 1; }
  else
    [ -f "$DIR/cloudflared.yml" ] || { echo "No cloudflared.yml: set up the named tunnel first (README, 'A stable URL')."; return 1; }
    old=$(other_tunnel_pids)
    spawn tunnel
    wait_until 30 tunnel_up && echo "Tunnel started." || { echo "The tunnel didn't connect within 30 seconds: see 'service/control.sh logs tunnel'."; return 1; }
    # the new tunnel is connected, so the old one can go without a gap
    [ -n "$old" ] && { echo "Stopping the tunnel running in a Terminal window (process $(echo $old))."; stop_pids $old; }
  fi
  return 0
}

stop_one() {
  local n=$1 s p old
  s=$(sup_pid "$n"); p=$(pid_of "$n")
  if [ "$n" = server ]; then old=$(other_server_pid); else old=$(other_tunnel_pids); fi
  if [ -z "$s$p$old" ]; then echo "The $n isn't running."; return 0; fi
  mkdir -p "$STATE"; touch "$STATE/$n.stop"   # tells the supervisor not to start it again
  stop_pids $p $old
  [ -n "$s" ] && { wait_until 15 gone "$s" || kill -TERM "$s" 2>/dev/null; }
  if [ "$n" = server ]; then
    echo "Server stopped. Running jobs carry on; their approvals and messages wait until it's back."
  else
    echo "Tunnel stopped. ChatGPT can't reach the server until it's started again."
  fi
}

restart_one() {
  local n=$1 p before
  p=$(pid_of "$n")
  [ -n "$p" ] || { start_one "$n"; return; }
  if [ "$n" = server ]; then
    # the same graceful restart a deploy uses: finish open requests, then start the deployed release
    before=$(sed -n 's/.*"started_at": \([0-9.]*\).*/\1/p' "$DIR/data/server.json")
    restarted() { [ "$(sed -n 's/.*"started_at": \([0-9.]*\).*/\1/p' "$DIR/data/server.json")" != "$before" ] && server_up; }
    kill -HUP "$p"
    wait_until 60 restarted && echo "Server restarted." || { echo "The server didn't come back within a minute: see 'service/control.sh logs server'."; return 1; }
  else
    kill -TERM "$p"   # its supervisor starts it again
    newer() { local q; q=$(pid_of tunnel); [ -n "$q" ] && [ "$q" != "$p" ] && tunnel_up; }
    wait_until 40 newer && echo "Tunnel restarted." || { echo "The tunnel didn't reconnect within 40 seconds: see 'service/control.sh logs tunnel'."; return 1; }
  fi
}

status() {
  local n p s h code jobs label
  echo "Longleash"
  for n in server tunnel; do
    p=$(pid_of "$n"); s=$(sup_pid "$n")
    if [ -n "$p" ] && [ "$n" = server ]; then
      if server_up; then
        label="running in the background (process $p, release $(sed -n 's/.*"release": "\([^"]*\)".*/\1/p' "$DIR/data/server.json"), $(server_tools) tools)"
      else label="starting, or not answering (process $p)"; fi
    elif [ -n "$p" ]; then label="running in the background (process $p, $(tunnel_connections) connection(s) to Cloudflare)"
    elif [ -n "$s" ]; then label="restarting after it stopped: see 'service/control.sh logs $n'"
    elif [ "$n" = server ] && [ -n "$(other_server_pid)" ]; then label="running in a Terminal window (process $(other_server_pid)); Start moves it to the background"
    elif [ "$n" = tunnel ] && [ -n "$(other_tunnel_pids)" ]; then label="running in a Terminal window (process $(other_tunnel_pids | tr '\n' ' ')); Start moves it to the background"
    else label="stopped"
    fi
    printf '  %-8s %s\n' "$([ $n = server ] && echo Server || echo Tunnel)" "$label"
  done
  h=$(host)
  if [ -n "$h" ]; then
    code=$(curl -s -o /dev/null -w '%{http_code}' -m 10 -X POST "https://$h/mcp")
    case "$code" in
      401) echo "  ChatGPT  https://$h/mcp is reachable (and refuses requests without the key)" ;;
      000) echo "  ChatGPT  https://$h/mcp can't be checked: no answer (is this Mac online?)" ;;
      *)   echo "  ChatGPT  https://$h/mcp is NOT reachable (HTTP $code)" ;;
    esac
  fi
  jobs=$(sqlite3 -readonly "$DIR/data/jobs.sqlite3" "select group_concat(c || ' ' || replace(status, '_', ' '), ', ') from
    (select status, count(*) c from jobs where status in ('queued','starting','running','waiting_for_approval') group by status)" 2>/dev/null)
  echo "  Jobs     ${jobs:-none active}"
  if login_on; then echo "  Login    starts when you log in to this Mac"; else echo "  Login    doesn't start by itself after the Mac restarts"; fi
}

login_on() { [ -f "$LOGIN_PLIST" ]; }

login() {
  case "$1" in
    on)
      mkdir -p "$(dirname "$LOGIN_SCRIPT")" "$(dirname "$LOGIN_PLIST")"
      cat >"$LOGIN_SCRIPT" <<SCRIPT
#!/bin/bash
# Opened in Terminal at login (launchd item $LOGIN_LABEL), so the server and tunnel get Terminal's
# access to Documents. Made by $DIR/service/control.sh login on; removed by 'login off'.
exec "$DIR/service/control.sh" boot
SCRIPT
      chmod 755 "$LOGIN_SCRIPT"
      cat >"$LOGIN_PLIST" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>$LOGIN_LABEL</string>
  <key>ProgramArguments</key>
  <array><string>/usr/bin/open</string><string>-g</string><string>-a</string><string>Terminal</string><string>$LOGIN_SCRIPT</string></array>
  <key>RunAtLoad</key><true/>
  <key>AssociatedBundleIdentifiers</key><string>com.apple.Terminal</string>
  <key>StandardOutPath</key><string>$HOME/Library/Logs/longleash-login.log</string>
  <key>StandardErrorPath</key><string>$HOME/Library/Logs/longleash-login.log</string>
</dict>
</plist>
PLIST
      plutil -lint -s "$LOGIN_PLIST" || return 1
      # register it now, which also runs it once: Terminal opens and starts whatever isn't running
      launchctl bootout "gui/$(id -u)/$LOGIN_LABEL" 2>/dev/null
      launchctl bootstrap "gui/$(id -u)" "$LOGIN_PLIST" || return 1
      echo "The server and tunnel will start when you log in (a Terminal window opens in the background for it)."
      echo "macOS may say Terminal added a background item; it's listed in System Settings > General > Login Items."
      ;;
    off)
      launchctl bootout "gui/$(id -u)/$LOGIN_LABEL" 2>/dev/null
      rm -f "$LOGIN_PLIST" "$LOGIN_SCRIPT"
      echo "They won't start at login any more. Running ones keep running."
      ;;
    *)
      if login_on; then echo "Starts at login: yes"; else echo "Starts at login: no"; fi
      ;;
  esac
}

boot() {   # what runs at login
  mkdir -p "$LOGS"
  echo "$(date '+%F %T') login: starting the server and tunnel" >>"$LOGS/login.log"
  for n in server tunnel; do start_one "$n"; done 2>&1 | tee -a "$LOGS/login.log"
  echo; status
  echo; echo "Started at login. You can close this window; the server and tunnel keep running."
}

logs() {
  local n f; n=$(names "${1:-server}" | awk '{print $1}'); f="$LOGS/$n.log"
  [ -f "$f" ] || { echo "No $n log yet."; return 0; }
  if [ "$2" = "-f" ]; then tail -n 30 -f "$f"; else tail -n "${2:-40}" "$f"; fi
}

copy_url() {
  [ -s "$DIR/.chatgpt-url" ] || { echo "No ChatGPT URL saved yet: run '2 Start ChatGPT Tunnel.command' once."; return 1; }
  pbcopy <"$DIR/.chatgpt-url"
  echo "Copied the ChatGPT connector URL (https://$(host)/mcp?key=...) to the clipboard. It includes the key: keep it private."
}

pause() { echo; read -r -n1 -s -p "Press any key to go back."; }
menu() {
  local k n
  while :; do
    clear; status; echo
    echo "  1  Start both        2  Stop both        3  Restart both"
    echo "  4  Server log        5  Tunnel log       6  Copy ChatGPT URL"
    if login_on; then echo "  7  Don't start at login"; else echo "  7  Start at login"; fi
    echo "  Enter refreshes. q closes this window; the server and tunnel keep running."
    echo; read -r -n1 -p "> " k; echo
    case "$k" in
      1) for n in server tunnel; do start_one "$n"; done; pause ;;
      2) read -r -n1 -p "Stop both? ChatGPT can't reach your Mac until you start them again. [y/N] " k; echo
         if [ "$k" = y ] || [ "$k" = Y ]; then stop_one tunnel; stop_one server; pause; fi ;;
      3) for n in server tunnel; do restart_one "$n"; done; pause ;;
      4) logs server 40; pause ;;
      5) logs tunnel 40; pause ;;
      6) copy_url; pause ;;
      7) if login_on; then login off; else login on; fi; pause ;;
      q|Q) exit 0 ;;
    esac
  done
}

cmd=${1:-status}; shift 2>/dev/null
case "$cmd" in
  status) status ;;
  start) rc=0; for n in $(names "$1"); do start_one "$n" || rc=1; done; exit $rc ;;
  stop) for n in $(names "$1" | awk '{for (i = NF; i > 0; i--) print $i}'); do stop_one "$n"; done ;;
  restart) rc=0; for n in $(names "$1"); do restart_one "$n" || rc=1; done; exit $rc ;;
  logs) logs "$@" ;;
  url) copy_url ;;
  login) login "$1" ;;
  boot) boot ;;
  menu) menu ;;
  *) sed -n '2,10s/^# \{0,1\}//p' "$0"; exit 64 ;;
esac
