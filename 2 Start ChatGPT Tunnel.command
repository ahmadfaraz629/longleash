#!/bin/bash
# Gives the local server a public HTTPS address for ChatGPT.
# With a named Cloudflare tunnel set up (cloudflared.yml in this folder), the address never changes and the
# tunnel reconnects by itself after network outages. Without one, it falls back to a Cloudflare quick tunnel,
# whose random address changes on every start and dies for good after a long outage.
cd "$(dirname "$0")" || exit 1
if ! command -v cloudflared >/dev/null 2>&1; then
  BREW=$(command -v brew || ls /opt/homebrew/bin/brew /usr/local/bin/brew 2>/dev/null | head -1)
  if [ -z "$BREW" ]; then echo "Install Homebrew (https://brew.sh) or cloudflared first."; read -n1; exit 1; fi
  echo "Installing cloudflared..."; "$BREW" install cloudflared || { read -n1; exit 1; }
fi
[ -s .token ] || { echo "Run '1 Setup and Start.command' first."; read -n1; exit 1; }
TOKEN=$(cat .token)

if [ -f cloudflared.yml ]; then
  HOST=$(sed -n 's/^[[:space:]]*-[[:space:]]*hostname:[[:space:]]*//p' cloudflared.yml | head -1 | tr -d '"'"'"' ')
  if [ -z "$HOST" ]; then echo "cloudflared.yml has no hostname."; read -n1; exit 1; fi
  URL="https://$HOST"
  echo
  echo "ChatGPT connector URL (stable; keep it secret, it includes your password):"
  echo
  echo "   $URL/mcp?key=$TOKEN"
  echo
  echo "$URL/mcp?key=$TOKEN" > .chatgpt-url && chmod 600 .chatgpt-url
  echo "Also saved in .chatgpt-url."
  echo
  # runs in the background: closing this window doesn't stop it, and it restarts itself after a crash
  service/control.sh start tunnel
  echo
  echo "The tunnel runs in the background, so you can close this window."
  echo "'3 Server Control.command' shows it, stops it and starts it."
  exit 0
fi

LOG=$(mktemp)
PORT=$(sed -n 's/^[[:space:]]*CSM_PORT=\([0-9]*\).*/\1/p' settings.env 2>/dev/null | tail -1)
cloudflared tunnel --url "http://127.0.0.1:${PORT:-8765}" 2>"$LOG" &
CF=$!
trap 'kill $CF 2>/dev/null' EXIT
for i in $(seq 1 30); do
  URL=$(grep -Eo 'https://[a-z0-9-]+\.trycloudflare\.com' "$LOG" | head -1)
  [ -n "$URL" ] && break; sleep 1
done
if [ -z "$URL" ]; then cat "$LOG"; echo "Tunnel didn't start."; read -n1; exit 1; fi
echo
echo "ChatGPT connector URL (keep it secret, it includes your password):"
echo
echo "   $URL/mcp?key=$TOKEN"
echo
echo "$URL/mcp?key=$TOKEN" > .chatgpt-url && chmod 600 .chatgpt-url
echo "Also saved in .chatgpt-url. Leave this window open; close it to stop the tunnel."
echo "This address changes every time. For one that doesn't, set up a named tunnel (README, 'A stable URL')."
wait $CF
