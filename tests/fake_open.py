#!/usr/bin/env python3
"""Stand-in for macOS `open` + Claude Desktop's claude://resume handler (job tests only)."""
import glob, json, os, re, sys, time
from pathlib import Path
url = sys.argv[1]
cfg, desk, log = Path(os.environ["CLAUDE_CONFIG_DIR"]), Path(os.environ["CSM_DESKTOP_DIR"]), Path(os.environ["CSM_DESKTOP_LOG"])
with open(Path(os.environ["CSM_DATA_DIR"]).parent / "opened.txt", "a") as f:
    f.write(url + "\n")
sid = re.search(r"session=([0-9a-f-]{36})", url).group(1)
now = time.strftime("%Y-%m-%d %H:%M:%S")
busy = False
for r in glob.glob(str(cfg / "sessions" / "*.json")):
    try:
        d = json.load(open(r))
        os.kill(int(d["pid"]), 0)
        busy = busy or (d["sessionId"] == sid and d.get("status") == "busy")
    except Exception:
        pass
if busy:
    log.open("a").write(f"{now} [error] Failed to import CLI session {{ error: 'busy', sessionId: '{sid}', category: 'running' }}\n")
    sys.exit(0)
t = glob.glob(str(cfg / "projects" / "*" / f"{sid}.jsonl"))[0]
title = mode = None
for line in open(t):
    d = json.loads(line)
    if d.get("type") == "custom-title":
        title = d["customTitle"]
    mode = d.get("permissionMode") or mode
# Desktop's rule: the last recorded mode, else Manual; Bypass is never taken over (it becomes Accept edits)
mode = mode or "default"
mode = "acceptEdits" if mode == "bypassPermissions" else mode
out = desk / "claude-code-sessions" / "acct" / "org" / f"local_{sid}.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps({"sessionId": f"local_{sid}", "cliSessionId": sid, "title": title, "cwd": os.getcwd(),
                           "permissionMode": mode}))
log.open("a").write(f"{now} [info] Resume deep link: importing CLI session {sid}\n"
                    f"{now} [info] Imported CLI session {sid} as Desktop session local_{sid}\n")
