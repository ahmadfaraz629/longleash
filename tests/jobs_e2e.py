"""End-to-end tests of the MCP server's write side, using fake_claude.py in place of Claude Code.

Run from the project folder: .venv/bin/python tests/jobs_e2e.py   (deploy.py runs it before every
release). Everything happens in a temporary folder with its own job store, ports and key: the
live server, its data and Claude's real sessions are never touched.
"""
import asyncio
import base64
import hashlib
import hmac
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

TESTS = Path(__file__).resolve().parent
PROJ = TESTS.parent
PY = str(PROJ / ".venv/bin/python") if (PROJ / ".venv/bin/python").exists() else sys.executable


def free_port():
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        return so.getsockname()[1]


TOKEN = "test-" + base64.urlsafe_b64encode(os.urandom(24)).decode().rstrip("=")
PORT = free_port()
HOOK_PORT = free_port()
T = Path(tempfile.mkdtemp(prefix="csm-e2e-")).resolve()
CFG, DESK, WORK, DATA = T / "claude", T / "Claude", T / "work", T / "data"
for d in (CFG / "projects", DESK, WORK / "projA", WORK / "projB", T / "outside", T / "bin"):
    d.mkdir(parents=True, exist_ok=True)
SECRET = "whsec-test-0123456789abcdef"
FAKE = TESTS / "fake_claude.py"
os.chmod(FAKE, 0o755)
results = []


def check(label, ok, detail=""):
    results.append((label, bool(ok)))
    print(("PASS " if ok else "FAIL ") + label + (f"  [{detail}]" if detail else ""), flush=True)


# --- an existing session to send prompts to
ALPHA = "a1a1a1a1-0000-4000-8000-000000000001"
slug = "".join(c if c.isalnum() else "-" for c in str(WORK / "projA"))
(CFG / "projects" / slug).mkdir(parents=True)
alpha = CFG / "projects" / slug / f"{ALPHA}.jsonl"
alpha.write_text("\n".join(json.dumps(e) for e in [
    {"type": "user", "cwd": str(WORK / "projA"), "sessionId": ALPHA, "timestamp": "2026-12-01T10:00:00Z",
     "message": {"role": "user", "content": "set up the project"}},
    {"type": "assistant", "cwd": str(WORK / "projA"), "sessionId": ALPHA, "timestamp": "2026-12-01T10:00:05Z",
     "message": {"role": "assistant", "model": "claude-test-1", "content": [{"type": "text", "text": "ok"}]}},
    {"type": "custom-title", "customTitle": "Demo Session Alpha", "sessionId": ALPHA}]) + "\n")
old = time.time() - 3600
old_t = old
os.utime(alpha, (old, old))

# --- webhook receiver
hooks = []


class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        sig = self.headers.get("X-CSM-Signature", "")
        good = sig == "sha256=" + hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
        d = json.loads(body)
        hooks.append((d["event"], d["job_id"], good, d))
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *a):
        pass


hook_srv = ThreadingHTTPServer(("127.0.0.1", HOOK_PORT), Hook)
threading.Thread(target=hook_srv.serve_forever, daemon=True).start()

env = {k: v for k, v in os.environ.items() if not k.startswith(("CLAUDE_CODE_", "CSM_")) and k != "CLAUDECODE"}
env.update(CSM_TOKEN=TOKEN, CSM_PORT=str(PORT), CLAUDE_CONFIG_DIR=str(CFG), CSM_DESKTOP_DIR=str(DESK),
           CSM_DATA_DIR=str(DATA), CSM_ALLOW_WRITE="1", CSM_ALLOWED_ROOTS=str(WORK), CSM_CLAUDE_BIN=str(FAKE),
           CSM_WEBHOOK_URL=f"http://127.0.0.1:{HOOK_PORT}/hook", CSM_WEBHOOK_SECRET=SECRET, CSM_KEEP_AWAKE="0",
           CSM_MAX_CONCURRENT_JOBS="3", CSM_DESKTOP_LOG=str(T / "desktop-main.log"),
           CSM_OPEN_COMMAND=f"{sys.executable} {TESTS / 'fake_open.py'}",
           CSM_EVENTS_ALLOW_PRIVATE_CALLBACKS="1", CSM_EVENTS_BACKOFF="1,1,2")
server = None


def start_server():
    global server
    log = open(T / "server.log", "ab")
    server = subprocess.Popen([PY, "server.py"], cwd=str(PROJ), env=env, stdout=log, stderr=log)
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", PORT), timeout=0.5).close()
            return
        except OSError:
            time.sleep(0.2)
    raise SystemExit("server did not start")


def stop_server():
    server.send_signal(signal.SIGTERM)
    server.wait(timeout=20)


def dbq(sql, *a):
    con = sqlite3.connect(DATA / "jobs.sqlite3")
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, a).fetchall()
    finally:
        con.close()


class Client:
    def __init__(self, s):
        self.s = s

    async def call(self, _tool, **args):
        t = time.time()
        r = await self.s.call_tool(_tool, args)
        dt = time.time() - t
        txt = "".join(getattr(c, "text", "") for c in r.content)
        if r.isError:
            return None, dt, txt
        sc = r.structuredContent
        data = sc.get("result", sc) if isinstance(sc, dict) else json.loads(txt)
        return data, dt, None

    async def wait(self, job_id, statuses, timeout=40):
        end = time.time() + timeout
        while time.time() < end:
            d, _, err = await self.call("get_job_status", job_id=job_id)
            if d and d["status"] in statuses:
                return d
            await asyncio.sleep(0.5)
        return d


async def with_client(fn):
    async with streamablehttp_client(f"http://127.0.0.1:{PORT}/mcp?key={TOKEN}") as (rd, wr, _):
        async with ClientSession(rd, wr) as s:
            await s.initialize()
            return await fn(Client(s), s)


async def phase1(c: Client, s):
    tools = {t.name: t for t in (await s.list_tools()).tools}
    want = {"send_prompt", "start_session", "get_job_status", "get_job_progress", "get_job_result", "list_jobs",
            "cancel_job", "respond_to_approval", "list_sessions", "read_session", "search_sessions", "session_sources"}
    check("all tools listed (old read tools kept)", want <= set(tools), sorted(set(want) - set(tools)))
    check("old blocking send_instruction removed", "send_instruction" not in tools)
    check("read tools still read-only, job writers not", tools["read_session"].annotations.readOnlyHint
          and not tools["send_prompt"].annotations.readOnlyHint and tools["get_job_status"].annotations.readOnlyHint)
    src, _, _ = await c.call("session_sources")
    rc = src["remote_control"]
    check("session_sources reports remote control", rc["enabled"] and rc["command_line_signed_in"] is True
          and rc["claude_version"] == "9.9.9", json.dumps(rc)[:200])

    # 1. send by display name, returns at once, completes
    d, dt, err = await c.call("send_prompt", session="demo session alpha", prompt="hello there")
    check("send_prompt by name returns a job id at once", d and d["job_id"].startswith("job_") and dt < 3,
          f"{dt:.2f}s {err or d['status']}")
    j1 = d["job_id"]
    st = await c.wait(j1, ("completed", "failed"))
    check("job completes", st["status"] == "completed", st.get("error"))
    r, _, _ = await c.call("get_job_result", job_id=j1)
    check("result has Claude's reply", r["response"] == "Echo: hello there" and r["session_id"] == ALPHA, r.get("response"))
    p, _, _ = await c.call("get_job_progress", job_id=j1)
    kinds = [e["kind"] for e in p["events"]]
    main = [k for k in kinds if k != "notification"]
    check("progress has ordered events", main[0] == "queued" and "started" in main and main[-1] == "completed", kinds)
    p2, _, _ = await c.call("get_job_progress", job_id=j1, since=p["next_since"])
    check("progress since cursor returns only new events", p2["events"] == [] and not p2["more"])
    check("reply written into the same session transcript", "Echo: hello there" in alpha.read_text())

    # 2. duplicates
    d2, _, _ = await c.call("send_prompt", session=ALPHA, prompt="hello there")
    check("retried identical prompt returns the same job", d2["job_id"] == j1 and d2.get("duplicate"))
    k1, _, _ = await c.call("send_prompt", session=ALPHA, prompt="keyed once", request_id="req-123")
    k2, _, _ = await c.call("send_prompt", session=ALPHA, prompt="keyed once (rephrased)", request_id="req-123")
    check("same request_id returns the same job", k1["job_id"] == k2["job_id"] and k2.get("duplicate"))
    await c.wait(k1["job_id"], ("completed",))
    d3, _, _ = await c.call("send_prompt", session=ALPHA, prompt="hello there", allow_repeat=True)
    check("allow_repeat runs it again", d3["job_id"] != j1)
    await c.wait(d3["job_id"], ("completed",))

    # 3. queueing on one session + concurrency across sessions
    qa, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SLEEP:5 first")
    qb, _, _ = await c.call("send_prompt", session=ALPHA, prompt="second after first")
    nb, _, _ = await c.call("start_session", project="projB", prompt="SLEEP:4 new work", name="Beta Work")
    await asyncio.sleep(1.5)
    sb, _, _ = await c.call("get_job_status", job_id=qb["job_id"])
    check("second prompt on a busy session is queued", sb["status"] == "queued" and "earlier job" in (sb.get("waiting_reason") or ""),
          sb.get("waiting_reason"))
    sn, _, _ = await c.call("get_job_status", job_id=nb["job_id"])
    sa, _, _ = await c.call("get_job_status", job_id=qa["job_id"])
    check("jobs on different sessions run at the same time", sa["status"] == "running" and sn["status"] == "running",
          f"{sa['status']} / {sn['status']}")
    check("new session id is known at once", len(nb["session_id"]) == 36 and nb["session_name"] == "Beta Work")
    # follow-up to the new session by its name while its first job still runs
    fu, _, err = await c.call("send_prompt", session="Beta Work", prompt="follow-up for beta")
    check("follow-up to a just-started session queues behind it", fu and fu["status"] == "queued", err)
    for j in (qa, qb, nb, fu):
        await c.wait(j["job_id"], ("completed", "failed"), timeout=30)
    rows = {r["job_id"]: r for r in dbq("SELECT job_id, status, started_at, finished_at, result_session_id FROM jobs")}
    a_, b_ = rows[qa["job_id"]], rows[qb["job_id"]]
    check("same-session jobs ran in order", b_["started_at"] >= a_["finished_at"] and b_["status"] == "completed")
    check("follow-up resumed the new session", rows[fu["job_id"]]["result_session_id"] == nb["session_id"]
          and rows[fu["job_id"]]["status"] == "completed")

    # 3b. cost: Claude reports a running total per session; a job's own share only where it is known
    r1, _, _ = await c.call("get_job_result", job_id=j1)
    check("first job on an existing session: own cost unknown, session total shown",
          r1.get("cost_usd") is None and (r1.get("session_cost_usd") or 0) > 0 and "running total" in (r1.get("cost_note") or ""),
          {k: r1.get(k) for k in ("cost_usd", "session_cost_usd")})
    rk, _, _ = await c.call("get_job_result", job_id=k1["job_id"])
    check("next job on the same session: own cost from the difference",
          rk.get("cost_usd") is not None and abs(rk["cost_usd"] - 0.0012) < 1e-9 and rk["session_cost_usd"] > r1["session_cost_usd"],
          {k: rk.get(k) for k in ("cost_usd", "session_cost_usd")})
    rn, _, _ = await c.call("get_job_result", job_id=nb["job_id"])
    rf, _, _ = await c.call("get_job_result", job_id=fu["job_id"])
    check("new session's cost is its own; follow-up gets the difference",
          abs((rn.get("cost_usd") or 0) - 0.0012) < 1e-9 and "session_cost_usd" not in rn
          and abs((rf.get("cost_usd") or 0) - 0.0012) < 1e-9 and abs((rf.get("session_cost_usd") or 0) - 0.0024) < 1e-9,
          [{k: x.get(k) for k in ("cost_usd", "session_cost_usd")} for x in (rn, rf)])

    # 4. approvals
    ap, _, _ = await c.call("send_prompt", session=ALPHA, prompt="APPROVE:echo approved-run")
    st = await c.wait(ap["job_id"], ("waiting_for_approval",))
    pend = st.get("pending_approvals") or []
    check("approval request surfaces", st["status"] == "waiting_for_approval" and pend and pend[0]["tool"] == "Bash"
          and "echo approved-run" in pend[0]["request"], json.dumps(pend)[:200])
    await asyncio.sleep(1)
    hk = [h for h in hooks if h[1] == ap["job_id"] and h[0] == "waiting_for_approval"]
    check("approval webhook sent and signed", hk and hk[0][2] and hk[0][3]["approval_id"] == pend[0]["approval_id"])
    bad, _, err = await c.call("respond_to_approval", approval_id="apr_doesnotexist", decision="allow")
    check("unknown approval id rejected", bad is None and "No approval" in err)
    ok, _, _ = await c.call("respond_to_approval", approval_id=pend[0]["approval_id"], decision="allow")
    st = await c.wait(ap["job_id"], ("completed", "failed"))
    r, _, _ = await c.call("get_job_result", job_id=ap["job_id"])
    check("allowed action runs, job completes", st["status"] == "completed" and "Done after approval" in r["response"])
    check("files changed are reported", r.get("files_changed") == [str(WORK / "projA" / "notes.txt")], r.get("files_changed"))
    again, _, err = await c.call("respond_to_approval", approval_id=pend[0]["approval_id"], decision="deny")
    check("an approval can't be answered twice", again is None and "already" in err)
    dn, _, _ = await c.call("send_prompt", session=ALPHA, prompt="APPROVE:rm -rf build")
    st = await c.wait(dn["job_id"], ("waiting_for_approval",))
    await c.call("respond_to_approval", approval_id=st["pending_approvals"][0]["approval_id"], decision="deny",
                 note="not now")
    st = await c.wait(dn["job_id"], ("completed", "failed"))
    r, _, _ = await c.call("get_job_result", job_id=dn["job_id"])
    check("denied action is refused with the note", "Denied" in r["response"] and "not now" in r["response"], r["response"])

    # 5. cancel
    cj, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SLEEP:60 long task")
    await c.wait(cj["job_id"], ("running",))
    await asyncio.sleep(1.5)
    cr, _, _ = await c.call("cancel_job", job_id=cj["job_id"])
    st = await c.wait(cj["job_id"], ("cancelled", "failed", "completed"), timeout=30)
    check("running job can be cancelled", st["status"] == "cancelled", st["status"])
    q1, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SLEEP:3 blocker")
    q2, _, _ = await c.call("send_prompt", session=ALPHA, prompt="never runs")
    c2, _, _ = await c.call("cancel_job", job_id=q2["job_id"])
    check("queued job can be cancelled", c2["status"] == "cancelled")
    await c.wait(q1["job_id"], ("completed",))
    x, _, err = await c.call("cancel_job", job_id=q1["job_id"])
    check("finished job can't be cancelled", x is None and "already finished" in err)

    # 6. errors and guards
    fj, _, _ = await c.call("send_prompt", session=ALPHA, prompt="CRASH now")
    st = await c.wait(fj["job_id"], ("failed", "completed"))
    check("crash is reported as failed with Claude's output", st["status"] == "failed" and "crashed on purpose" in st.get("error", ""),
          st.get("error"))
    _, _, err = await c.call("start_session", project=str(T / "outside"), prompt="hi")
    check("folders outside the allowed roots are refused", err and "outside" in err, err)
    _, _, err = await c.call("send_prompt", session="no such session name", prompt="hi")
    check("unknown session name is refused", err and "No session" in err, err)
    _, _, err = await c.call("send_prompt", session=ALPHA, prompt="hi", permission_mode="bypassPermissions")
    check("bypassPermissions is not accepted", err is not None)
    sj, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SECRET please")
    await c.wait(sj["job_id"], ("completed",))
    r, _, _ = await c.call("get_job_result", job_id=sj["job_id"])
    check("secrets in replies are masked", "sk-ant-api03" not in r["response"] and "[redacted" in r["response"], r["response"][-60:])
    lj, _, _ = await c.call("list_jobs", session="beta", limit=10)
    check("list_jobs filters by session name", len(lj) == 2 and all(j["session_name"] == "Beta Work" for j in lj))
    la, _, _ = await c.call("list_jobs", status="cancelled")
    check("list_jobs filters by status", len(la) == 2)

    # 7. a session open elsewhere waits; fork works on a copy
    holder = T / "bin" / "claude"
    holder.write_text("#!/usr/bin/env python3\nimport sys, time\ntime.sleep(float(sys.argv[sys.argv.index('--hold') + 1]))\n")
    holder.chmod(0o755)
    hp = subprocess.Popen([str(holder), "--resume", ALPHA, "--hold", "20"])
    time.sleep(0.5)
    w, _, _ = await c.call("send_prompt", session=ALPHA, prompt="while it is open")
    await asyncio.sleep(1)
    sw, _, _ = await c.call("get_job_status", job_id=w["job_id"])
    check("session open elsewhere: job waits with a reason", sw["status"] == "queued" and "in a terminal" in (sw.get("waiting_reason") or "")
          and (sw.get("session_state") or {}).get("state") == "open_idle",
          sw.get("waiting_reason"))
    # a fork doesn't wait behind the earlier job that is waiting for the session: it never writes to it
    fk, _, _ = await c.call("send_prompt", session=ALPHA, prompt="in a copy please", when_open="fork")
    st = await c.wait(fk["job_id"], ("completed", "failed"), timeout=30)
    check("when_open=fork runs in a copy", st["status"] == "completed" and st.get("ran_in_session") not in (None, ALPHA)
          and "forked" in st, json.dumps({k: st.get(k) for k in ("ran_in_session", "forked")})[:200])
    sw, _, _ = await c.call("get_job_status", job_id=w["job_id"])
    check("...without waiting behind the earlier queued job, which keeps waiting", sw["status"] == "queued", sw["status"])
    w2, _, _ = await c.call("send_prompt", session=ALPHA, prompt="after it closes")
    await asyncio.sleep(4)
    sw2, _, _ = await c.call("get_job_status", job_id=w2["job_id"])
    check("a later job for the session itself still waits its turn", sw2["status"] == "queued"
          and "earlier job" in (sw2.get("waiting_reason") or ""), sw2.get("waiting_reason"))
    hp.wait()
    st = await c.wait(w["job_id"], ("completed", "failed"), timeout=30)
    check("waiting job starts by itself once the session is free", st["status"] == "completed")
    st2 = await c.wait(w2["job_id"], ("completed", "failed"), timeout=30)
    check("...and the next one after it, in order", st2["status"] == "completed"
          and (st2.get("started_at") or "") >= (st.get("finished_at") or "~"),
          (st.get("finished_at"), st2.get("started_at")))

    # 7b. sessions held by Claude Desktop: state, Remote Control, automatic start, no fork
    GAMMA = "c3c3c3c3-0000-4000-8000-000000000003"
    gpath = CFG / "projects" / slug / f"{GAMMA}.jsonl"
    def gline(**e):
        return json.dumps({"cwd": str(WORK / "projA"), "sessionId": GAMMA, "timestamp": "2026-12-01T11:00:00Z", **e})
    gpath.write_text("\n".join([
        gline(type="user", uuid="g1", message={"role": "user", "content": "review the PR"}),
        gline(type="assistant", uuid="g2", parentUuid="g1", message={"role": "assistant", "model": "claude-test-1",
              "stop_reason": "end_turn", "content": [{"type": "text", "text": "Reviewed."}]}),
        gline(type="system", subtype="stop_hook_summary"),
        json.dumps({"type": "custom-title", "customTitle": "Gamma Review", "sessionId": GAMMA})]) + "\n")
    os.utime(gpath, (old, old))
    recdir = DESK / "claude-code-sessions" / "acct" / "org"
    recdir.mkdir(parents=True, exist_ok=True)
    rec = recdir / "local_gamma0000-0000-4000-8000-000000000003.json"
    def write_rec(rc):
        rec.write_text(json.dumps({"sessionId": rec.stem, "cliSessionId": GAMMA, "title": "Gamma Review",
                                   "cwd": str(WORK / "projA"), "remoteControlUserEnabled": rc,
                                   "createdAt": 1764500000000, "lastActivityAt": 1764500000000}))
    write_rec(True)
    dlog = T / "desktop-main.log"
    dlog.write_text(time.strftime("%Y-%m-%d %H:%M:%S") + " [info] [CCD] LocalSessions.setFocusedSession: "
                    "sessionId=local_someone-else\n")
    dbin = T / "Application Support" / "Claude" / "claude-code" / "9.9.9" / "claude"
    dbin.parent.mkdir(parents=True, exist_ok=True)
    dbin.write_text("#!/usr/bin/env python3\nimport sys, time, json, signal\n"
                    "log = sys.argv[sys.argv.index('--log') + 1] if '--log' in sys.argv else None\n"
                    "def note(kind):\n    log and open(log, 'a').write(json.dumps({'type': kind, 'sessionId': 'x'}) + '\\n')\n"
                    "def bye(*_):\n    note('cost-state'); sys.exit(0)\n"
                    "def intr(*_):\n    note('sigint'); sys.exit(0)\n"
                    "signal.signal(signal.SIGTERM, bye)\nsignal.signal(signal.SIGINT, intr)\nnote('last-prompt')\n"
                    "time.sleep(float(sys.argv[sys.argv.index('--hold') + 1]))\n")
    dbin.chmod(0o755)
    await asyncio.sleep(16)   # let the server's session index pick up the new session and its Desktop record
    dp = subprocess.Popen([str(dbin), "--output-format", "stream-json", "--resume", GAMMA, "--hold", "120"])
    time.sleep(0.5)
    g1, _, err = await c.call("send_prompt", session="Gamma Review", prompt="review PR 42 again")
    ss = (g1 or {}).get("session_state") or {}
    check("Desktop-held idle session with Remote Control: queued, state explains it",
          g1 and g1["status"] == "queued" and ss.get("state") == "open_idle" and ss.get("executing") is False
          and ss.get("remote_control_on") is True and ss.get("desktop_releases_it") is False
          and ss.get("selected_in_desktop") is False and ss["blocking_process"]["app"] == "Claude Desktop"
          and "Remote Control" in (ss.get("required_action") or ""), err or json.dumps(ss)[:300])
    check("waiting_reason names Remote Control and what to do",
          "Remote Control" in (g1.get("waiting_reason") or "") and "turn off" in (g1.get("waiting_reason") or "").lower())
    write_rec(False)
    with dlog.open("a") as f:
        f.write(time.strftime("%Y-%m-%d %H:%M:%S") + " [info] [WarmLifecycle:session] Starting idle timeout for "
                f"{rec.stem}: 1800s\n")
    await asyncio.sleep(3.5)
    sg, _, _ = await c.call("get_job_status", job_id=g1["job_id"])
    ss = sg.get("session_state") or {}
    check("Remote Control off: Desktop will release it, with its idle timer",
          sg["status"] == "queued" and ss.get("desktop_releases_it") is True and "runs out at about" in (ss.get("expected_start") or ""),
          json.dumps({k: ss.get(k) for k in ("desktop_releases_it", "expected_start")})[:240])
    pr, _, _ = await c.call("get_job_progress", job_id=g1["job_id"])
    waits = [e["text"] for e in pr["events"] if e["kind"] == "waiting"]
    check("each change of waiting reason is one progress event", len(waits) == 2, len(waits))
    with gpath.open("a") as f:
        f.write(gline(type="assistant", uuid="g3", parentUuid="g2", message={"role": "assistant", "content": [
            {"type": "tool_use", "id": "tu9", "name": "Bash", "input": {"command": "gh pr review 42"}}]}) + "\n")
    os.utime(gpath, (old, old))
    sg, _, _ = await c.call("get_job_status", job_id=g1["job_id"])
    check("pending tool call in an idle Desktop session: waiting_for_input",
          (sg.get("session_state") or {}).get("state") == "waiting_for_input", (sg.get("session_state") or {}).get("state"))
    with gpath.open("a") as f:
        f.write(gline(type="user", uuid="g4", parentUuid="g3", message={"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "tu9", "content": "done"}]}) + "\n")
    sg, _, _ = await c.call("get_job_status", job_id=g1["job_id"])
    gs = sg.get("session_state") or {}
    check("turn under way in Desktop: active, executing", gs.get("state") == "active" and gs.get("executing") is True,
          gs.get("summary"))
    with gpath.open("a") as f:
        f.write(gline(type="assistant", uuid="g5", parentUuid="g4", message={"role": "assistant", "model": "claude-test-1",
              "stop_reason": "end_turn", "content": [{"type": "text", "text": "Posted."}]}) + "\n")
        f.write(gline(type="system", subtype="stop_hook_summary") + "\n")
    os.utime(gpath, (old, old))
    lines_before = len(gpath.read_text().splitlines())
    dp.terminate(); dp.wait()   # what Claude Desktop does when it pauses an idle session
    st = await c.wait(g1["job_id"], ("completed", "failed"), timeout=30)
    check("job starts by itself once Desktop releases the session, in the same session (no fork)",
          st["status"] == "completed" and "ran_in_session" not in st and "forked" not in st
          and len(gpath.read_text().splitlines()) > lines_before, json.dumps({k: st.get(k) for k in ("status", "ran_in_session")}))
    # a running job: the next prompt shows remote_job; Desktop opening the session mid-job is reported
    r1, _, _ = await c.call("send_prompt", session="Gamma Review", prompt="SLEEP:6 long check")
    await c.wait(r1["job_id"], ("running",))
    r2, _, _ = await c.call("send_prompt", session="Gamma Review", prompt="next in line")
    check("second prompt while our job runs: remote_job", (r2.get("session_state") or {}).get("state") == "remote_job",
          (r2.get("session_state") or {}).get("summary"))
    dp2 = subprocess.Popen([str(dbin), "--output-format", "stream-json", "--resume", GAMMA, "--hold", "60"])
    st = await c.wait(r1["job_id"], ("completed", "failed"), timeout=40)
    rr, _, _ = await c.call("get_job_result", job_id=r1["job_id"])
    check("Desktop opening the session mid-job is reported as a warning",
          any("opened in Claude Desktop" in w for w in rr.get("warnings") or []), rr.get("warnings"))
    s2, _, _ = await c.call("get_job_status", job_id=r2["job_id"])
    check("the next prompt then waits for Desktop again", s2["status"] == "queued"
          and (s2.get("session_state") or {}).get("state") == "open_idle", (s2.get("session_state") or {}).get("state"))
    dp2.terminate(); dp2.wait()
    st = await c.wait(r2["job_id"], ("completed", "failed"), timeout=30)
    check("and runs once Desktop lets go", st["status"] == "completed")

    # 7c. Claude writes bookkeeping lines as it starts and as it exits: still idle, and once it exits the job
    #     doesn't wait out the two-minute quiet window
    dp3 = subprocess.Popen([str(dbin), "--resume", GAMMA, "--log", str(gpath), "--hold", "60"])
    time.sleep(0.5)
    w3, _, _ = await c.call("send_prompt", session="Gamma Review", prompt="after a fresh start")
    ss = w3.get("session_state") or {}
    check("holder that just started and wrote bookkeeping: open_idle, not active", ss.get("state") == "open_idle",
          ss.get("summary"))
    await asyncio.sleep(3.5)
    dp3.terminate(); dp3.wait()
    t0 = time.time()
    st = await c.wait(w3["job_id"], ("completed", "failed"), timeout=40)
    check("after the holder exits the job starts at once (no two-minute wait)", st["status"] == "completed"
          and time.time() - t0 < 30, f"{time.time() - t0:.1f}s")
    # 7d. but if a new turn was started (by something the server can't see), it keeps waiting
    dp4 = subprocess.Popen([str(dbin), "--resume", GAMMA, "--log", str(gpath), "--hold", "60"])
    time.sleep(0.5)
    w4, _, _ = await c.call("send_prompt", session="Gamma Review", prompt="after someone typed")
    with gpath.open("a") as f:
        f.write(gline(type="user", uuid="g9", timestamp=__import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                      message={"role": "user", "content": "typed by hand"}) + "\n")
    await asyncio.sleep(3.5)
    dp4.terminate(); dp4.wait()
    await asyncio.sleep(7)
    s4, _, _ = await c.call("get_job_status", job_id=w4["job_id"])
    check("holder gone but a new turn was started: still waits", s4["status"] == "queued"
          and (s4.get("session_state") or {}).get("state") == "active", (s4.get("session_state") or {}).get("summary"))
    os.utime(gpath, (old, old))
    st = await c.wait(w4["job_id"], ("completed", "failed"), timeout=30)
    check("and runs once the session has been quiet", st["status"] == "completed")
    return {}


def run_cli(args, answer=None):
    """jobs.py on the command line; with answer, through a terminal (pty) that types it at the prompt."""
    py = PY
    if answer is None:
        r = subprocess.run([py, "jobs.py", *args], cwd=str(PROJ), env=env, capture_output=True, text=True,
                           input="ALLOW\nBYPASS\n", timeout=30)
        return r.returncode, r.stdout + r.stderr
    import pty
    pid, fd = pty.fork()
    if pid == 0:
        os.chdir(str(PROJ))
        os.execve(py, [py, "jobs.py", *args], env)
    out, sent = b"", False
    while True:
        try:
            chunk = os.read(fd, 1024)
        except OSError:
            break
        if not chunk:
            break
        out += chunk
        if not sent and b"to confirm" in out:
            os.write(fd, (answer + "\n").encode())
            sent = True
    _, st = os.waitpid(pid, 0)
    return os.waitstatus_to_exitcode(st), out.decode(errors="replace")


async def desktop_state(c, job_id, want=("opened", "failed", "unconfirmed", "skipped", "off", "not_needed"), timeout=25):
    end = time.time() + timeout
    st = None
    while time.time() < end:
        st, _, _ = await c.call("get_job_status", job_id=job_id)
        if (st.get("claude_desktop") or {}).get("state") in want:
            break
        await asyncio.sleep(0.7)
    return st


def opened_links():
    f = T / "opened.txt"
    return f.read_text().splitlines() if f.exists() else []


def desk_title(sid):
    f = DESK / "claude-code-sessions" / "acct" / "org" / f"local_{sid}.json"
    return json.loads(f.read_text()).get("title") if f.exists() else None


async def phase_desktop(c: Client, s):
    # 8. a copy made for a held session gets a name and is added to Claude Desktop when the job ends
    holder = T / "bin" / "claude"
    hp = subprocess.Popen([str(holder), "--resume", ALPHA, "--hold", "40"])
    time.sleep(0.5)
    f1, _, err = await c.call("send_prompt", session=ALPHA, when_open="fork",
                              prompt="Please review https://github.com/o/r/pull/77 the usual way")
    st = await c.wait(f1["job_id"], ("completed", "failed"), timeout=30)
    fork_id = st.get("ran_in_session")
    st = await desktop_state(c, f1["job_id"])
    cd = st.get("claude_desktop") or {}
    check("fork gets a name from the original and the prompt", cd.get("name") == "Demo Session Alpha — PR 77", cd)
    check("fork is added to Claude Desktop when the job ends", cd.get("state") == "opened"
          and desk_title(fork_id) == "Demo Session Alpha — PR 77" and f"claude://resume?session={fork_id}" in opened_links()
          and cd.get("open_link") == f"claude://resume?session={fork_id}", json.dumps(cd)[:300])
    fargs = [json.loads(l) for l in (CFG / "fake-args" / f"{fork_id}.json").read_text().splitlines()] if fork_id else []
    check("the copy is named on the command line (--name), the original isn't renamed",
          fargs and "--name" in fargs[0] and fargs[0][fargs[0].index("--name") + 1] == "Demo Session Alpha — PR 77"
          and "PR 77" not in alpha.read_text())
    check("original session untouched by the copy", "pull/77" not in alpha.read_text())
    r, _, _ = await c.call("get_job_result", job_id=f1["job_id"])
    check("get_job_result reports Claude Desktop too", (r.get("claude_desktop") or {}).get("state") == "opened")
    n_links = len(opened_links())
    f2, _, _ = await c.call("send_prompt", session=ALPHA, when_open="fork", prompt="quiet copy", open_in_desktop=False,
                            name="My own name")
    st = await c.wait(f2["job_id"], ("completed", "failed"), timeout=30)
    quiet_fork = st.get("ran_in_session")
    await asyncio.sleep(4)
    st, _, _ = await c.call("get_job_status", job_id=f2["job_id"])
    check("open_in_desktop=false leaves the copy out of Desktop", (st.get("claude_desktop") or {}).get("state") == "off"
          and len(opened_links()) == n_links and desk_title(quiet_fork) is None, st.get("claude_desktop"))
    _, _, err = await c.call("open_in_desktop", session=ALPHA)
    check("open_in_desktop refuses a session another process has open", err and "has that session open" in err, err)
    od, _, err = await c.call("open_in_desktop", session=quiet_fork, name="Renamed copy")
    check("open_in_desktop adds a free session, with a new name", od and od.get("state") == "opened"
          and desk_title(quiet_fork) == "Renamed copy", err or od)
    check("open_in_desktop says which mode Desktop uses there", (od or {}).get("permission_mode_in_desktop") == "default"
          and "Claude Desktop uses Manual mode for it" in ((od or {}).get("note") or ""), (od or {}).get("note"))
    hp.terminate(); hp.wait()
    ns, _, _ = await c.call("start_session", project=str(WORK / "projB"), prompt="new work", name="Fresh Named Session")
    st = await c.wait(ns["job_id"], ("completed", "failed"), timeout=30)
    st = await desktop_state(c, ns["job_id"])
    check("a new session is added to Desktop under its name", (st.get("claude_desktop") or {}).get("state") == "opened"
          and desk_title(ns["session_id"]) == "Fresh Named Session", st.get("claude_desktop"))
    cd = st.get("claude_desktop") or {}
    check("the Desktop note: same mode there (Manual)", "same permission mode, Manual" in (cd.get("note") or "")
          and cd.get("permission_mode_in_desktop") == "default", cd.get("note"))
    pl, _, _ = await c.call("send_prompt", session=ALPHA, prompt="plain prompt, no copy")
    st = await c.wait(pl["job_id"], ("completed", "failed"), timeout=30)
    st = await desktop_state(c, pl["job_id"], timeout=8)
    check("a prompt that ran in the session itself opens nothing", (st.get("claude_desktop") or {}).get("state")
          in ("not_needed", None) and len(opened_links()) == n_links + 2, st.get("claude_desktop"))
    sw, _, _ = await c.call("get_job_status", job_id=pl["job_id"])
    # the mode Desktop uses when you continue there: a slash-command prompt records none, so Desktop uses Manual
    sl, _, err = await c.call("start_session", project=str(WORK / "projB"), prompt="/review-code 12",
                              permission_mode="acceptEdits", name="Slash Mode Session")
    await c.wait(sl["job_id"], ("completed", "failed"), timeout=30)
    cd = (await desktop_state(c, sl["job_id"])).get("claude_desktop") or {}
    note = cd.get("note") or ""
    check("slash-command prompt: the note says it ran in Accept edits, Desktop uses Manual, and why",
          cd.get("permission_mode_in_desktop") == "default" and "ran in Accept edits mode" in note
          and "uses Manual" in note and "slash command" in note and "switch it in Desktop" in note, err or note)
    pe, _, err = await c.call("start_session", project=str(WORK / "projB"), prompt="make the edits",
                              permission_mode="acceptEdits", name="Plain Mode Session")
    await c.wait(pe["job_id"], ("completed", "failed"), timeout=30)
    cd = (await desktop_state(c, pe["job_id"])).get("claude_desktop") or {}
    check("plain prompt: Desktop keeps Accept edits, and the note says so", cd.get("permission_mode_in_desktop") == "acceptEdits"
          and "same permission mode, Accept edits" in (cd.get("note") or ""), err or cd.get("note"))
    pr, _, _ = await c.call("get_job_progress", job_id=pe["job_id"])
    check("the note is in the job's progress too", any(e["kind"] == "desktop" and "Accept edits" in e["text"]
                                                      for e in pr["events"]), [e["text"] for e in pr["events"]][-2:])

    # 8b. Claude Code's own registry: busy / waiting / idle, and Desktop processes with no id in their arguments
    DELTA = "d4d4d4d4-0000-4000-8000-000000000004"
    dpath = CFG / "projects" / slug / f"{DELTA}.jsonl"
    dpath.write_text(json.dumps({"type": "user", "cwd": str(WORK / "projA"), "sessionId": DELTA, "uuid": "d1",
                                 "timestamp": "2026-12-01T12:00:00Z", "message": {"role": "user", "content": "delta"}}) + "\n"
                     + json.dumps({"type": "assistant", "cwd": str(WORK / "projA"), "sessionId": DELTA, "uuid": "d2",
                                   "parentUuid": "d1", "timestamp": "2026-12-01T12:00:05Z", "message": {"role": "assistant",
                                   "model": "claude-test-1", "stop_reason": "end_turn", "content": [{"type": "text", "text": "ok"}]}}) + "\n"
                     + json.dumps({"type": "custom-title", "customTitle": "Delta Work", "sessionId": DELTA}) + "\n")
    os.utime(dpath, (old_t, old_t))
    dbin = T / "Application Support" / "Claude" / "claude-code" / "9.9.9" / "claude"
    dlog_path = T / "delta-proc.log"
    dp = subprocess.Popen([str(dbin), "--output-format", "stream-json", "--hold", "90",   # no session id in its arguments
                           "--log", str(dlog_path)])
    regf = CFG / "sessions" / f"{dp.pid}.json"
    def reg(status, waiting=None, bridge=False):
        regf.write_text(json.dumps({"pid": dp.pid, "sessionId": DELTA, "cwd": str(WORK / "projA"), "entrypoint": "claude-desktop",
                                    "startedAt": int(time.time() * 1000), "status": status, "kind": "interactive",
                                    **({"waitingFor": waiting} if waiting else {}),
                                    **({"bridgeSessionId": "session_bridge_test"} if bridge else {})}))
    reg("busy")
    await asyncio.sleep(16)   # session index picks up Delta
    dj, _, err = await c.call("send_prompt", session="Delta Work", prompt="delta job")
    ss = (dj or {}).get("session_state") or {}
    check("registry: Desktop process without an id in its arguments is found; busy -> active",
          ss.get("state") == "active" and ss["blocking_process"].get("claude_status") == "busy"
          and ss["blocking_process"]["app"] == "Claude Desktop", err or ss)
    reg("waiting", "permission prompt")
    st, _, _ = await c.call("get_job_status", job_id=dj["job_id"])
    ss = st.get("session_state") or {}
    check("registry: waiting -> waiting_for_input with what it waits for", ss.get("state") == "waiting_for_input"
          and "permission prompt" in (ss.get("summary") or ""), ss.get("summary"))
    reg("idle")
    st, _, _ = await c.call("get_job_status", job_id=dj["job_id"])
    ss = st.get("session_state") or {}
    check("registry: idle -> open_idle", ss.get("state") == "open_idle")
    check("registry: idle, Remote Control off -> Desktop releases it; the advice reads properly",
          ss.get("desktop_releases_it") is True and not ss.get("remote_control_on")
          and ss.get("required_action") == ("Nothing is required. To start it now, call release_session for this "
                                            "session. Or quit Claude Desktop."), ss.get("required_action"))
    # Remote Control that Desktop turned on by itself ("on by default"): no switch saved, only the live link
    reg("idle", bridge=True)
    st, _, _ = await c.call("get_job_status", job_id=dj["job_id"])
    ss = st.get("session_state") or {}
    check("registry: Remote Control link on the process, nothing saved -> on, never released; release_session offered",
          ss.get("state") == "open_idle" and ss.get("remote_control_on") is True and ss.get("desktop_releases_it") is False
          and "Remote Control" in (ss.get("required_action") or "")
          and "release_session" in (ss.get("required_action") or ""), json.dumps(ss)[:300])
    reg("busy", bridge=True)
    st, _, _ = await c.call("get_job_status", job_id=dj["job_id"])
    ss = st.get("session_state") or {}
    check("registry: busy with a Remote Control link -> note says it won't be released",
          ss.get("state") == "active" and "Remote Control" in (ss.get("note") or ""), ss.get("note"))
    # 8c. release_session: stop Desktop's idle process (SIGINT, a clean stop) so the waiting job starts now
    _, _, err = await c.call("release_session", session="Delta Work")   # still busy, with a Remote Control link
    check("release refused while Claude is working", err and "working" in err and dp.poll() is None, err)
    reg("waiting", "permission prompt")
    _, _, err = await c.call("release_session", session="Delta Work")
    check("release refused while Claude waits for the user", err and "waiting for you" in err and dp.poll() is None, err)
    reg("idle", bridge=True)
    rl, _, err = await c.call("release_session", session="Delta Work")
    try:
        dp.wait(timeout=5)
    except subprocess.TimeoutExpired:
        dp.kill()
    sig = [json.loads(l)["type"] for l in dlog_path.read_text().splitlines()] if dlog_path.exists() else []
    rl = rl or {}
    check("release stops Desktop's idle process with SIGINT; the note says the job starts and the link ended",
          rl.get("released") is True and "sigint" in sig and "cost-state" not in sig
          and dj["job_id"] in (rl.get("jobs_waiting") or []) and rl.get("remote_control_was_on") is True
          and "starts within a few seconds" in (rl.get("note") or "")
          and "Remote Control link ended" in (rl.get("note") or ""), err or rl)
    regf.unlink(missing_ok=True)
    st = await c.wait(dj["job_id"], ("completed", "failed"), timeout=30)
    check("and the waiting job runs once that process is gone", st["status"] == "completed")
    rl, _, err = await c.call("release_session", session="Delta Work")
    check("nothing holds it -> nothing to release", (rl or {}).get("released") is False
          and rl.get("state") == "closed", err or rl)
    yp = subprocess.Popen([str(dbin), "--output-format", "stream-json", "--hold", "60"])
    yreg = CFG / "sessions" / f"{yp.pid}.json"
    def yentry(entrypoint):
        yreg.write_text(json.dumps({"pid": yp.pid, "sessionId": DELTA, "cwd": str(WORK / "projA"),
                                    "entrypoint": entrypoint, "startedAt": int(time.time() * 1000),
                                    "status": "idle", "kind": "interactive"}))
    yentry("claude-desktop")
    _, _, err = await c.call("release_session", session="Delta Work")
    check("release refused for a process Desktop has only just started", err and "moments ago" in err
          and yp.poll() is None, err)
    yentry("cli")
    _, _, err = await c.call("release_session", session="Delta Work")
    check("release refused for a terminal's process", err and "only Claude Desktop's" in err and yp.poll() is None, err)
    yp.terminate(); yp.wait(); yreg.unlink(missing_ok=True)
    outcomes = [json.loads(r["detail"]).get("outcome")
                for r in dbq("SELECT detail FROM audit WHERE action='release_session' AND session_id=? ORDER BY at", DELTA)]
    check("every release request is in the audit log", outcomes == ["refused", "refused", "released",
                                                                   "nothing_to_release", "refused", "refused"], outcomes)

    # 8d. when_open=release: the job frees Claude Desktop's idle process itself, with release_session's checks
    alog = T / "auto-proc.log"
    ap = subprocess.Popen([str(dbin), "--output-format", "stream-json", "--hold", "120", "--log", str(alog)])
    ap_start = time.time()
    areg = CFG / "sessions" / f"{ap.pid}.json"
    def aentry(status, waiting=None, bridge=False):
        areg.write_text(json.dumps({"pid": ap.pid, "sessionId": DELTA, "cwd": str(WORK / "projA"), "entrypoint": "claude-desktop",
                                    "startedAt": int(ap_start * 1000), "status": status, "kind": "interactive",
                                    **({"waitingFor": waiting} if waiting else {}),
                                    **({"bridgeSessionId": "session_bridge_test"} if bridge else {})}))
    aentry("busy")
    aj, _, err = await c.call("send_prompt", session="Delta Work", prompt="auto release job", when_open="release")
    await asyncio.sleep(4)
    st, _, _ = await c.call("get_job_status", job_id=aj["job_id"]) if aj else ({}, None, None)
    check("when_open=release: not released while Claude is working", st.get("status") == "queued" and ap.poll() is None
          and st.get("when_open") == "release"
          and "released automatically once Claude is idle" in (st.get("waiting_reason") or ""), err or st.get("waiting_reason"))
    aentry("waiting", "permission prompt")
    await asyncio.sleep(4)
    st, _, _ = await c.call("get_job_status", job_id=aj["job_id"])
    check("when_open=release: not released while Claude waits for the user", st.get("status") == "queued"
          and ap.poll() is None and "Answer it" in (st.get("waiting_reason") or ""), st.get("waiting_reason"))
    aentry("idle", bridge=True)
    await asyncio.sleep(max(0.0, ap_start + 11 - time.time()) + 4)   # past the 10-second minimum age
    st, _, _ = await c.call("get_job_status", job_id=aj["job_id"])
    check("when_open=release: a chat with Remote Control on isn't released automatically", st.get("status") == "queued"
          and ap.poll() is None and "Remote Control is on" in (st.get("waiting_reason") or "")
          and "isn't released automatically" in (st.get("waiting_reason") or ""), st.get("waiting_reason"))
    aentry("idle")
    st = await c.wait(aj["job_id"], ("completed", "failed"), timeout=40)
    try:
        ap.wait(timeout=5)
    except subprocess.TimeoutExpired:
        ap.kill()
    asig = [json.loads(l)["type"] for l in alog.read_text().splitlines()] if alog.exists() else []
    check("when_open=release: idle in Desktop -> released with SIGINT, and the job runs in the session itself",
          st.get("status") == "completed" and "sigint" in asig and "cost-state" not in asig
          and not st.get("forked") and not st.get("ran_in_session"), (st.get("status"), asig, st.get("forked")))
    pr, _, _ = await c.call("get_job_progress", job_id=aj["job_id"])
    check("the job's progress says it released the session, and warns not to open the chat meanwhile",
          any(e["kind"] == "released" and "Don't open the chat" in e["text"] for e in pr["events"]),
          [e["kind"] for e in pr["events"]])
    au = [json.loads(r["detail"]) for r in dbq("SELECT detail FROM audit WHERE action='release_session' AND job_id=?",
                                                aj["job_id"])]
    check("the automatic release is in the audit log, with the job", [(a.get("outcome"), a.get("by")) for a in au]
          == [("released", "auto")], au)
    areg.unlink(missing_ok=True)
    probe = ("import sys, json; sys.path.insert(0, sys.argv[1]); import jobs\n"
             "f = jobs._auto_release_refusal\n"
             "print(json.dumps([f({'selected_in_desktop': True, 'last_written_seconds_ago': 60}),"
             " f({'selected_in_desktop': True, 'last_written_seconds_ago': 400}),"
             " f({'selected_in_desktop': False, 'last_written_seconds_ago': 5}),"
             " f({'remote_control_on': True})]))")
    pr_ = subprocess.run([PY, "-c", probe, str(PROJ)], env=env, capture_output=True, text=True, timeout=30)
    try:
        g1, g2, g3, g4 = json.loads(pr_.stdout.strip().splitlines()[-1])
    except (ValueError, IndexError):
        g1 = g2 = g3 = g4 = "error: " + pr_.stderr[-200:]
    check("when_open=release skips the chat selected in Desktop until it has been quiet 5 minutes",
          g1 and "selected in Claude Desktop" in g1 and g2 is None and g3 is None and g4 and "Remote Control" in g4,
          (g1, g2, g3, g4))

    # 9. folders approved on this Mac (jobs.py grant), bypassPermissions only there, audited
    (T / "outside").mkdir(exist_ok=True)
    _, _, err = await c.call("send_prompt", session=ALPHA, prompt="bypass me", permission_mode="bypassPermissions")
    check("bypassPermissions refused without an approval", err and "approved" in err, err)
    code, out = run_cli(["grant", str(WORK / "projA"), "--bypass-permissions"])
    check("grant refuses without a terminal to confirm in", code == 1 and "yourself in Terminal" in out, out[-120:])
    code, out = run_cli(["grant", str(Path.home())], answer="ALLOW")
    check("grant refuses the home folder", code == 1 and "home folder" in out, out[-120:])
    code, out = run_cli(["grant", str(PROJ.parent)], answer="ALLOW")
    check("grant refuses a folder containing the server's folder", code == 1 and "contains this server" in out, out[-120:])
    code, out = run_cli(["grant", str(PROJ), "--bypass-permissions"], answer="BYPASS")
    check("grant refuses bypass in the server's own folder", code == 1 and "own folder" in out, out[-120:])
    code, out = run_cli(["grant", str(WORK / "projA"), "--bypass-permissions"], answer="nope")
    check("grant changes nothing without the confirmation word", code == 1 and "Nothing changed" in out
          and not (DATA / "grants.json").exists(), out[-80:])
    code, out = run_cli(["grant", str(WORK / "projA"), "--bypass-permissions"], answer="BYPASS")
    gf = DATA / "grants.json"
    check("grant with confirmation writes a private approvals file", code == 0 and gf.exists()
          and gf.stat().st_mode & 0o077 == 0, out[-120:])
    bj, _, err = await c.call("send_prompt", session=ALPHA, prompt="bypass me now", permission_mode="bypassPermissions")
    st = await c.wait(bj["job_id"], ("completed", "failed"), timeout=30) if bj else {}
    aargs = [json.loads(l) for l in (CFG / "fake-args" / f"{ALPHA}.json").read_text().splitlines()]
    last = aargs[-1]
    check("bypassPermissions runs in an approved folder", st.get("status") == "completed"
          and last[last.index("--permission-mode") + 1] == "bypassPermissions", err or st.get("status"))
    acts = [r["action"] for r in dbq("SELECT action FROM audit WHERE job_id=? OR action='grant'", bj["job_id"])]
    check("bypass use is in the audit log", {"grant", "bypass_permissions_requested", "bypass_permissions_used"} <= set(acts), acts)
    pr, _, _ = await c.call("get_job_progress", job_id=bj["job_id"])
    check("bypass is shown in the job's progress", any(e["kind"] == "bypass" for e in pr["events"]))
    bn, _, err = await c.call("start_session", project=str(WORK / "projA"), prompt="bypass in a new session",
                              permission_mode="bypassPermissions", name="Bypass Mode Session")
    await c.wait(bn["job_id"], ("completed", "failed"), timeout=30)
    cd = (await desktop_state(c, bn["job_id"])).get("claude_desktop") or {}
    note = cd.get("note") or ""
    check("Bypass job: Desktop uses Accept edits, and the note says Desktop never takes Bypass over",
          cd.get("permission_mode_in_desktop") == "acceptEdits" and "ran in Bypass permissions mode" in note
          and "uses Accept edits" in note and "never takes Bypass" in note, err or note)
    settings = json.loads(last[last.index("--settings") + 1])
    deny = settings["permissions"]["deny"]
    check("every job runs with the server's key, settings and job store protected",
          f"Read(/{PROJ / '.token'})" in deny and f"Edit(/{PROJ / 'settings.env'})" in deny and f"Read(/{DATA}/**)" in deny, deny[:3])
    _, _, err = await c.call("start_session", project=str(T / "outside"), prompt="hi")
    check("unapproved folder still refused", err and "outside" in err)
    code, out = run_cli(["grant", str(T / "outside")], answer="ALLOW")
    os_, _, err = await c.call("start_session", project=str(T / "outside"), prompt="hi there")
    st = await c.wait(os_["job_id"], ("completed", "failed"), timeout=30) if os_ else {}
    check("an approved folder can be used", code == 0 and st.get("status") == "completed", err or out[-100:])
    _, _, err = await c.call("start_session", project=str(T / "outside"), prompt="bypass there", permission_mode="bypassPermissions")
    check("approval without --bypass-permissions doesn't allow bypass", err and "approved" in err, err)
    code, out = run_cli(["revoke", str(T / "outside")])
    _, _, err = await c.call("start_session", project=str(T / "outside"), prompt="hi again")
    check("revoke takes effect at once", code == 0 and err and "outside" in err, err)
    info, _, _ = await c.call("session_sources")
    rc = info.get("remote_control") or {}
    check("session_sources lists approved folders and bypass", any(g["folder"] == str((WORK / "projA").resolve())
          and g["bypass_permissions_allowed"] for g in rc.get("approved_folders") or []), rc.get("approved_folders"))
    return {}


async def phase_restart_start(c: Client, s):
    d, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SLEEP:10 survives restart")
    await c.wait(d["job_id"], ("running",))
    return d["job_id"]


async def phase_restart_check(c: Client, s, job_id):
    st, _, _ = await c.call("get_job_status", job_id=job_id)
    alive_after_restart = st["status"] == "running"
    st = await c.wait(job_id, ("completed", "failed", "interrupted"), timeout=30)
    check("job keeps running through a server restart and completes", alive_after_restart and st["status"] == "completed",
          st["status"])
    d, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SLEEP:30 runner will be killed")
    await c.wait(d["job_id"], ("running",))
    await asyncio.sleep(1)
    row = dbq("SELECT runner_pid, claude_pid FROM jobs WHERE job_id=?", d["job_id"])[0]
    os.kill(row["runner_pid"], signal.SIGKILL)
    st = await c.wait(d["job_id"], ("interrupted",), timeout=20)
    check("killed runner is detected as interrupted", st["status"] == "interrupted", st["status"])
    await asyncio.sleep(1.5)
    try:
        os.kill(row["claude_pid"], 0)
        orphan_alive = True
    except OSError:
        orphan_alive = False
    check("orphaned Claude process is stopped, not left running", not orphan_alive)
    hk = [h for h in hooks if h[1] == d["job_id"] and h[0] == "interrupted"]
    check("interrupted webhook sent", bool(hk))
    n_before = len(dbq("SELECT * FROM jobs WHERE prompt LIKE '%runner will be killed%'"))
    check("interrupted job is not re-run automatically", n_before == 1 and
          dbq("SELECT status FROM jobs WHERE job_id=?", d["job_id"])[0]["status"] == "interrupted")
    done = {h[0] for h in hooks}
    check("completed and failed webhooks sent", {"completed", "failed"} <= done, sorted(done))
    audit = [r["action"] for r in dbq("SELECT action FROM audit")]
    check("audit log records submissions, approvals, cancels, finishes",
          {"submit", "approval_allowed", "approval_denied", "cancel", "finish", "interrupted", "duplicate_returned"} <= set(audit))
    check("audit file written", (DATA / "audit.log").exists() and (DATA / "audit.log").stat().st_mode & 0o077 == 0)


# ------------------------------------------------------------------ helpers for the newer phases

def rpc(method, params=None, key=None, port=None, raw_id=1):
    """A raw JSON-RPC call to the MCP endpoint (the MCP client library doesn't know events/*)."""
    body = {"jsonrpc": "2.0", "id": raw_id, "method": method}
    if params is not None:
        body["params"] = params
    req = urllib.request.Request(f"http://127.0.0.1:{port or PORT}/mcp?key={key or TOKEN}",
                                 data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", "MCP-Protocol-Version": "2025-06-18",
                                          "Accept": "application/json, text/event-stream"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            code, raw = r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, None
    if not raw.strip():
        return code, None
    if raw.lstrip().startswith("{"):
        return code, json.loads(raw)
    datas = [ln[5:].strip() for ln in raw.splitlines() if ln.startswith("data:")]
    return code, json.loads(datas[-1]) if datas else None


RECV = {"got": [], "fail_once": set(), "secrets": []}


class Receiver(BaseHTTPRequestHandler):
    """ChatGPT's side of MCP Events webhooks: checks Standard Webhooks signatures, answers challenges."""

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        mid, ts = self.headers.get("webhook-id", ""), self.headers.get("webhook-timestamp", "")
        sigs = self.headers.get("webhook-signature", "").split()
        valid = []
        for sec in RECV["secrets"]:
            key = base64.b64decode(sec[6:])
            want = "v1," + base64.b64encode(hmac.new(key, f"{mid}.{ts}.".encode() + body, hashlib.sha256).digest()).decode()
            valid.append(any(hmac.compare_digest(want, s_) for s_ in sigs))
        d = json.loads(body)
        RECV["got"].append({"path": self.path, "id": mid, "sub": self.headers.get("X-MCP-Subscription-Id"),
                            "valid": valid, "nsigs": len(sigs), "body": d, "ts": ts})
        if d.get("type") == "verification":
            reply = {"challenge": d["challenge"] if self.path != "/badchallenge" else "nope"}
            out = json.dumps(reply).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(out)
            return
        if self.path == "/gone":
            self.send_response(410)
            self.end_headers()
            return
        if self.path == "/flaky" and d["eventId"] not in RECV["fail_once"]:
            RECV["fail_once"].add(d["eventId"])
            self.send_response(500)
            self.end_headers()
            return
        self.send_response(200)
        self.end_headers()

    def log_message(self, *a):
        pass


RECV_PORT = free_port()
recv_srv = ThreadingHTTPServer(("127.0.0.1", RECV_PORT), Receiver)
threading.Thread(target=recv_srv.serve_forever, daemon=True).start()
RB = f"http://127.0.0.1:{RECV_PORT}"


def new_secret():
    return "whsec_" + base64.b64encode(os.urandom(32)).decode()


def subscribe(name, arguments, path, secret, ttl=None, port=None, key=None):
    params = {"name": name, "arguments": arguments, "cursor": None,
              "delivery": {"mode": "webhook", "url": RB + path, "secret": secret}}
    if ttl != "omit" and ttl is not None:
        params["ttlMs"] = ttl
    return rpc("events/subscribe", params, port=port, key=key)[1]


async def got_event(name, job_id=None, path="/good", timeout=20, pred=None):
    end = time.time() + timeout
    while time.time() < end:
        for g in RECV["got"]:
            b = g["body"]
            if g["path"] == path and b.get("name") == name and (job_id is None or b["data"]["job_id"] == job_id) \
                    and (pred is None or pred(g)):
                return g
        await asyncio.sleep(0.3)
    return None


async def msg_wait(c, mid, states, timeout=25):
    end, m = time.time() + timeout, None
    while time.time() < end:
        m, _, _ = await c.call("get_message_status", message_id=mid)
        if m and m["state"] in states:
            return m
        await asyncio.sleep(0.3)
    return m or {}


def claude_runs(sid):
    f = CFG / "fake-args" / f"{sid}.json"
    return len(f.read_text().splitlines()) if f.exists() else 0


# ------------------------------------------------------------------ mid-run messages (send_now / interrupt)

async def phase_steer(c: Client, s):
    n_jobs = len(dbq("SELECT job_id FROM jobs"))
    runs = claude_runs(ALPHA)
    j, _, err = await c.call("send_prompt", session=ALPHA, prompt="STEPS:6 implement the ticket")
    check("queue (default) returns a message id for the prompt", j and str(j.get("message_id", "")).startswith("msg_")
          and j.get("delivery_mode") == "queue", err or j)
    await c.wait(j["job_id"], ("running",))
    await asyncio.sleep(1.5)
    m, _, err = await c.call("send_prompt", session=ALPHA, delivery_mode="send_now",
                             prompt="WORD:PINEAPPLE make sure you do not modify the existing API contract")
    check("send_now is accepted for the job running in the session", m and m["message_id"].startswith("msg_")
          and m["target_job"] == j["job_id"] and m["target_session"] == ALPHA
          and m["state"] in ("accepted", "sent", "delivered", "acknowledged"), err or m)
    d = await msg_wait(c, m["message_id"], ("acknowledged",))
    check("send_now reaches Claude during its turn, and Claude responds to it", d.get("state") == "acknowledged"
          and "during Claude's current turn" in d.get("delivered_how", "") and "PINEAPPLE" in d.get("claude_replied", ""), d)
    st = await c.wait(j["job_id"], ("completed", "failed"), timeout=30)
    r, _, _ = await c.call("get_job_result", job_id=j["job_id"])
    check("Claude takes it into the same task: one run, one result", st["status"] == "completed"
          and "[PINEAPPLE]" in (r or {}).get("response", ""), (r or {}).get("response"))
    check("no new job, no copy, no restart for send_now", len(dbq("SELECT job_id FROM jobs")) == n_jobs + 1
          and claude_runs(ALPHA) == runs + 1 and not st.get("ran_in_session") and not st.get("forked"),
          (claude_runs(ALPHA) - runs, st.get("ran_in_session")))
    mu = dbq("SELECT uuid FROM job_messages WHERE message_id=?", m["message_id"])[0]["uuid"]
    check("the message is in the session's own transcript (one copy)", alpha.read_text().count(mu) == 1)
    js, _, _ = await c.call("get_job_status", job_id=j["job_id"])
    ms = js.get("messages") or []
    check("job status lists its messages and their states", [x["delivery_mode"] for x in ms] == ["queue", "send_now"]
          and ms[0]["state"] == "acknowledged" and "first prompt" in ms[0].get("delivered_how", "")
          and ms[1]["state"] == "acknowledged", ms)
    pr, _, _ = await c.call("get_job_progress", job_id=j["job_id"])
    kinds = [e["kind"] for e in pr["events"]]
    check("progress shows the message accepted and delivered", "message" in kinds and "message_delivered" in kinds, kinds)
    acts = {r_["action"] for r_ in dbq("SELECT action FROM audit WHERE job_id=?", j["job_id"])}
    check("audit records message accepted and delivered", {"message_accepted", "message_delivered"} <= acts, acts)

    # by job_id; order is kept; a retry of the same message isn't delivered twice
    j2, _, _ = await c.call("send_prompt", session=ALPHA, prompt="STEPS:8 second task")
    await c.wait(j2["job_id"], ("running",))
    m1, _, e1 = await c.call("send_prompt", job_id=j2["job_id"], delivery_mode="send_now", prompt="WORD:ONE first note")
    m2, _, e2 = await c.call("send_prompt", job_id=j2["job_id"], delivery_mode="send_now", prompt="WORD:TWO second note")
    m1b, _, _ = await c.call("send_prompt", job_id=j2["job_id"], delivery_mode="send_now", prompt="WORD:ONE first note")
    check("a repeated message within seconds returns the first one", m1b and m1b["message_id"] == m1["message_id"]
          and m1b.get("duplicate"), m1b)
    d1 = await msg_wait(c, m1["message_id"], ("acknowledged",))
    d2 = await msg_wait(c, m2["message_id"], ("acknowledged",))
    st = await c.wait(j2["job_id"], ("completed", "failed"), timeout=30)
    r, _, _ = await c.call("get_job_result", job_id=j2["job_id"])
    resp = (r or {}).get("response", "")
    check("messages by job_id arrive in order, each once", d1.get("state") == d2.get("state") == "acknowledged"
          and d1["delivered_at"] <= d2["delivered_at"] and resp.count("[ONE]") == 1 and resp.index("[ONE]") < resp.index("[TWO]"),
          (e1, e2, resp))
    n_one = len(dbq("SELECT * FROM job_messages WHERE job_id=? AND text='WORD:ONE first note'", j2["job_id"]))
    check("the duplicate wasn't stored twice", n_one == 1)

    # Claude finishes before the next tool boundary: it becomes the next turn of the same run
    runs = claude_runs(ALPHA)
    j3, _, _ = await c.call("send_prompt", session=ALPHA, prompt="SLEEP:4 just thinking")
    await c.wait(j3["job_id"], ("running",))
    m, _, _ = await c.call("send_prompt", session=ALPHA, delivery_mode="send_now", prompt="WORD:LATE after thinking")
    d = await msg_wait(c, m["message_id"], ("acknowledged",))
    st = await c.wait(j3["job_id"], ("completed", "failed"), timeout=30)
    r, _, _ = await c.call("get_job_result", job_id=j3["job_id"])
    check("with no tool call left, the message becomes the next turn of the same run",
          d.get("state") == "acknowledged" and "next turn" in d.get("delivered_how", "")
          and "[LATE]" in (r or {}).get("response", "") and claude_runs(ALPHA) == runs + 1 and st["status"] == "completed",
          (d.get("delivered_how"), (r or {}).get("response")))

    # interrupt: Claude's step stops, the new instruction runs, history and work are kept
    j4, _, _ = await c.call("send_prompt", session=ALPHA, prompt="STEPS:30 long refactor")
    await c.wait(j4["job_id"], ("running",))
    await asyncio.sleep(2.5)
    t0 = time.time()
    m, _, err = await c.call("send_prompt", session=ALPHA, delivery_mode="interrupt",
                             prompt="WORD:MANGO stop and do this instead")
    d = await msg_wait(c, m["message_id"], ("acknowledged",)) if m else {}
    st = await c.wait(j4["job_id"], ("completed", "failed"), timeout=40)
    r, _, _ = await c.call("get_job_result", job_id=j4["job_id"])
    check("interrupt stops the current step and Claude gets the message next", d.get("state") == "acknowledged"
          and d.get("interrupted_at") and "stopped" in d.get("delivered_how", "")
          and "nothing is undone" in d.get("detail", ""), err or d)
    check("after an interrupt the job carries on with the new instruction (same run)", st["status"] == "completed"
          and "[MANGO]" in (r or {}).get("response", "") and time.time() - t0 < 20, (st["status"], (r or {}).get("response")))
    check("interrupt is in the audit log", "job_interrupted_by_message" in
          {x["action"] for x in dbq("SELECT action FROM audit WHERE job_id=?", j4["job_id"])})

    # interrupt while Claude waits for an approval: the request is withdrawn, not answered
    j5, _, _ = await c.call("send_prompt", session=ALPHA, prompt="APPROVE:rm -rf build/cache")
    await c.wait(j5["job_id"], ("waiting_for_approval",))
    m, _, _ = await c.call("send_prompt", job_id=j5["job_id"], delivery_mode="interrupt",
                           prompt="WORD:SAFE leave the build folder alone")
    d = await msg_wait(c, m["message_id"], ("acknowledged",))
    st = await c.wait(j5["job_id"], ("completed", "failed"), timeout=30)
    apr = dbq("SELECT status FROM approvals WHERE job_id=?", j5["job_id"])
    r, _, _ = await c.call("get_job_result", job_id=j5["job_id"])
    check("interrupt during an approval withdraws the request and delivers the message",
          d.get("state") == "acknowledged" and apr and all(a["status"] == "cancelled" for a in apr)
          and "[SAFE]" in (r or {}).get("response", ""), (d.get("state"), [dict(a) for a in apr]))

    # rejections: never a silent fallback
    n_jobs = len(dbq("SELECT job_id FROM jobs"))
    m, _, err = await c.call("send_prompt", session=ALPHA, delivery_mode="send_now", prompt="anyone there?")
    check("send_now with nothing running is rejected, not queued", m and m["state"] == "rejected"
          and "Nothing is running" in m.get("detail", "") and m.get("delivered") is False
          and len(dbq("SELECT job_id FROM jobs")) == n_jobs, err or m)
    m, _, _ = await c.call("send_prompt", job_id=j["job_id"], delivery_mode="interrupt", prompt="too late")
    check("a message to a finished job is rejected", m and m["state"] == "rejected" and "already ended" in m.get("detail", ""), m)
    j6, _, _ = await c.call("send_prompt", session=ALPHA, prompt="STEPS:10 busy for a while")
    await c.wait(j6["job_id"], ("running",))
    _, _, err = await c.call("send_prompt", job_id=j6["job_id"], delivery_mode="send_now", prompt="x", permission_mode="plan")
    check("a message can't change the job's permission mode", err and "can't change" in err, err)
    _, _, err = await c.call("send_prompt", job_id=j6["job_id"], delivery_mode="send_now", prompt="x", name="other")
    check("send_now refuses copy options (no fork)", err and "can't be used with" in err, err)
    q, _, _ = await c.call("send_prompt", session=ALPHA, prompt="queued behind it")
    m, _, _ = await c.call("send_prompt", job_id=q["job_id"], delivery_mode="send_now", prompt="x")
    check("a message to a queued job is rejected", q["status"] == "queued" and m["state"] == "rejected"
          and "queued" in m.get("detail", ""), (q["status"], m))
    con = sqlite3.connect(DATA / "jobs.sqlite3")
    con.execute("UPDATE jobs SET runner_caps=NULL WHERE job_id=?", (j6["job_id"],))
    con.commit()
    m, _, _ = await c.call("send_prompt", job_id=j6["job_id"], delivery_mode="send_now", prompt="x")
    check("a job run by an older runner says so instead of pretending", m["state"] == "rejected"
          and "earlier version" in m.get("detail", ""), m)
    con.execute("UPDATE jobs SET runner_caps='steer' WHERE job_id=?", (j6["job_id"],))
    con.commit()
    con.close()
    await c.call("cancel_job", job_id=j6["job_id"])
    await c.wait(j6["job_id"], ("cancelled",), timeout=30)
    await c.wait(q["job_id"], ("completed", "failed"), timeout=30)
    rej = dbq("SELECT COUNT(*) AS n FROM audit WHERE action='message_rejected'")[0]["n"]
    check("rejections are in the audit log", rej >= 4, rej)

    # sessions open in Claude Desktop or a terminal can't be steered from here: clear diagnostic
    dbin = T / "Application Support" / "Claude" / "claude-code" / "9.9.9" / "claude"
    dp = subprocess.Popen([str(dbin), "--output-format", "stream-json", "--resume", ALPHA, "--hold", "30"])
    time.sleep(0.8)
    m, _, err = await c.call("send_prompt", session=ALPHA, delivery_mode="send_now", prompt="from ChatGPT")
    check("send_now to a Desktop-owned session is rejected with the reason", m and m["state"] == "rejected"
          and "Claude Desktop" in m.get("detail", "") and "no supported way" in m.get("detail", ""), err or m)
    m, _, _ = await c.call("send_prompt", session=ALPHA, delivery_mode="interrupt", prompt="from ChatGPT")
    check("interrupt to a Desktop-owned session is rejected too (nothing stopped)", m["state"] == "rejected"
          and dp.poll() is None, m.get("detail"))
    dp.terminate()
    dp.wait()
    holder = T / "bin" / "claude"
    hp = subprocess.Popen([str(holder), "--resume", ALPHA, "--hold", "30"])
    time.sleep(0.8)
    m, _, _ = await c.call("send_prompt", session=ALPHA, delivery_mode="send_now", prompt="from ChatGPT")
    check("send_now to a terminal-owned session is rejected with the reason", m["state"] == "rejected"
          and "a terminal" in m.get("detail", ""), m.get("detail"))
    hp.terminate()
    hp.wait()
    mm, _, err = await c.call("get_message_status", message_id="msg_000000000000")
    check("get_message_status explains an unknown id", err and "No message" in err, err)
    return {}


# ------------------------------------------------------------------ MCP Events (webhooks)

async def phase_events(c: Client, s):
    code, init = rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                    "clientInfo": {"name": "events-test", "version": "1"}})
    check("initialize declares the events capability", code == 200 and "events" in init["result"]["capabilities"],
          init and init.get("result", {}).get("capabilities"))
    code, lst = rpc("events/list")
    evs = (lst or {}).get("result", {}).get("events", [])
    names = {e["name"] for e in evs}
    check("events/list offers the job events", {"job.started", "job.approval_required", "job.completed", "job.failed",
                                                "job.cancelled", "job.interrupted", "job.message_delivered",
                                                "job.message_rejected"} == names, names)
    check("each event declares webhook delivery, filters and payload schema",
          all(e["delivery"] == ["webhook"] and e["inputSchema"]["additionalProperties"] is False
              and {"job_id", "status", "session_id", "project", "summary"} <= set(e["payloadSchema"]["required"]) for e in evs))
    code, _ = rpc("events/list", key="wrong-key")
    check("events methods need the key like everything else", code == 401, code)
    sec = new_secret()
    RECV["secrets"] = [sec]
    r = subscribe("job.completed", {}, "/badchallenge", sec)
    check("a callback that fails the challenge is refused (-32015 challenge_failed)",
          r["error"]["code"] == -32015 and r["error"]["data"]["reason"] == "challenge_failed", r)
    r = subscribe("job.completed", {}, "/good", "whsec_short")
    check("a bad secret is invalid params", r["error"]["code"] == -32602, r)
    r = subscribe("job.nope", {}, "/good", sec)
    check("an unknown event is not found (-32011)", r["error"]["code"] == -32011, r)
    r = subscribe("job.completed", {"colour": "blue"}, "/good", sec)
    check("an unknown filter is invalid params", r["error"]["code"] == -32602, r)
    r = rpc("events/subscribe", {"name": "job.completed", "arguments": {},
                                 "delivery": {"mode": "poll", "url": RB + "/good", "secret": sec}})[1]
    check("delivery modes other than webhook are unsupported (-32014)", r["error"]["code"] == -32014, r)
    r = rpc("events/subscribe", {"name": "job.completed", "arguments": {},
                                 "delivery": {"mode": "webhook", "url": "ftp://x/y", "secret": sec}})[1]
    check("non-http(s) callbacks are refused", r["error"]["code"] == -32602, r)
    n_verify = sum(1 for g in RECV["got"] if g["path"] == "/good" and g["body"].get("type") == "verification")
    sub = subscribe("job.completed", {"session_id": ALPHA}, "/good", sec)["result"]
    again = subscribe("job.completed", {"session_id": ALPHA}, "/good", sec)["result"]
    n_verify2 = sum(1 for g in RECV["got"] if g["path"] == "/good" and g["body"].get("type") == "verification")
    check("subscribe returns a stable id, refreshBefore and no cursor", sub["id"].startswith("sub_")
          and again["id"] == sub["id"] and sub["cursor"] is None and sub["truncated"] is False and sub["refreshBefore"])
    check("a verified callback isn't challenged on every subscribe", n_verify2 - n_verify <= 1, n_verify2 - n_verify)
    vg = next(g for g in RECV["got"] if g["path"] == "/good" and g["body"].get("type") == "verification")
    check("the verification request is signed and its id says so", vg["valid"][0] and vg["id"].startswith("msg_verification_"))
    short = subscribe("job.started", {"project": str(WORK / "projA")}, "/good", sec, ttl=1000)["result"]
    exp = datetime_from(short["refreshBefore"]) - time.time()
    check("a very short ttlMs gets the minimum lifetime, an unasked one the default", 250 < exp < 400
          and 20 * 3600 < datetime_from(sub["refreshBefore"]) - time.time() < 25 * 3600, exp)
    subscribe("job.approval_required", {}, "/good", sec)
    subscribe("job.message_delivered", {"session_id": ALPHA}, "/good", sec)
    subscribe("job.failed", {"project": str(WORK / "projB")}, "/good", sec)

    j, _, _ = await c.call("send_prompt", session=ALPHA, prompt="event check one")
    await c.wait(j["job_id"], ("completed",))
    g = await got_event("job.completed", j["job_id"])
    ok = g is not None
    check("job.completed is delivered to ChatGPT's callback", ok)
    if ok:
        b = g["body"]
        check("the delivery is signed (Standard Webhooks) and names its subscription", g["valid"][0]
              and g["id"] == b["eventId"] and g["sub"] == sub["id"] and abs(int(g["ts"]) - time.time()) < 60)
        check("the payload has the job, status and Claude's answer", b["data"]["job_id"] == j["job_id"]
              and b["data"]["status"] == "completed" and b["data"]["session_id"] == ALPHA
              and "Echo" in b["data"].get("result_preview", "") and b["cursor"] is None
              and b["timestamp"].endswith(("Z", "+00:00")), b)
    g = await got_event("job.started", j["job_id"])
    check("job.started is delivered for the project filter", g is not None and g["body"]["data"]["status"] == "running")
    nb, _, _ = await c.call("start_session", project=str(WORK / "projB"), prompt="FAIL on purpose in B")
    await c.wait(nb["job_id"], ("failed",))
    g = await got_event("job.failed", nb["job_id"])
    check("job.failed is delivered, with the error", g is not None and g["body"]["data"].get("error"))
    await asyncio.sleep(2)
    check("filters hold: projB jobs don't reach the ALPHA or projA subscriptions",
          not any(x["body"].get("data", {}).get("job_id") == nb["job_id"] and x["body"]["name"] in ("job.completed", "job.started")
                  for x in RECV["got"] if x["path"] == "/good"))
    a, _, _ = await c.call("send_prompt", session=ALPHA, prompt="APPROVE:ls -la")
    await c.wait(a["job_id"], ("waiting_for_approval",))
    g = await got_event("job.approval_required", a["job_id"])
    st, _, _ = await c.call("get_job_status", job_id=a["job_id"])
    aid = (st.get("pending_approvals") or [{}])[0].get("approval_id")
    check("job.approval_required carries the approval to answer", g is not None and aid
          and g["body"]["data"]["approval"]["approval_id"] == aid and g["body"]["data"]["approval"]["tool"] == "Bash"
          and "ls -la" in g["body"]["data"]["approval"]["request"], g and g["body"]["data"])
    await c.call("respond_to_approval", approval_id=aid, decision="allow")
    await c.wait(a["job_id"], ("completed",))
    st_, _, _ = await c.call("send_prompt", session=ALPHA, prompt="STEPS:5 evented work")
    await c.wait(st_["job_id"], ("running",))
    m, _, _ = await c.call("send_prompt", session=ALPHA, delivery_mode="send_now", prompt="WORD:KIWI noted")
    g = await got_event("job.message_delivered", st_["job_id"])
    check("job.message_delivered reports a mid-run message reaching Claude", g is not None
          and g["body"]["data"]["message"]["message_id"] == m["message_id"]
          and g["body"]["data"]["message"]["delivery_mode"] == "send_now", g and g["body"]["data"])
    await c.wait(st_["job_id"], ("completed",))

    # secret rotation: same subscription, both secrets sign for a while
    sec2 = new_secret()
    rot = subscribe("job.completed", {"session_id": ALPHA}, "/good", sec2)["result"]
    RECV["secrets"] = [sec, sec2]
    j, _, _ = await c.call("send_prompt", session=ALPHA, prompt="event check two")
    await c.wait(j["job_id"], ("completed",))
    g = await got_event("job.completed", j["job_id"])
    check("a new secret keeps the subscription and both secrets sign during the switch", rot["id"] == sub["id"]
          and g is not None and g["nsigs"] == 2 and all(g["valid"]), g and (g["nsigs"], g["valid"]))

    # retries: a failing callback gets the same event again; 410 stops at once
    RECV["secrets"] = [sec2]
    fl = subscribe("job.completed", {"session_id": ALPHA}, "/flaky", sec2)["result"]
    gone = subscribe("job.completed", {"session_id": ALPHA}, "/gone", sec2)["result"]
    j, _, _ = await c.call("send_prompt", session=ALPHA, prompt="event check three")
    await c.wait(j["job_id"], ("completed",))
    g = await got_event("job.completed", j["job_id"], path="/flaky", pred=lambda x: x["body"]["eventId"] in RECV["fail_once"]
                        and sum(1 for y in RECV["got"] if y["path"] == "/flaky" and y["body"].get("eventId") == x["body"]["eventId"]) >= 2)
    tries = [x for x in RECV["got"] if x["path"] == "/flaky" and x["body"].get("data", {}).get("job_id") == j["job_id"]]
    check("a failed delivery is retried with the same eventId", g is not None and len(tries) == 2
          and tries[0]["body"]["eventId"] == tries[1]["body"]["eventId"], len(tries))
    await asyncio.sleep(4)
    gone_tries = [x for x in RECV["got"] if x["path"] == "/gone" and x["body"].get("data", {}).get("job_id") == j["job_id"]]
    row = dbq("SELECT state, attempts FROM event_outbox WHERE sub_id=? AND job_id=?", gone["id"], j["job_id"])
    check("410 Gone isn't retried", len(gone_tries) == 1 and row and row[0]["state"] == "rejected", (len(gone_tries), row and dict(row[0])))
    r1 = rpc("events/unsubscribe", {"name": "job.completed", "arguments": {"session_id": ALPHA},
                                     "delivery": {"mode": "webhook", "url": RB + "/flaky"}})[1]
    r2 = rpc("events/unsubscribe", {"name": "job.completed", "arguments": {"session_id": ALPHA},
                                     "delivery": {"mode": "webhook", "url": RB + "/flaky"}})[1]
    rpc("events/unsubscribe", {"name": "job.completed", "arguments": {"session_id": ALPHA},
                               "delivery": {"mode": "webhook", "url": RB + "/gone"}})
    j, _, _ = await c.call("send_prompt", session=ALPHA, prompt="event check four")
    await c.wait(j["job_id"], ("completed",))
    await got_event("job.completed", j["job_id"])
    await asyncio.sleep(2)
    check("unsubscribe is idempotent and stops deliveries", r1["result"] == {} and r2["result"] == {}
          and not [x for x in RECV["got"] if x["path"] == "/flaky" and x["body"].get("data", {}).get("job_id") == j["job_id"]])
    ss, _, _ = await c.call("server_status")
    evs = (ss or {}).get("events") or {}
    blob = json.dumps(evs)
    check("server_status lists subscriptions and deliveries without URLs or secrets",
          evs.get("subscriptions") and any(x["delivered"] >= 3 for x in evs["subscriptions"]) and sec not in blob
          and sec2 not in blob and "/good" not in blob, blob[:300])
    fails = evs.get("failed_subscriptions") or []
    check("server_status lists failed subscribe attempts: time, event, callback host, reason; no URL or secret",
          any(f.get("reason") == "challenge_failed" and f.get("event") == "job.completed" and f.get("at")
              and f.get("callback_host") == "127.0.0.1" for f in fails)
          and "/badchallenge" not in blob and "http" not in json.dumps(fails), fails)

    # outgoing HTTPS verifies certificates with certifi's roots (python.org's Python ships with none)
    probe = ("import sys, ssl, certifi; sys.path.insert(0, sys.argv[1]); import common\n"
             "got = common.tls_context().cert_store_stats()['x509_ca']\n"
             "want = ssl.create_default_context(cafile=certifi.where()).cert_store_stats()['x509_ca']\n"
             "print(got, want, common.tls_context().verify_mode == ssl.CERT_REQUIRED)")
    pr = subprocess.run([PY, "-c", probe, str(PROJ)], capture_output=True, text=True, timeout=60,
                        env={**os.environ, "CSM_HOME": str(T)})
    parts = pr.stdout.split()
    check("outgoing HTTPS uses certifi's CA bundle, with certificate checks on",
          len(parts) == 3 and parts[0] == parts[1] and int(parts[0]) > 50 and parts[2] == "True",
          (pr.stdout + pr.stderr)[-300:])
    src_ev, src_jobs = (PROJ / "events.py").read_text(), (PROJ / "jobs.py").read_text()
    check("...for event callbacks and the notification webhook",
          "context=tls_context()" in src_ev and "urlopen(req, timeout=10, context=tls_context())" in src_jobs
          and "certifi" in (PROJ / "requirements.txt").read_text())
    aud = (DATA / "audit.log").read_text()
    check("subscriptions are audited, secrets never written there", "event_subscribe" in aud and "event_unsubscribe" in aud
          and sec not in aud and sec2 not in aud)
    return {"sub": sub["id"], "secret": sec2}


def datetime_from(iso_text):
    import calendar
    return calendar.timegm(time.strptime(iso_text.replace("Z", "")[:19], "%Y-%m-%dT%H:%M:%S"))


# ------------------------------------------------------------------ project permissions and approvals

async def phase_permissions(c: Client, s):
    pp, _, err = await c.call("project_permissions", project=str(WORK / "projA"))
    check("project_permissions explains an allowed folder", pp and pp["access"]["allowed"]
          and "CSM_ALLOWED_ROOTS" in pp["access"]["by"] and pp["default_permission_mode"] == "default"
          and "bypassPermissions" in pp["permission_modes_accepted"], err or pp)
    check("it lists the files jobs can't touch", any(".token" in r_ for r_ in pp["protected_from_claudes_file_tools"]))
    check("...including the Cloudflare tunnel's credentials", any("/.cloudflared/**" in r_ and r_.startswith("Read(")
                                                                 for r_ in pp["protected_from_claudes_file_tools"]))
    (WORK / "projB" / ".claude").mkdir(exist_ok=True)
    (WORK / "projB" / ".claude" / "settings.json").write_text(json.dumps(
        {"permissions": {"allow": ["Bash(npm test)"], "deny": ["Read(.env)"]}, "env": {"SECRET_THING": "hide-me"}}))
    pb, _, _ = await c.call("project_permissions", project=str(WORK / "projB"))
    rules = pb["claude_code_rules"]
    check("it shows the project's Claude Code rules (only the permissions part)",
          any(r_.get("allow") == ["Bash(npm test)"] and r_.get("deny") == ["Read(.env)"] for r_ in rules)
          and "hide-me" not in json.dumps(pb) and "bypassPermissions" not in pb["permission_modes_accepted"], rules)
    po, _, _ = await c.call("project_permissions", project=str(T / "outside"))
    check("an unapproved folder: not allowed, and how to allow it", po["access"]["allowed"] is False
          and "jobs.py grant" in po["access"]["how_to_allow"] and po["permission_modes_accepted"] == [])
    pall, _, _ = await c.call("project_permissions")
    check("without a project: every allowed and approved folder", {str(WORK.resolve()), str((WORK / "projA").resolve())}
          <= {f["project"] for f in pall["folders"]}, [f["project"] for f in pall["folders"]])
    # the server's own folder: bypass only with an explicit option and its own confirmation phrase
    code, out = run_cli(["grant", str(PROJ), "--bypass-permissions", "--include-server-folder"], answer="BYPASS")
    check("server-folder bypass needs its own confirmation phrase", code == 1 and "Nothing changed" in out
          and "SERVER'S OWN FOLDER" in out, out[-200:])
    code, out = run_cli(["grant", str(PROJ), "--bypass-permissions", "--include-server-folder", "--for", "8h"],
                        answer="BYPASS SERVER")
    ps_, _, _ = await c.call("project_permissions", project=str(PROJ))
    check("with it, the server's folder can allow bypass, for a limited time", code == 0 and ps_["is_this_servers_folder"]
          and "bypassPermissions" in ps_["permission_modes_accepted"] and ps_["access"].get("expires"), (code, ps_.get("access")))
    aud = [json.loads(l) for l in (DATA / "audit.log").read_text().splitlines() if '"grant"' in l]
    check("the grant is audited as server folder with its end time", aud and aud[-1].get("server_folder") is True
          and aud[-1].get("expires"), aud[-1:] )
    run_cli(["revoke", str(PROJ)])
    # expiring approvals end by themselves
    code, out = run_cli(["grant", str(T / "outside"), "--for", "soon"], answer="ALLOW")
    check("a bad duration is refused", code == 2 and "30m" in out, out[-100:])
    code, out = run_cli(["grant", str(T / "outside"), "--for", "2h"], answer="ALLOW")
    gl = json.loads((DATA / "grants.json").read_text())
    g = next(x for x in gl["grants"] if x["folder"] == str((T / "outside").resolve()))
    check("--for writes an end time", code == 0 and 7000 < g["expires_at"] - time.time() < 7300, g)
    code, out = run_cli(["grants"])
    check("jobs.py grants shows when an approval ends", "ends " in out, out[-200:])
    raw = json.loads((DATA / "grants.json").read_text())
    for x in raw["grants"]:
        if x["folder"] == str((T / "outside").resolve()):
            x["expires_at"] = time.time() - 5
    (DATA / "grants.json").write_text(json.dumps(raw))
    _, _, err = await c.call("start_session", project=str(T / "outside"), prompt="after it ended")
    po, _, _ = await c.call("project_permissions", project=str(T / "outside"))
    check("an ended approval no longer allows jobs", err and "outside" in err and po["access"]["allowed"] is False, err)
    run_cli(["revoke", str(T / "outside")])
    return {}


# ------------------------------------------------------------------ permission modes, models and effort

async def phase_modes(c: Client, s):
    def argv(sid):
        f = CFG / "fake-args" / f"{sid}.json"
        return json.loads(f.read_text().splitlines()[-1]) if f.exists() else []

    def flag(a, name):
        return a[a.index(name) + 1] if name in a else None

    a1, _, err = await c.call("start_session", project=str(WORK / "projA"), prompt="mode test auto",
                              permission_mode="auto", model="Opus 5.5", effort="extra")
    st = await c.wait(a1["job_id"], ("completed", "failed")) if a1 else {}
    a = argv(a1["session_id"]) if a1 else []
    check("auto mode, a model named as the apps show it, and effort 'extra' reach Claude Code",
          st.get("status") == "completed" and flag(a, "--permission-mode") == "auto"
          and flag(a, "--model") == "claude-opus-5-5" and flag(a, "--effort") == "xhigh", err or (st.get("status"), a))
    j1, _, _ = await c.call("get_job_status", job_id=a1["job_id"])
    check("the job status shows the effort and model", j1.get("effort") == "xhigh" and j1.get("model") == "claude-opus-5-5"
          and j1.get("permission_mode") == "auto", {k: j1.get(k) for k in ("effort", "model", "permission_mode")})
    a2, _, err = await c.call("start_session", project=str(WORK / "projA"), prompt="mode test manual",
                              permission_mode="manual", model="fable", effort="low")
    st = await c.wait(a2["job_id"], ("completed", "failed")) if a2 else {}
    a = argv(a2["session_id"]) if a2 else []
    check("manual is the default mode; aliases like fable pass through", st.get("status") == "completed"
          and flag(a, "--permission-mode") == "default" and flag(a, "--model") == "fable" and flag(a, "--effort") == "low",
          err or a)
    a3, _, err = await c.call("start_session", project=str(WORK / "projA"), prompt="mode test no effort")
    await c.wait(a3["job_id"], ("completed", "failed"))
    a = argv(a3["session_id"])
    check("without model or effort, neither flag is passed", "--effort" not in a and "--model" not in a, a)
    _, _, err = await c.call("start_session", project=str(WORK / "projA"), prompt="mode test bad model", model="gpt-5")
    check("an unknown model is refused, not quietly replaced", err and "Unknown model" in err, err)
    _, _, err = await c.call("send_prompt", session="demo session alpha", prompt="bad effort", effort="ultra")
    check("an unknown effort level is refused", err and "effort" in err, err)
    src, _, _ = await c.call("session_sources")
    rc = (src or {}).get("remote_control") or {}
    check("session_sources lists the modes, effort levels and model aliases", "auto" in rc.get("permission_modes", [])
          and "xhigh" in rc.get("effort_levels", []) and "fable" in rc.get("model_aliases", []), rc)
    return {}


# ------------------------------------------------------------------ defaults: model, effort and permission mode

async def phase_defaults(c: Client, s):
    def argv(sid):
        f = CFG / "fake-args" / f"{sid}.json"
        return json.loads(f.read_text().splitlines()[-1]) if f.exists() else []

    def flag(a, name):
        return a[a.index(name) + 1] if name in a else None

    D = WORK / "projD"
    (D / "sub").mkdir(parents=True, exist_ok=True)
    cur, _, err = await c.call("set_defaults")
    check("set_defaults with nothing shows the defaults and changes nothing",
          cur and cur.get("scope") == "all projects" and cur.get("defaults") == {} and not (DATA / "defaults.json").exists(),
          err or cur)
    al, _, err = await c.call("set_defaults", effort="extra", permission_mode="acceptEdits")
    check("defaults for all projects are stored (effort 'extra' is xhigh)",
          al and al["defaults"] == {"permission_mode": "acceptEdits", "effort": "xhigh"}
          and (DATA / "defaults.json").stat().st_mode & 0o077 == 0, err or al)
    pd, _, err = await c.call("set_defaults", project=str(D), model="Opus 5.5", permission_mode="plan")
    eff = (pd or {}).get("effective_for_this_folder") or {}
    check("a project's defaults are stored and combine with the all-projects ones",
          pd and pd["defaults"] == {"permission_mode": "plan", "model": "claude-opus-5-5"}
          and eff["permission_mode"]["value"] == "plan" and eff["effort"]["value"] == "xhigh"
          and "all projects" in eff["effort"]["from"], err or pd)

    j1, _, err = await c.call("start_session", project=str(D / "sub"), prompt="defaults: nothing given")
    st = await c.wait(j1["job_id"], ("completed", "failed")) if j1 else {}
    a = argv(j1["session_id"]) if j1 else []
    check("a new session in a subfolder gets the project's and all projects' defaults",
          st.get("status") == "completed" and flag(a, "--permission-mode") == "plan"
          and flag(a, "--model") == "claude-opus-5-5" and flag(a, "--effort") == "xhigh", err or (st.get("status"), a))
    sf = st.get("settings_from") or {}
    check("get_job_status says where each setting came from", str(D) in sf.get("permission_mode", "")
          and str(D) in sf.get("model", "") and sf.get("effort") == "default for all projects", sf)
    pr, _, _ = await c.call("get_job_progress", job_id=j1["job_id"])
    check("the job's progress lists the settings and where they came from",
          any(e["kind"] == "settings" and "plan" in e["text"] and "all projects" in e["text"] for e in pr["events"]),
          [e["text"] for e in pr["events"] if e["kind"] == "settings"])

    j2, _, err = await c.call("start_session", project=str(D / "sub"), prompt="defaults: call wins",
                              permission_mode="manual", model="haiku", effort="low")
    st = await c.wait(j2["job_id"], ("completed", "failed")) if j2 else {}
    a = argv(j2["session_id"]) if j2 else []
    check("a call's own values win over every default", flag(a, "--permission-mode") == "default"
          and flag(a, "--model") == "haiku" and flag(a, "--effort") == "low"
          and set((st.get("settings_from") or {}).values()) == {"given in the call"}, err or (a, st.get("settings_from")))
    pr, _, _ = await c.call("get_job_progress", job_id=j2["job_id"])
    check("no settings note when the call gave everything", not any(e["kind"] == "settings" for e in pr["events"]))

    j3, _, err = await c.call("start_session", project=str(WORK / "projB"), prompt="defaults: other project")
    await c.wait(j3["job_id"], ("completed", "failed"))
    a = argv(j3["session_id"])
    check("another project gets only the all-projects defaults", flag(a, "--permission-mode") == "acceptEdits"
          and "--model" not in a and flag(a, "--effort") == "xhigh", a)

    await c.call("set_defaults", project=str(WORK / "projA"), model="haiku", effort="high", when_open="release")
    j4, _, err = await c.call("send_prompt", session=ALPHA, prompt="defaults: resumed session")
    st = await c.wait(j4["job_id"], ("completed", "failed")) if j4 else {}
    a = argv(ALPHA)
    check("a resumed session keeps its own model; effort and mode defaults apply",
          st.get("status") == "completed" and (flag(a, "--model") or "").startswith("claude-")
          and flag(a, "--model") != "haiku" and flag(a, "--effort") == "high"
          and flag(a, "--permission-mode") == "acceptEdits"
          and (st.get("settings_from") or {}).get("model") == "the session's own model", err or (a, st.get("settings_from")))
    check("when_open can be a project default too", st.get("when_open") == "release"
          and str(WORK / "projA") in (st.get("settings_from") or {}).get("when_open", ""), st.get("settings_from"))
    await c.call("set_defaults", project=str(WORK / "projA"), clear=["model", "effort", "when_open"])
    code, out = run_cli(["defaults", "set", "--when-open", "sometimes"])
    check("jobs.py defaults refuses an unknown when_open", code == 1 and "wait, fork or release" in out, out[-120:])

    _, _, err = await c.call("set_defaults", project=str(D), permission_mode="bypassPermissions")
    check("bypassPermissions can't be made a default over MCP", err and "--default-bypass" in err and "Terminal" in err, err)
    _, _, err = await c.call("set_defaults", project=str(T / "outside"), effort="low")
    check("defaults only for allowed folders", err and "outside" in err, err)
    _, _, err = await c.call("set_defaults", model="gpt-5")
    check("an unknown default model is refused", err and "Unknown model" in err, err)

    code, out = run_cli(["grant", str(D), "--default-bypass"], answer="ALLOW")
    check("--default-bypass needs --bypass-permissions", code == 2 and "needs --bypass-permissions" in out, out[-120:])
    code, out = run_cli(["grant", str(D), "--bypass-permissions", "--default-bypass"], answer="BYPASS")
    pp, _, _ = await c.call("project_permissions", project=str(D))
    check("at the same folder the stored (safer) default mode wins over the approval's bypass default",
          code == 0 and "Default: jobs there run in bypassPermissions" in out
          and pp["defaults"]["permission_mode"]["value"] == "plan", (code, out[-200:], pp.get("defaults")))
    await c.call("set_defaults", project=str(D), clear=["permission_mode"])
    pp, _, _ = await c.call("project_permissions", project=str(D))
    check("project_permissions shows bypass as the folder's default, from its approval",
          pp["defaults"]["permission_mode"]["value"] == "bypassPermissions" and pp["default_permission_mode"] == "bypassPermissions"
          and "approval" in pp["defaults"]["permission_mode"]["from"], pp.get("defaults"))
    j5, _, err = await c.call("start_session", project=str(D), prompt="defaults: bypass by default")
    st = await c.wait(j5["job_id"], ("completed", "failed")) if j5 else {}
    a = argv(j5["session_id"]) if j5 else []
    used = [json.loads(r["detail"]) for r in dbq("SELECT detail FROM audit WHERE job_id=? AND action='bypass_permissions_used'",
                                                 j5["job_id"])] if j5 else []
    check("an approved folder's bypass default runs in bypassPermissions, and the audit says it came from the default",
          flag(a, "--permission-mode") == "bypassPermissions" and used and "approval" in used[0].get("source", ""),
          err or (a, used))
    j6, _, err = await c.call("start_session", project=str(D), prompt="defaults: safer on purpose", permission_mode="manual")
    await c.wait(j6["job_id"], ("completed", "failed"))
    check("a call can still ask for a safer mode there", flag(argv(j6["session_id"]), "--permission-mode") == "default")

    # the approval ends while a job that took bypass from the default waits: it runs in Manual instead
    h, _, err = await c.call("start_session", project=str(D), prompt="SLEEP:5 defaults: hold the session",
                             permission_mode="manual")
    await c.wait(h["job_id"], ("running",))
    q, _, err = await c.call("send_prompt", session=h["session_id"], prompt="defaults: after the approval ends")
    queued_mode = (q or {}).get("permission_mode")
    code, _ = run_cli(["revoke", str(D)])
    st = await c.wait(q["job_id"], ("completed", "failed"), timeout=40) if q else {}
    a = argv(h["session_id"])
    ended = dbq("SELECT action FROM audit WHERE job_id=? AND action='bypass_default_ended'", q["job_id"]) if q else []
    check("a bypass default whose approval ended before the job started runs in Manual, not bypass",
          queued_mode == "bypassPermissions" and st.get("status") == "completed" and flag(a, "--permission-mode") == "default"
          and st.get("permission_mode") == "default" and "ended" in (st.get("settings_from") or {}).get("permission_mode", "")
          and len(ended) == 1, err or (queued_mode, st.get("status"), flag(a, "--permission-mode"), st.get("settings_from")))
    _, _, err = await c.call("start_session", project=str(D), prompt="defaults: bypass asked", permission_mode="bypassPermissions")
    check("a call's own bypassPermissions is still refused without an approval", err and "approved" in err, err)

    # a bypass default (hand-written approval) where bypass isn't allowed: Manual, with a note
    gf = DATA / "grants.json"
    saved = gf.read_text()
    g = json.loads(saved)
    g["grants"].append({"folder": str((WORK / "projB").resolve()), "bypass_permissions": False,
                        "default_permission_mode": "bypassPermissions", "granted_at": "2026-12-11T00:00:00+00:00"})
    gf.write_text(json.dumps(g))
    j7, _, err = await c.call("start_session", project=str(WORK / "projB"), prompt="defaults: bypass not allowed")
    st = await c.wait(j7["job_id"], ("completed", "failed")) if j7 else {}
    check("a bypass default where bypass isn't allowed falls back to Manual, with a note",
          st.get("status") == "completed" and flag(argv(j7["session_id"]), "--permission-mode") == "default"
          and "isn't approved for bypassPermissions" in (st.get("settings_note") or ""), err or st)
    gf.write_text(saved)

    code, out = run_cli(["defaults", "set", "--project", str(D), "--effort", "max"])
    code2, out2 = run_cli(["defaults", "set", "--mode", "bypassPermissions"])
    code3, out3 = run_cli(["defaults"])
    check("jobs.py defaults sets, refuses bypass and lists", code == 0 and '"effort": "max"' in out and code2 == 1
          and "--default-bypass" in out2 and code3 == 0 and "All projects: permission_mode acceptEdits" in out3
          and f"{D.resolve()}: model claude-opus-5-5, effort max" in out3, (out[-100:], out2[-100:], out3))
    src, _, _ = await c.call("session_sources")
    dd = ((src or {}).get("remote_control") or {}).get("defaults") or {}
    check("session_sources shows the defaults", dd.get("all_projects", {}).get("effort") == "xhigh"
          and any(e["folder"] == str(D.resolve()) for e in dd.get("projects", [])), dd)
    sets = dbq("SELECT detail FROM audit WHERE action='set_defaults'")
    check("every defaults change is in the audit log", len(sets) >= 6
          and any(json.loads(r["detail"]).get("via") == "terminal" for r in sets), len(sets))

    await c.call("set_defaults", clear=["permission_mode", "model", "effort"])
    await c.call("set_defaults", project=str(D), clear=["permission_mode", "model", "effort"])
    left, _, _ = await c.call("set_defaults")
    check("clearing removes the defaults", left["defaults"] == {} and left.get("project_defaults") == [], left)
    return {}


# ------------------------------------------------------------------ Cowork: no way in, so an exact handoff

async def phase_cowork(c: Client, s):
    cid = "local_c0c0c0c0-0000-4000-8000-00000000000c"
    meta = DESK / "local-agent-mode-sessions" / "acct-test" / "org-test" / f"{cid}.json"
    meta.parent.mkdir(parents=True, exist_ok=True)
    now_ms = int(time.time() * 1000)
    meta.write_text(json.dumps({"sessionId": cid, "title": "Cowork Handoff Test", "createdAt": now_ms - 60000,
                                "lastActivityAt": now_ms - 30000, "initialMessage": "tidy the notes"}))
    found = None
    for _ in range(40):
        r, _, _ = await c.call("search_sessions", query="Cowork Handoff Test", session_type="cowork")
        items = r if isinstance(r, list) else ((r or {}).get("result") or [])
        found = next((x for x in items if isinstance(x, dict) and x.get("session_id") == cid), None)
        if found:
            break
        await asyncio.sleep(1)
    check("a local Cowork session is listed (read-only)", found and found.get("origin") == "cowork_local", found)
    before = dbq("SELECT COUNT(*) AS n FROM jobs")[0]["n"]
    _, _, err = await c.call("send_prompt", session=cid, prompt="cowork handoff: please tidy the notes")
    check("send_prompt to a Cowork session sends nothing and gives the exact steps in Claude Desktop",
          err and "No prompt was sent" in err and "“Cowork Handoff Test”" in err and "runs on this Mac" in err
          and "open Claude Desktop on this Mac, go to Cowork" in err and "Retrying from here won't work" in err, err)
    _, _, err2 = await c.call("send_prompt", session=cid, prompt="cowork handoff now", delivery_mode="send_now")
    check("send_now to a Cowork session gives the same handoff", err2 and "No prompt was sent" in err2
          and "go to Cowork" in err2, err2)
    after = dbq("SELECT COUNT(*) AS n FROM jobs")[0]["n"]
    check("no job was created for the Cowork session", after == before, (before, after))
    meta.unlink(missing_ok=True)
    return {}


# ------------------------------------------------------------------ deploy and rollback, in a sandbox copy

def sandbox_server(S, senv):
    log = open(S / "live.log", "ab")
    p = subprocess.Popen([PY, str(S / "launch.py")], cwd=str(S), env=senv, stdout=log, stderr=log,
                         start_new_session=True)
    port = int(senv["CSM_PORT"])
    for _ in range(150):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
            return p
        except OSError:
            time.sleep(0.2)
    raise SystemExit("sandbox server did not start: " + (S / "live.log").read_text()[-800:])


def deploy_cli(S, senv, *a, timeout=400):
    r = subprocess.run([PY, str(S / "deploy.py"), *a], cwd=str(S), env=senv, capture_output=True, text=True,
                       timeout=timeout)
    return r.returncode, r.stdout + r.stderr


def live_json(S):
    try:
        return json.loads((S / "data" / "server.json").read_text())
    except (OSError, ValueError):
        return {}


async def sandbox_call(port, key, tool, **args):
    async with streamablehttp_client(f"http://127.0.0.1:{port}/mcp?key={key}") as (r, w, _):
        async with ClientSession(r, w) as sess:
            await sess.initialize()
            return await Client(sess).call(tool, **args)


async def sandbox_wait(port, key, job_id, statuses, timeout=60):
    end = time.time() + timeout
    st = {}
    while time.time() < end:
        try:
            st, _, _ = await sandbox_call(port, key, "get_job_status", job_id=job_id)
        except Exception:  # noqa: BLE001  (the server may be restarting)
            st = st or {}
        if st and st.get("status") in statuses:
            return st
        await asyncio.sleep(1)
    return st


async def phase_deploy():
    S = T / "sandbox"
    S.mkdir()
    for f in PROJ.glob("*.py"):
        if "_backup" not in f.name:
            shutil.copy2(f, S / f.name)
    if (PROJ / "requirements.txt").exists():
        shutil.copy2(PROJ / "requirements.txt", S / "requirements.txt")
    port, key = free_port(), "sbx-" + base64.urlsafe_b64encode(os.urandom(18)).decode()
    senv = {k: v for k, v in env.items() if not k.startswith("CSM_")}
    senv.update(CSM_TOKEN=key, CSM_PORT=str(port), CSM_DATA_DIR=str(S / "data"), CSM_ALLOW_WRITE="1",
                CSM_ALLOWED_ROOTS=str(WORK), CSM_CLAUDE_BIN=str(FAKE), CSM_KEEP_AWAKE="0", CSM_OPEN_IN_DESKTOP="never",
                CSM_DESKTOP_DIR=str(DESK), CSM_DESKTOP_LOG=str(T / "desktop-main.log"),
                CSM_OPEN_COMMAND=f"{sys.executable} {TESTS / 'fake_open.py'}", CSM_EVENTS_ALLOW_PRIVATE_CALLBACKS="1",
                CSM_EVENTS_BACKOFF="1,1,2", CSM_DEPLOY_HEALTH_TIMEOUT="25",
                CSM_START_COMMAND=f"{PY} {S / 'launch.py'} >> {S / 'live-restarted.log'} 2>&1")
    first = sandbox_server(S, senv)
    try:
        ss, _, err = await sandbox_call(port, key, "server_status")
        check("before any deploy the server runs the working copy", ss and "working copy" in ss["this_process"]["release"],
              err or ss)
        # a restart reads settings.env again: values from the file change, values set in the environment stay
        async def concurrency_after_restart(value):
            (S / "settings.env").write_text(f"CSM_MAX_CONCURRENT_JOBS={value}\nCSM_ALLOW_WRITE=0\n")
            before = live_json(S).get("started_at")
            os.kill(first.pid, signal.SIGHUP)
            for _ in range(100):
                await asyncio.sleep(0.2)
                if live_json(S).get("started_at") != before:
                    break
            for _ in range(50):
                try:
                    src, _, _ = await sandbox_call(port, key, "session_sources")
                    return ((src or {}).get("remote_control") or {}).get("max_jobs_at_once"), src["remote_control"]["enabled"]
                except Exception:  # noqa: BLE001  (still restarting)
                    await asyncio.sleep(0.2)
            return None
        seen = [await concurrency_after_restart(v) for v in (2, 5)]
        (S / "settings.env").unlink()
        check("a restart reads settings.env again; the environment still wins over it", seen == [(2, True), (5, True)], seen)
        sec = new_secret()
        RECV["secrets"] = [sec]
        sub = subscribe("job.completed", {"project": str(WORK / "projB")}, "/good", sec, port=port, key=key)
        j, _, err = await sandbox_call(port, key, "start_session", project=str(WORK / "projB"),
                                       prompt="SLEEP:20 long job during a deploy")
        await sandbox_wait(port, key, j["job_id"], ("running",))
        pid0 = live_json(S).get("pid")
        code, out = deploy_cli(S, senv, "release", "--skip-tests", "--note", "first release")
        rid1 = (S / "releases" / "current").read_text().strip() if (S / "releases" / "current").exists() else None
        lj = live_json(S)
        check("deploy: release made, switched, live server restarted in place", code == 0 and rid1
              and lj.get("release") == rid1 and lj.get("pid") == pid0 == first.pid, out[-600:])
        st, _, _ = await sandbox_call(port, key, "get_job_status", job_id=j["job_id"])
        check("a running job keeps running through the deploy", st["status"] == "running", st["status"])
        st = await sandbox_wait(port, key, j["job_id"], ("completed", "failed", "interrupted"), timeout=40)
        check("and completes normally afterwards", st.get("status") == "completed", st.get("status"))
        g = await got_event("job.completed", j["job_id"])
        check("event subscriptions survive the restart", sub.get("result") and g is not None)
        ss, _, _ = await sandbox_call(port, key, "server_status")
        check("server_status shows the deployed release", ss["this_process"]["release"] == rid1
              and ss["deployed_release"] == rid1 and ss["changed_since_deploy"] == [], ss.get("changed_since_deploy"))
        j2, _, _ = await sandbox_call(port, key, "start_session", project=str(WORK / "projB"), prompt="SLEEP:3 from release")
        await sandbox_wait(port, key, j2["job_id"], ("running", "completed"))
        rp = dbq_at(S, "SELECT runner_pid FROM jobs WHERE job_id=?", j2["job_id"])[0]["runner_pid"]
        cmd = subprocess.run(["ps", "-o", "command=", "-p", str(rp)], capture_output=True, text=True).stdout
        check("job runners start from the deployed copy, not the files being edited", f"releases/{rid1}/jobs.py" in cmd, cmd)
        await sandbox_wait(port, key, j2["job_id"], ("completed",))

        good = (S / "server.py").read_text()
        (S / "server.py").write_text(good + "\ndef broken(:\n")
        code, out = deploy_cli(S, senv, "release", "--skip-tests")
        check("code that doesn't compile is refused; nothing changes", code == 1 and "compile" in out
              and (S / "releases" / "current").read_text().strip() == rid1 and live_json(S).get("pid") == pid0, out[-300:])
        ss, _, _ = await sandbox_call(port, key, "server_status")
        check("server_status lists the edited file and the failed deploy", "server.py" in ss["changed_since_deploy"]
              and ss["last_deploy"]["state"] == "failed", ss.get("last_deploy", {}).get("state"))
        (S / "server.py").write_text(good.replace("\ndef main() -> None:", "\nraise SystemExit('broken on purpose')\n\n\ndef main() -> None:", 1))
        code, out = deploy_cli(S, senv, "release", "--skip-tests")
        check("code that doesn't start is caught by the trial server; nothing changes", code == 1 and "trial server" in out
              and (S / "releases" / "current").read_text().strip() == rid1 and live_json(S).get("pid") == pid0, out[-300:])

        jl, _, _ = await sandbox_call(port, key, "start_session", project=str(WORK / "projB"), prompt="SLEEP:45 survives a rollback")
        await sandbox_wait(port, key, jl["job_id"], ("running",))
        (S / "server.py").write_text(good.replace("\ndef main() -> None:", "\nif not os.environ.get('CSM_DEPLOY_SMOKE'):\n"
                                                  "    raise SystemExit('fails only when live')\n\n\ndef main() -> None:", 1))
        code, out = deploy_cli(S, senv, "release", "--skip-tests")
        lj = live_json(S)
        check("a release that fails when live is rolled back automatically", code == 1 and "rollback" in out
              and (S / "releases" / "current").read_text().strip() == rid1 and lj.get("release") == rid1, out[-500:])
        ss, _, err = await sandbox_call(port, key, "server_status")
        check("after the rollback the server answers on the same address", ss and ss["this_process"]["release"] == rid1
              and ss["last_deploy"]["state"] == "rolled_back", err or ss.get("last_deploy", {}).get("state"))
        st, _, _ = await sandbox_call(port, key, "get_job_status", job_id=jl["job_id"])
        check("a job running during the failed deploy and rollback keeps running", st["status"] == "running", st["status"])
        (S / "server.py").write_text(good + "\n# second release\n")
        code, out = deploy_cli(S, senv, "release", "--skip-tests", "--note", "second")
        rid2 = (S / "releases" / "current").read_text().strip()
        code2, out2 = deploy_cli(S, senv, "rollback")
        lj = live_json(S)
        check("rollback goes back to the previous good release (skipping the failed one)", code == 0 and code2 == 0
              and rid2 != rid1 and (S / "releases" / "current").read_text().strip() == rid1 and lj.get("release") == rid1,
              out2[-300:])
        st = await sandbox_wait(port, key, jl["job_id"], ("completed", "failed", "interrupted"), timeout=60)
        check("that job still completes", st.get("status") == "completed", st.get("status"))

        # through MCP, as ChatGPT would: deploy_server, then rollback_server. One initialize, then plain calls
        # that keep working across the restarts (stateless HTTP: there's no session for a restart to lose).
        def tool(name, **a):
            try:
                code_, r_ = rpc("tools/call", {"name": name, "arguments": a}, port=port, key=key, raw_id=7)
            except Exception as e:  # noqa: BLE001  (connection refused while the server restarts)
                return None, f"{type(e).__name__}"
            if not r_:
                return None, f"HTTP {code_}"
            res = r_.get("result") or {}
            if "error" in r_ or res.get("isError"):
                return None, json.dumps(r_)[:400]
            sc = res.get("structuredContent")
            return (sc.get("result", sc) if isinstance(sc, dict) else json.loads(res["content"][0]["text"])), None

        async def outcome(deploy_id, timeout=150):
            end_, last_, ss_ = time.time() + timeout, {}, {}
            while time.time() < end_:
                await asyncio.sleep(2)
                ss_, e_ = tool("server_status")
                if not ss_:
                    continue
                last_ = ss_.get("last_deploy") or {}
                if last_.get("id") == deploy_id and last_.get("state") != "running":
                    break
            return last_, ss_ or {}

        code, init = rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                        "clientInfo": {"name": "chatgpt-like", "version": "1"}}, port=port, key=key)
        check("the server keeps no MCP session (stateless HTTP)", code == 200 and init.get("result"), code)
        d, err = tool("deploy_server", run_tests=False, note="from ChatGPT")
        check("deploy_server starts a deploy in the background", d and d["deploy_id"].startswith("dep_"), err or d)
        last, ss = await outcome(d["deploy_id"])
        check("calls work across the restart without a new initialize, and show the outcome", last.get("state") == "ok"
              and ss["this_process"]["release"] == last.get("release"), last.get("state"))
        d2, err = tool("deploy_server", run_tests=False)
        _, err2 = tool("deploy_server", run_tests=False)
        check("only one deploy runs at a time", err2 and "still running" in err2, err2)
        last, ss = await outcome(d2["deploy_id"])
        before = ss["this_process"]["release"]
        rb, err = tool("rollback_server")
        last, ss = await outcome((rb or {}).get("deploy_id"))
        check("rollback_server goes back one release", rb and last.get("state") == "ok"
              and ss["this_process"]["release"] != before, err or last.get("state"))
        acts = {r_["action"] for r_ in dbq_at(S, "SELECT action FROM audit")}
        check("deploys and rollbacks are in the audit log", {"deploy_ok", "deploy_failed", "deploy_rolled_back",
                                                             "rollback_ok"} <= acts, acts)
    finally:
        # a deploy still in flight could start the server again: stop it first, then anything left from the sandbox
        try:
            dl = json.loads((S / "data" / "deploys" / ((S / "data" / "deploys" / "last").read_text().strip() + ".json")).read_text())
            if dl.get("state") == "running" and dl.get("pid"):
                os.kill(int(dl["pid"]), signal.SIGTERM)
        except (OSError, ValueError):
            pass
        time.sleep(1)
        ps_out = subprocess.run(["ps", "-axo", "pid=,command="], capture_output=True, text=True).stdout
        left = [int(ln.split(None, 1)[0]) for ln in ps_out.splitlines() if str(S) in ln and ln.split(None, 1)[0].isdigit()]
        pid = live_json(S).get("pid")
        for p_ in {pid, first.pid, *left}:
            if p_:
                try:
                    os.killpg(p_, signal.SIGTERM)
                except OSError:
                    try:
                        os.kill(p_, signal.SIGTERM)
                    except OSError:
                        pass


def dbq_at(S, sql, *a):
    con = sqlite3.connect(S / "data" / "jobs.sqlite3")
    con.row_factory = sqlite3.Row
    try:
        return con.execute(sql, a).fetchall()
    finally:
        con.close()


async def phase_restart_events(c: Client, s, ev):
    j, _, _ = await c.call("send_prompt", session=ALPHA, prompt="after the restart")
    await c.wait(j["job_id"], ("completed",))
    g = await got_event("job.completed", j["job_id"])
    check("subscriptions persist across a server restart", g is not None and g["sub"] == ev["sub"])


async def main():
    # CSM_TEST_PART=main or deploy runs one half, so both can run at the same time; unset runs everything
    part = os.environ.get("CSM_TEST_PART", "all")
    if part in ("all", "main"):
        await main_part()
    try:
        if part in ("all", "deploy"):
            await phase_deploy()
    finally:
        hook_srv.shutdown()
        recv_srv.shutdown()
    failed = [l for l, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed" + (f"; FAILED: {failed}" if failed else ""))
    print("test folder:", T)


async def main_part():
    start_server()
    try:
        await with_client(phase1)
        await with_client(phase_desktop)
        await with_client(phase_steer)
        ev = await with_client(phase_events)
        await with_client(phase_permissions)
        await with_client(phase_modes)
        await with_client(phase_defaults)
        await with_client(phase_cowork)
        job = await with_client(phase_restart_start)
        stop_server()
        time.sleep(2)
        start_server()
        await with_client(lambda c, s: phase_restart_check(c, s, job))
        await with_client(lambda c, s: phase_restart_events(c, s, ev))
        # token never leaks in job output
        blob = json.dumps([dict(r) for r in dbq("SELECT * FROM events")]) + (DATA / "audit.log").read_text()
        check("server token absent from stored events and audit", TOKEN not in blob)
    finally:
        stop_server()


asyncio.run(main())
