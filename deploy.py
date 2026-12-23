#!/usr/bin/env python3
"""Deploy this MCP server safely: check the code, save it as a release, restart into it, roll back if needed.

  .venv/bin/python deploy.py release [--skip-tests] [--note TEXT]   check, test, switch, restart, verify
  .venv/bin/python deploy.py rollback [RELEASE]                     go back to the previous (or a given) release
  .venv/bin/python deploy.py status                                 what runs now and what changed since

The server runs a copy of the code (releases/<id>/), never the files being edited, so edits here
take effect only when deployed, and job runners always start from the deployed copy. A release
is switched to only after its code compiles, the test suite passes and a trial server started
from it answers MCP requests. The live server then restarts in place (same process and Terminal
window); running Claude jobs keep going, since they run in their own processes. If the new
release doesn't come up healthy, the previous one is restored and started again.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import CODE_DIR, HERE, iso  # noqa: E402  (HERE is the project folder, also for a release's copy)
import jobs  # noqa: E402

RELEASES = HERE / "releases"
DEPLOY_DIR = jobs.DATA_DIR / "deploys"
KEEP = 10
PY = sys.executable
START_COMMAND = os.environ.get("CSM_START_COMMAND") or f"open {json.dumps(str(HERE / '1 Setup and Start.command'))}"
TEST_TIMEOUT = int(os.environ.get("CSM_DEPLOY_TEST_TIMEOUT", "1500"))
REQUIRED_TOOLS = {"send_prompt", "start_session", "get_job_status", "get_job_progress", "get_job_result",
                  "list_jobs", "cancel_job", "respond_to_approval", "open_in_desktop", "search_sessions",
                  "read_session", "session_sources", "server_status", "deploy_server", "rollback_server",
                  "project_permissions"}


# ------------------------------------------------------------------ files ---

def code_files(root: Path = HERE) -> list[Path]:
    files = [p for p in sorted(root.glob("*.py")) if p.name != "launch.py" and "_backup" not in p.name]
    req = root / "requirements.txt"
    return files + ([req] if req.exists() else [])


def _digest(files: list[Path]) -> str:
    h = hashlib.sha256()
    for f in files:
        h.update(f.name.encode() + b"\0" + f.read_bytes() + b"\0")
    return h.hexdigest()


def current() -> Optional[str]:
    try:
        rid = (RELEASES / "current").read_text().strip()
    except OSError:
        return None
    return rid if rid and (RELEASES / rid / "server.py").is_file() else None


def history() -> list[dict]:
    try:
        return json.loads((RELEASES / "history.json").read_text())
    except (OSError, ValueError):
        return []


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


def _set_current(rid: Optional[str]) -> None:
    if rid:
        _write(RELEASES / "current", rid + "\n")
    else:
        (RELEASES / "current").unlink(missing_ok=True)


def _previous(before: Optional[str]) -> Optional[str]:
    """The newest release deployed before `before` that still exists."""
    seen = False
    for h in reversed(history()):
        if h["release"] == before:
            seen = True
            continue
        if (seen or before is None) and (RELEASES / h["release"] / "server.py").is_file() and h.get("outcome") != "failed":
            return h["release"]
    return None


def changed_files() -> list[str]:
    """Files in the working copy that differ from the deployed release."""
    rid = current()
    if rid is None:
        return ["(nothing deployed yet)"]
    out = []
    here = {p.name: p for p in code_files(HERE)}
    there = {p.name: p for p in code_files(RELEASES / rid)}
    for name in sorted(set(here) | set(there)):
        a, b = here.get(name), there.get(name)
        if a is None:
            out.append(f"{name} (removed)")
        elif b is None:
            out.append(f"{name} (new)")
        elif a.read_bytes() != b.read_bytes():
            out.append(name)
    return out


# ---------------------------------------------------------------- servers ---

def _token() -> str:
    return os.environ.get("CSM_TOKEN") or jobs.read_secret_file(HERE / ".token")


def live_info() -> dict:
    try:
        info = json.loads((jobs.DATA_DIR / "server.json").read_text())
    except (OSError, ValueError):
        info = {}
    pid = info.get("pid")
    alive = False
    if pid:
        try:
            cmd = subprocess.run(["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True,
                                 timeout=10).stdout
            alive = "server.py" in cmd or "launch.py" in cmd
        except (OSError, subprocess.SubprocessError):
            alive = False
    info["alive"] = alive
    info.setdefault("port", int(os.environ.get("CSM_PORT", "8765")))
    if not alive:
        try:
            out = subprocess.run(["lsof", "-nP", f"-iTCP:{info['port']}", "-sTCP:LISTEN", "-t"], capture_output=True,
                                 text=True, timeout=10).stdout.split()
            if out:
                info.update(pid=int(out[0]), alive=True, release=info.get("release") or "unknown (started before "
                            "releases existed)")
        except (OSError, subprocess.SubprocessError, ValueError):
            pass
    return info


def _rpc(port: int, token: str, method: str, params: Optional[dict] = None, session: Optional[str] = None,
         timeout: float = 20) -> tuple[Any, Optional[str]]:
    body = {"jsonrpc": "2.0", "method": method}
    if not method.startswith("notifications/"):
        body["id"] = secrets.randbelow(10**9)
    if params is not None:
        body["params"] = params
    headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream",
               "MCP-Protocol-Version": "2025-06-18"}
    if session:
        headers["Mcp-Session-Id"] = session
    req = urllib.request.Request(f"http://127.0.0.1:{port}/mcp?key={token}", data=json.dumps(body).encode(),
                                 headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        sid = r.headers.get("mcp-session-id") or session
        raw = r.read().decode()
    if not raw.strip():
        return None, sid
    if raw.lstrip().startswith("{"):
        msg = json.loads(raw)
    else:
        datas = [ln[5:].strip() for ln in raw.splitlines() if ln.startswith("data:")]
        msg = json.loads(datas[-1]) if datas else {}
    if "error" in msg:
        raise RuntimeError(f"{method}: {msg['error'].get('message')}")
    return msg.get("result"), sid


def check_server(port: int, token: str) -> dict:
    """Ask a running server the questions ChatGPT would: handshake, tools, a tool call, events."""
    out: dict[str, Any] = {"ok": False}
    try:
        init, sid = _rpc(port, token, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                                     "clientInfo": {"name": "deploy-check", "version": "1"}})
        if sid:
            _rpc(port, token, "notifications/initialized", session=sid)
        caps = (init or {}).get("capabilities") or {}
        tools, _ = _rpc(port, token, "tools/list", {}, session=sid)
        names = sorted(t["name"] for t in (tools or {}).get("tools", []))
        missing = sorted(REQUIRED_TOOLS - set(names))
        info, _ = _rpc(port, token, "tools/call", {"name": "session_sources", "arguments": {}}, session=sid, timeout=60)
        if (info or {}).get("isError"):
            raise RuntimeError("session_sources returned an error")
        ev, _ = _rpc(port, token, "events/list", {}, session=sid)
        out.update(tools=len(names), events=len((ev or {}).get("events", [])), events_capability="events" in caps,
                   missing_tools=missing)
        out["ok"] = not missing and "events" in caps and out["events"] > 0
        if not out["ok"]:
            out["error"] = f"missing tools {missing}" if missing else "events aren't offered"
    except Exception as e:  # noqa: BLE001
        out["error"] = f"{type(e).__name__}: {e}"
    return out


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_port(port: int, seconds: float, proc: Optional[subprocess.Popen] = None) -> bool:
    end = time.time() + seconds
    while time.time() < end:
        if proc is not None and proc.poll() is not None:
            return False
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return True
        except OSError:
            time.sleep(0.3)
    return False


def smoke(release_dir: Path) -> dict:
    """Start a trial server from the release, on a spare port with an empty job store, and check it."""
    port, token = _free_port(), secrets.token_urlsafe(32)
    tmp = Path(tempfile.mkdtemp(prefix="csm-smoke-"))
    env = {k: v for k, v in os.environ.items() if not k.startswith("CSM_")}
    env.update(CSM_HOME=str(HERE), CSM_RELEASE=release_dir.name, CSM_DATA_DIR=str(tmp / "data"),
               CSM_PORT=str(port), CSM_TOKEN=token, CSM_ALLOW_WRITE="1", CSM_KEEP_AWAKE="0",
               CSM_DEPLOY_SMOKE="1", CSM_OPEN_IN_DESKTOP="never")
    log = open(tmp / "server.log", "wb")
    proc = subprocess.Popen([PY, str(release_dir / "server.py")], cwd=str(HERE), env=env, stdout=log, stderr=log,
                            start_new_session=True)
    try:
        if not _wait_port(port, 60, proc):
            res = {"ok": False, "error": "the trial server didn't start"}
        else:
            res = check_server(port, token)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
    if not res["ok"]:
        res["log_tail"] = (tmp / "server.log").read_text(errors="replace")[-2000:]
    shutil.rmtree(tmp, ignore_errors=True)
    return res


def _start_live() -> None:
    subprocess.Popen(START_COMMAND, shell=True, cwd=str(HERE), stdin=subprocess.DEVNULL,
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)


HEALTH_TIMEOUT = float(os.environ.get("CSM_DEPLOY_HEALTH_TIMEOUT", "90"))


def restart_live(expect: Optional[str], timeout: float = HEALTH_TIMEOUT) -> dict:
    """Restart the live server into the current release and wait until it answers properly."""
    t0 = time.time()
    info = live_info()
    started_fresh = False
    if info["alive"]:
        os.kill(info["pid"], signal.SIGHUP)   # the server finishes open requests, then re-runs launch.py
    else:
        _start_live()
        started_fresh = True
    token = _token()
    end = t0 + timeout
    last: dict[str, Any] = {"ok": False, "error": "the server didn't come back"}
    while time.time() < end:
        time.sleep(1)
        now = live_info()
        if not now["alive"]:
            if not started_fresh and time.time() - t0 > 8:
                _start_live()     # it stopped instead of restarting (an old version, or a crash)
                started_fresh = True
            continue
        if now.get("started_at", 0) < t0 or (expect and now.get("release") != expect):
            continue
        if not _wait_port(now["port"], 10):
            continue
        last = check_server(now["port"], token)
        last.update(pid=now["pid"], release=now.get("release"), restarted_in_place=not started_fresh)
        if last["ok"]:
            return last
    return last


# ---------------------------------------------------------------- records ---

class Record:
    def __init__(self, action: str, deploy_id: Optional[str] = None):
        self.id = deploy_id or f"dep_{time.strftime('%Y%m%d-%H%M%S')}_{secrets.token_hex(2)}"
        self.d: dict[str, Any] = {"id": self.id, "action": action, "state": "running", "started_at": iso(time.time()),
                                  "pid": os.getpid(), "steps": []}
        self.save()

    def step(self, name: str, ok: bool, detail: Any = None) -> None:
        self.d["steps"].append({k: v for k, v in {"at": iso(time.time()), "step": name, "ok": ok,
                                                   "detail": detail}.items() if v is not None})
        print(f"[{'ok' if ok else 'FAILED'}] {name}" + (f": {detail}" if detail is not None else ""), flush=True)
        self.save()

    def done(self, state: str, **extra: Any) -> None:
        self.d.update(state=state, finished_at=iso(time.time()), **extra)
        self.save()
        try:
            jobs.audit(jobs.db(), f"{self.d['action']}_{state}", None, None, deploy=self.id,
                       release=self.d.get("release"), previous=self.d.get("previous"), note=self.d.get("note"))
        except Exception:  # noqa: BLE001
            pass

    def save(self) -> None:
        _write(DEPLOY_DIR / f"{self.id}.json", json.dumps(self.d, indent=2))
        _write(DEPLOY_DIR / "last", self.id + "\n")


def last_record() -> Optional[dict]:
    try:
        rid = (DEPLOY_DIR / "last").read_text().strip()
        return json.loads((DEPLOY_DIR / f"{rid}.json").read_text())
    except (OSError, ValueError):
        return None


class _Lock:
    def __enter__(self):
        DEPLOY_DIR.mkdir(parents=True, exist_ok=True)
        self.f = open(DEPLOY_DIR / "lock", "w")
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise SystemExit("Another deploy or rollback is running; wait for it to finish.") from None
        return self

    def __exit__(self, *a):
        fcntl.flock(self.f, fcntl.LOCK_UN)
        self.f.close()


# ---------------------------------------------------------------- actions ---

def run_tests() -> tuple[bool, str]:
    suite = HERE / "tests" / "jobs_e2e.py"
    if not suite.exists():
        return False, "tests/jobs_e2e.py is missing"
    env = {k: v for k, v in os.environ.items() if not k.startswith("CSM_")}
    try:
        r = subprocess.run([PY, str(suite)], cwd=str(HERE), env=env, capture_output=True, text=True,
                           timeout=TEST_TIMEOUT)
    except subprocess.TimeoutExpired:
        return False, f"the tests took longer than {TEST_TIMEOUT}s"
    out = r.stdout + r.stderr
    m = re.search(r"(\d+)/(\d+) passed", out)
    if not m:
        return False, "the tests didn't finish: " + out[-600:]
    fails = [ln for ln in out.splitlines() if ln.startswith("FAIL")]
    ok = m.group(1) == m.group(2)
    return ok, f"{m.group(1)}/{m.group(2)} passed" + ("" if ok else "; " + " | ".join(fails)[:800])


def _prune() -> None:
    keep = {h["release"] for h in history()[-KEEP:]} | {current(), _previous(current())}
    for d in RELEASES.iterdir() if RELEASES.exists() else []:
        if d.is_dir() and d.name not in keep and re.match(r"^\d{8}-\d{6}-", d.name):
            shutil.rmtree(d, ignore_errors=True)


def release(skip_tests: bool, note: Optional[str], deploy_id: Optional[str] = None) -> int:
    with _Lock():
        rec = Record("deploy", deploy_id)
        rec.d["note"] = note
        files = code_files(HERE)
        for f in files:
            if f.suffix == ".py":
                try:
                    compile(f.read_text(), str(f), "exec")
                except SyntaxError as e:
                    rec.step("compile", False, f"{f.name} line {e.lineno}: {e.msg}")
                    rec.done("failed", error="The code doesn't compile; nothing was changed.")
                    return 1
        rec.step("compile", True, f"{len(files)} files")
        if skip_tests:
            rec.step("tests", True, "skipped on request")
            tests = "skipped"
        else:
            ok, tests = run_tests()
            rec.step("tests", ok, tests)
            if not ok:
                rec.done("failed", error="The tests didn't pass; nothing was changed.")
                return 1
        rid = f"{time.strftime('%Y%m%d-%H%M%S')}-{_digest(files)[:8]}"
        target = RELEASES / rid
        tmp = RELEASES / f".{rid}.tmp"
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.mkdir(parents=True)
        for f in files:
            shutil.copy2(f, tmp / f.name)
        os.replace(tmp, target)
        rec.d["release"] = rid
        rec.step("snapshot", True, rid)
        res = smoke(target)
        rec.step("trial server", res["ok"], {k: v for k, v in res.items() if k != "ok"})
        if not res["ok"]:
            shutil.rmtree(target, ignore_errors=True)
            rec.done("failed", error="A trial server from the new code didn't work; nothing was changed.")
            return 1
        prev = current()
        rec.d["previous"] = prev
        _set_current(rid)
        hist = history() + [{"release": rid, "at": iso(time.time()), "note": note, "tests": tests,
                             "previous": prev, "deploy": rec.id}]
        _write(RELEASES / "history.json", json.dumps(hist, indent=2))
        health = restart_live(rid)
        rec.step("restart and check", health["ok"], health)
        if health["ok"]:
            _prune()
            rec.done("ok")
            print(f"Deployed {rid}.")
            return 0
        # roll back
        _set_current(prev)
        hist[-1]["outcome"] = "failed"
        _write(RELEASES / "history.json", json.dumps(hist, indent=2))
        back = restart_live(prev)
        rec.step("rollback to " + (prev or "the working copy"), back["ok"], back)
        rec.done("rolled_back" if back["ok"] else "failed",
                 error="The new release didn't come up healthy, so the previous one was restored."
                 if back["ok"] else "The new release failed and so did restarting the previous one. "
                                    "Start the server with '1 Setup and Start.command'.")
        return 1


def rollback(target: Optional[str], deploy_id: Optional[str] = None) -> int:
    with _Lock():
        rec = Record("rollback", deploy_id)
        cur = current()
        target = target or _previous(cur)
        rec.d.update(release=target, previous=cur)
        if not target or not (RELEASES / target / "server.py").is_file():
            rec.step("find release", False, "no earlier release to go back to")
            rec.done("failed", error="There is no earlier release to go back to.")
            return 1
        _set_current(target)
        _write(RELEASES / "history.json", json.dumps(history() + [{"release": target, "at": iso(time.time()),
                                                                   "note": f"rollback from {cur}", "previous": cur,
                                                                   "deploy": rec.id}], indent=2))
        health = restart_live(target)
        rec.step("restart and check", health["ok"], health)
        if health["ok"]:
            rec.done("ok")
            print(f"Rolled back to {target}.")
            return 0
        _set_current(cur)
        back = restart_live(cur)
        rec.step("restore " + str(cur), back["ok"], back)
        rec.done("failed", error=f"{target} didn't come up healthy; {cur} was restored." if back["ok"] else
                 "Neither release came up. Start the server with '1 Setup and Start.command'.")
        return 1


def status() -> dict:
    live = live_info()
    hist = history()
    cur = current()
    return {
        "live_server": {k: live.get(k) for k in ("alive", "pid", "port", "release")}
                       | {"started_at": iso(live["started_at"]) if live.get("started_at") else None},
        "deployed_release": cur,
        "previous_release": _previous(cur),
        "recent_releases": hist[-5:],
        "changed_since_deploy": changed_files(),
        "last_deploy": last_record(),
    }


def spawn(action: str, args: list[str]) -> dict:
    """Run a deploy or rollback in its own process (it restarts the server that started it)."""
    did = f"dep_{time.strftime('%Y%m%d-%H%M%S')}_{secrets.token_hex(2)}"
    DEPLOY_DIR.mkdir(parents=True, exist_ok=True)
    log = open(DEPLOY_DIR / f"{did}.log", "ab")
    env = {**os.environ, "CSM_HOME": str(HERE)}
    # recorded as running before it starts, so a second request can't slip in meanwhile
    pre = {"id": did, "action": "deploy" if action == "release" else action, "state": "running",
           "started_at": iso(time.time()), "steps": []}
    _write(DEPLOY_DIR / f"{did}.json", json.dumps(pre, indent=2))
    _write(DEPLOY_DIR / "last", did + "\n")
    p = subprocess.Popen([PY, str(CODE_DIR / "deploy.py"), action, "--id", did, *args], cwd=str(HERE), env=env,
                         stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
    pre["pid"] = p.pid
    _write(DEPLOY_DIR / f"{did}.json", json.dumps(pre, indent=2))
    return {"deploy_id": did, "action": action}


def main() -> int:
    ap = argparse.ArgumentParser(prog="deploy.py", description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("release")
    r.add_argument("--skip-tests", action="store_true")
    r.add_argument("--note")
    r.add_argument("--id")
    b = sub.add_parser("rollback")
    b.add_argument("release", nargs="?")
    b.add_argument("--id")
    sub.add_parser("status")
    a = ap.parse_args()
    if a.cmd == "release":
        return release(a.skip_tests, a.note, a.id)
    if a.cmd == "rollback":
        return rollback(a.release, a.id)
    print(json.dumps(status(), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
