#!/usr/bin/env python3
"""
Background jobs for Longleash: send prompts to Claude Code sessions without
holding an MCP request open.

How it works
  - submit() stores a job in SQLite (data/jobs.sqlite3) and returns at once.
  - dispatch() starts queued jobs: one at a time per session, up to
    CSM_MAX_CONCURRENT_JOBS overall, and never on a session that a Claude Desktop
    window or terminal currently has open.
  - Each job runs in its own detached runner process (`python jobs.py run <job_id>`),
    so it keeps going if ChatGPT disconnects or the MCP server restarts.
  - The runner talks to Claude Code over its stream-json protocol. Permission prompts
    arrive as control requests; they are stored as approvals, notified, and answered
    only by respond_to_approval (or denied after CSM_APPROVAL_TIMEOUT).
  - reconcile() marks jobs whose runner died as interrupted. Nothing is re-run
    automatically, so finished actions are never repeated.
"""

from __future__ import annotations

import calendar
import glob
import hashlib
import hmac
import json
import os
import queue
import re
import secrets
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.request
import uuid as uuidlib
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, NoReturn, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import CODE_DIR, HERE, OAUTH_TOKEN_FILE, clip, iso, read_secret_file, redact, tls_context  # noqa: E402

# ---------------------------------------------------------------- settings ---

DATA_DIR = Path(os.environ.get("CSM_DATA_DIR", str(HERE / "data"))).expanduser()
DB_PATH = DATA_DIR / "jobs.sqlite3"
LOG_DIR = DATA_DIR / "logs"
AUDIT_LOG = DATA_DIR / "audit.log"
GRANTS_FILE = DATA_DIR / "grants.json"   # project folders you approved on this Mac (jobs.py grant)
DEFAULTS_FILE = DATA_DIR / "defaults.json"   # default permission mode, model and effort (set_defaults, jobs.py defaults)
CLAUDE_HOME = Path(os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude"))).expanduser()
# A copy of a session (fork) or a new session made by a job: open it in Claude Desktop when the job ends
OPEN_IN_DESKTOP = os.environ.get("CSM_OPEN_IN_DESKTOP", "when_done").strip() or "when_done"   # when_done | never
OPEN_COMMAND = os.environ.get("CSM_OPEN_COMMAND", "open")
DESKTOP_DIR = Path(os.environ.get(
    "CSM_DESKTOP_DIR", str(Path.home() / "Library" / "Application Support" / "Claude"))).expanduser()

MAX_CONCURRENT = max(1, int(os.environ.get("CSM_MAX_CONCURRENT_JOBS", "3")))
JOB_TIMEOUT = int(os.environ.get("CSM_JOB_TIMEOUT", str(4 * 3600)))
APPROVAL_TIMEOUT = int(os.environ.get("CSM_APPROVAL_TIMEOUT", "3600"))
DUPLICATE_WINDOW = int(os.environ.get("CSM_DUPLICATE_WINDOW", "600"))
MAX_BUDGET_USD = os.environ.get("CSM_MAX_BUDGET_USD", "").strip()
ENV_MODE = os.environ.get("CSM_PERMISSION_MODE", "").strip()
DEFAULT_MODE = ENV_MODE or "default"
ALLOWED_MODES = [m.strip() for m in os.environ.get(
    "CSM_ALLOWED_PERMISSION_MODES", "default,auto,acceptEdits,plan,dontAsk").split(",") if m.strip()]
# Claude's apps call the default mode "Manual", and Claude Code accepts both names
MODE_ALIASES = {"manual": "default"}
# --effort levels; Claude's apps call xhigh "Extra"
EFFORT_LEVELS = ("low", "medium", "high", "xhigh", "max")
EFFORT_ALIASES = {"extra": "xhigh", "extra-high": "xhigh", "x-high": "xhigh", "maximum": "max"}


MODEL_ALIASES = ("opus", "sonnet", "haiku", "fable", "opusplan")
MODEL_RE = re.compile(r"^claude-[a-z0-9.\-]+$")


def normalize_model(model: Optional[str]) -> Optional[str]:
    """A model as Claude Code's --model takes it: an alias (opus, fable, sonnet, haiku), a full id
    (claude-opus-5-5) or a name as the Claude apps show it ("Opus 5.5"). None when none was given;
    ValueError for anything else, rather than quietly running on another model."""
    m = (model or "").strip().lower()
    if not m or m == "default":
        return None
    suffix = ""
    if m.endswith("[1m]"):
        m, suffix = m[:-4].strip(), "[1m]"
    m = re.sub(r"[\s_.]+", "-", m)
    if m in MODEL_ALIASES or (m.startswith("claude-") and MODEL_RE.match(m)):
        return m + suffix
    if re.fullmatch(r"(opus|sonnet|haiku|fable)-\d+(-\d+)*", m):
        return f"claude-{m}{suffix}"
    raise ValueError(f"Unknown model {model!r}. Use an alias (opus, fable, sonnet, haiku), a full model id such as "
                     "claude-opus-5-5, or leave it out for the session's own model.")


def normalize_mode(mode: Optional[str]) -> Optional[str]:
    m = (mode or "").strip()
    return MODE_ALIASES.get(m.lower(), m) if m else None


def normalize_effort(effort: Optional[str]) -> Optional[str]:
    """None for no effort given (Claude Code's own setting applies); ValueError for an unknown level."""
    e = re.sub(r"[\s_]+", "-", (effort or "").strip().lower())
    if not e or e == "default":
        return None
    e = EFFORT_ALIASES.get(e, e)
    if e not in EFFORT_LEVELS:
        raise ValueError(f"effort must be one of: low, medium, high, xhigh (also called extra), max. Got {effort!r}.")
    return e
REMOTE_APPROVALS = os.environ.get("CSM_REMOTE_APPROVALS", "1") != "0"
KEEP_AWAKE = os.environ.get("CSM_KEEP_AWAKE", "1") != "0"
SLACK_URL = os.environ.get("CSM_SLACK_WEBHOOK_URL", "").strip()
WEBHOOK_URL = os.environ.get("CSM_WEBHOOK_URL", "").strip()
WEBHOOK_SECRET = os.environ.get("CSM_WEBHOOK_SECRET", "").strip()
NOTIFY_EVENTS = {e.strip() for e in os.environ.get(
    "CSM_NOTIFY_EVENTS", "completed,failed,waiting_for_approval,interrupted").split(",") if e.strip()}
ACTIVE_WINDOW = 120          # a transcript written this recently is in use by something
EVENT_CLIP = 4000            # chars kept per progress event
TOOL_CLIP = 1500

ACTIVE = ("starting", "running", "waiting_for_approval")
FINAL = ("completed", "failed", "cancelled", "interrupted")
STATUSES = ("queued",) + ACTIVE + FINAL
EDIT_TOOLS = {"Edit", "Write", "MultiEdit", "NotebookEdit"}
# Environment variables of the parent that must not reach Claude (secrets of this server,
# and markers that would make Claude think it is nested inside another Claude session).
_STRIP_ENV = {"CLAUDECODE", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CODE_SSE_PORT", "CLAUDE_AGENT_SDK_VERSION",
              "CLAUDE_CODE_EXECPATH"}

# ---------------------------------------------------------------- database ---

_SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    waiting_reason TEXT,
    session_id TEXT NOT NULL,
    session_name TEXT,
    project TEXT NOT NULL,
    prompt TEXT NOT NULL,
    prompt_hash TEXT NOT NULL,
    idempotency_key TEXT UNIQUE,
    permission_mode TEXT NOT NULL,
    model TEXT,
    effort TEXT,
    options TEXT,
    created_at REAL NOT NULL,
    dispatched_at REAL,
    started_at REAL,
    finished_at REAL,
    heartbeat_at REAL,
    runner_pid INTEGER,
    claude_pid INTEGER,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    result_text TEXT,
    result_session_id TEXT,
    error TEXT,
    cost_usd REAL,
    session_cost_usd REAL,
    num_turns INTEGER,
    duration_ms INTEGER,
    tool_calls INTEGER NOT NULL DEFAULT 0,
    files_changed TEXT,
    last_progress TEXT,
    last_progress_at REAL,
    event_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS jobs_status ON jobs(status, created_at);
CREATE INDEX IF NOT EXISTS jobs_session ON jobs(session_id, created_at);
CREATE INDEX IF NOT EXISTS jobs_hash ON jobs(prompt_hash, created_at);
CREATE TABLE IF NOT EXISTS events (
    job_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    at REAL NOT NULL,
    kind TEXT NOT NULL,
    text TEXT NOT NULL,
    PRIMARY KEY (job_id, seq)
);
CREATE TABLE IF NOT EXISTS approvals (
    approval_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    tool_name TEXT,
    request TEXT,
    reason TEXT,
    status TEXT NOT NULL,
    created_at REAL NOT NULL,
    decided_at REAL,
    decision_note TEXT,
    decided_via TEXT,
    delivered_at REAL
);
CREATE INDEX IF NOT EXISTS approvals_job ON approvals(job_id, status);
CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at REAL NOT NULL,
    action TEXT NOT NULL,
    job_id TEXT,
    session_id TEXT,
    detail TEXT
);
CREATE TABLE IF NOT EXISTS job_messages (
    message_id TEXT PRIMARY KEY,
    job_id TEXT,
    session_id TEXT,
    seq INTEGER NOT NULL DEFAULT 0,
    mode TEXT NOT NULL,
    text TEXT NOT NULL,
    uuid TEXT NOT NULL,
    client_key TEXT,
    state TEXT NOT NULL,
    created_at REAL NOT NULL,
    sent_at REAL,
    interrupted_at REAL,
    delivered_at REAL,
    acknowledged_at REAL,
    closed_at REAL,
    delivered_how TEXT,
    detail TEXT,
    ack_text TEXT
);
CREATE INDEX IF NOT EXISTS job_messages_job ON job_messages(job_id, seq);
"""
_schema_ready = False
_local = threading.local()
_conns: dict[int, tuple[threading.Thread, sqlite3.Connection]] = {}
_conns_lock = threading.Lock()


def raise_file_limit(want: int = 4096) -> None:
    """Processes started from Terminal may open only 256 files; give the server and runners more room."""
    try:
        import resource

        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        target = want if hard == resource.RLIM_INFINITY else min(want, hard)
        if soft != resource.RLIM_INFINITY and soft < target:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    except (ImportError, ValueError, OSError):
        pass


def db() -> sqlite3.Connection:
    """This thread's connection, in autocommit mode; BEGIN IMMEDIATE is used where updates must be atomic.

    Connections are reused per thread: Python's sqlite3 connections hold a reference cycle
    (their statement cache), so short-lived ones are only freed by the garbage collector and
    pile up as open files in a mostly idle server.
    """
    global _schema_ready
    con = getattr(_local, "con", None)
    if con is not None:
        return con
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(DATA_DIR, 0o700)
    except OSError:
        pass
    # check_same_thread=False only so connections of finished threads can be closed below;
    # each connection is still used by its own thread alone.
    con = sqlite3.connect(DB_PATH, timeout=30, isolation_level=None, check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=30000")
    if not _schema_ready:
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript(_SCHEMA)
        _migrate(con)
        try:
            os.chmod(DB_PATH, 0o600)
        except OSError:
            pass
        _schema_ready = True
    with _conns_lock:
        for ident, (thread, old) in list(_conns.items()):
            if not thread.is_alive():
                try:
                    old.close()
                except sqlite3.Error:
                    pass
                del _conns[ident]
        _conns[threading.get_ident()] = (threading.current_thread(), con)
    _local.con = con
    return con


def close_all() -> None:
    """Close every thread's job store connection (before the server replaces itself with a new release)."""
    with _conns_lock:
        for ident, (_thread, con) in list(_conns.items()):
            try:
                con.close()
            except sqlite3.Error:
                pass
            del _conns[ident]
    _local.__dict__.pop("con", None)


_NEW_COLUMNS = {"session_cost_usd": "REAL", "desktop_state": "TEXT", "desktop_at": "REAL", "desktop_note": "TEXT",
                "runner_caps": "TEXT", "effort": "TEXT"}


def _migrate(con: sqlite3.Connection) -> None:
    """Bring a job store made by an earlier version up to date."""
    if all(c in {r[1] for r in con.execute("PRAGMA table_info(jobs)")} for c in _NEW_COLUMNS):
        return
    con.execute("BEGIN IMMEDIATE")
    try:
        have = {r[1] for r in con.execute("PRAGMA table_info(jobs)")}
        for col, kind in _NEW_COLUMNS.items():
            if col in have:
                continue
            con.execute(f"ALTER TABLE jobs ADD COLUMN {col} {kind}")
            if col == "session_cost_usd":
                # cost_usd used to hold Claude's running total for the whole session, which for a resumed
                # session includes all its earlier work. Only a new session's total is the job's own cost.
                con.execute("UPDATE jobs SET session_cost_usd=cost_usd, "
                            "cost_usd=CASE WHEN kind='start_session' THEN cost_usd END")
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def _costs(row: sqlite3.Row) -> dict:
    out = {"cost_usd": row["cost_usd"]}
    if row["session_cost_usd"] is not None and row["session_cost_usd"] != row["cost_usd"]:
        out["session_cost_usd"] = row["session_cost_usd"]
        if row["cost_usd"] is None:
            out["cost_note"] = ("Claude Code reports only a running total for a resumed session (session_cost_usd), "
                                "which includes all the earlier work in it. This job's own share isn't known.")
    return out


def _row(con: sqlite3.Connection, job_id: str) -> Optional[sqlite3.Row]:
    return con.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()


def job_row(job_id: str) -> sqlite3.Row:
    row = _row(db(), job_id)
    if row is None:
        raise LookupError(f"No job with id {job_id}. Call list_jobs to see recent jobs.")
    return row


def _opts(row: sqlite3.Row) -> dict:
    try:
        return json.loads(row["options"] or "{}")
    except (TypeError, ValueError):
        return {}


def _cut(text: str, n: int) -> str:
    text = str(text).strip()
    return text if len(text) <= n else text[: n - 1] + "…"


def add_event(con: sqlite3.Connection, job_id: str, kind: str, text: str, progress: bool = True) -> None:
    text = _cut(redact(text), EVENT_CLIP)
    now = time.time()
    con.execute("BEGIN IMMEDIATE")
    try:
        seq = con.execute("SELECT event_count FROM jobs WHERE job_id=?", (job_id,)).fetchone()[0] + 1
        con.execute("INSERT INTO events (job_id, seq, at, kind, text) VALUES (?,?,?,?,?)", (job_id, seq, now, kind, text))
        if progress:
            con.execute("UPDATE jobs SET event_count=?, last_progress=?, last_progress_at=? WHERE job_id=?",
                        (seq, clip(f"{kind}: {text}", 300), now, job_id))
        else:
            con.execute("UPDATE jobs SET event_count=? WHERE job_id=?", (seq, job_id))
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def audit(con: sqlite3.Connection, action: str, job_id: Optional[str], session_id: Optional[str], **detail: Any) -> None:
    detail = {k: (redact(v) if isinstance(v, str) else v) for k, v in detail.items() if v is not None}
    now = time.time()
    con.execute("INSERT INTO audit (at, action, job_id, session_id, detail) VALUES (?,?,?,?,?)",
                (now, action, job_id, session_id, json.dumps(detail, ensure_ascii=False)))
    try:
        with open(AUDIT_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps({"at": iso(now), "action": action, "job_id": job_id, "session_id": session_id,
                                **detail}, ensure_ascii=False) + "\n")
        os.chmod(AUDIT_LOG, 0o600)
    except OSError:
        pass


# ------------------------------------------------------------- claude CLI ---

_bin_cache: dict[str, Any] = {}


def _version_of(path: str) -> tuple:
    try:
        out = subprocess.run([path, "--version"], capture_output=True, text=True, timeout=15).stdout
    except (OSError, subprocess.SubprocessError):
        return ()
    m = re.search(r"(\d+)\.(\d+)\.(\d+)", out)
    return tuple(int(x) for x in m.groups()) if m else ()


def claude_bin() -> str:
    """CSM_CLAUDE_BIN, else the newest Claude Code found: on PATH or bundled with Claude Desktop."""
    if os.environ.get("CSM_CLAUDE_BIN"):
        return os.environ["CSM_CLAUDE_BIN"]
    hit = _bin_cache.get("bin")
    if hit and time.time() - hit[1] < 600 and os.path.exists(hit[0]):
        return hit[0]
    cands = [shutil.which("claude"),
             str(DESKTOP_DIR / "claude-code-fixed" / "a" / "claude.app" / "Contents" / "MacOS" / "claude"),
             *glob.glob(str(DESKTOP_DIR / "claude-code" / "*" / "*" / "claude.app" / "Contents" / "MacOS" / "claude"))]
    best, best_v = "claude", ()
    for c in dict.fromkeys(c for c in cands if c and os.access(c, os.X_OK)):
        v = _version_of(c)
        if v > best_v:
            best, best_v = c, v
    _bin_cache["bin"] = (best, time.time())
    _bin_cache["version"] = ".".join(map(str, best_v)) or None
    return best


def claude_version() -> Optional[str]:
    claude_bin()
    return _bin_cache.get("version") or (".".join(map(str, _version_of(claude_bin()))) or None)


def child_env() -> dict:
    env = {k: v for k, v in os.environ.items() if not k.startswith("CSM_") and k not in _STRIP_ENV}
    token = read_secret_file(OAUTH_TOKEN_FILE)
    if token:
        env["CLAUDE_CODE_OAUTH_TOKEN"] = token
    return env


SIGN_IN_NEEDED = ("The Claude command line on this Mac isn't signed in, so Claude can't run and nothing was sent. "
                  "Run `claude auth login` in Terminal once (or `claude setup-token` and save the token in "
                  ".claude-oauth-token next to server.py), then try again.")


def signed_in(force: bool = False) -> bool:
    """False only when the CLI clearly reports being signed out (a saved token counts as signed in)."""
    if read_secret_file(OAUTH_TOKEN_FILE):
        return True
    return cli_auth(force).get("logged_in") is not False


def cli_auth(force: bool = False) -> dict:
    """Whether the Claude command line can sign in (no account details are returned)."""
    hit = _bin_cache.get("auth")
    if hit and not force and time.time() - hit[1] < 60:
        return hit[0]
    info: dict[str, Any]
    try:
        out = subprocess.run([claude_bin(), "auth", "status"], capture_output=True, text=True, timeout=20,
                             env=child_env(), cwd=str(Path.home()))
        data = json.loads(out.stdout or "{}")
        info = {"logged_in": bool(data.get("loggedIn")), "method": data.get("authMethod")}
    except (OSError, subprocess.SubprocessError, ValueError) as e:
        info = {"logged_in": None, "error": f"couldn't check: {type(e).__name__}"}
    _bin_cache["auth"] = (info, time.time())
    return info


# ---------------------------------------------------- sessions in use elsewhere ---


_C_LOCALE = {**os.environ, "LC_ALL": "C", "LANG": "C"}   # ps formats dates by locale ("Thu 10 Dec" in en_NZ)
DESKTOP_LOG = Path(os.environ.get(
    "CSM_DESKTOP_LOG", str(Path.home() / "Library" / "Logs" / "Claude" / "main.log"))).expanduser()
LATE_CHILD = 30      # children Claude starts this long after itself are commands it runs, not its MCP servers
BUSY_CPU = 3.0       # % of one core since the last look that counts as working
_cpu_seen: dict[int, tuple[float, float]] = {}   # pid -> (CPU seconds, when sampled)
STARTUP_GRACE = 30   # a Claude process uses CPU and writes bookkeeping lines while it starts
EXIT_GRACE = 30      # Claude writes bookkeeping lines to the transcript as it exits
_holder_marks: dict[str, tuple[int, float]] = {}  # transcript -> (pid that held it, when last seen running)


def _cpu_seconds(text: str) -> Optional[float]:
    """ps's cumulative CPU time, [[dd-]hh:]mm:ss.ss, in seconds."""
    try:
        days = 0
        if "-" in text:
            d, text = text.split("-", 1)
            days = int(d)
        secs = 0.0
        for part in text.split(":"):
            secs = secs * 60 + float(part)
    except ValueError:
        return None
    return days * 86400 + secs


def _registry() -> dict[int, dict]:
    """Claude Code's own record of its running processes, ~/.claude/sessions/<pid>.json.

    Each running Claude Code (terminal, Claude Desktop, SDK) keeps one up to date: the session it
    has open, whether it is busy, idle or waiting (and for what), and which Claude Desktop session
    it belongs to. Claude Desktop reads the same files to tell whether a session is in use.
    """
    out: dict[int, dict] = {}
    for f in glob.glob(str(CLAUDE_HOME / "sessions" / "*.json")):
        stem = os.path.basename(f)[:-5]
        if not stem.isdigit():
            continue
        try:
            if os.path.getsize(f) > 65536:
                continue
            with open(f, encoding="utf-8") as fh:
                d = json.load(fh)
        except (OSError, ValueError):
            continue
        if isinstance(d, dict) and str(d.get("pid")) == stem and isinstance(d.get("sessionId"), str):
            out[int(stem)] = d
    return out


def _same_process(entry: dict, start: Optional[float]) -> bool:
    """Whether a registry entry was written by the process now using its pid (pids get reused)."""
    if start is None:
        return True
    try:
        if entry.get("procStart"):   # ps's start time, in UTC
            return abs(calendar.timegm(time.strptime(entry["procStart"], "%a %b %d %H:%M:%S %Y")) - start) <= 5
        if entry.get("startedAt"):
            return abs(float(entry["startedAt"]) / 1000 - start) <= 30
    except (ValueError, TypeError):
        return False
    return True


def claude_processes() -> list[dict]:
    """Claude Code processes running on this Mac (Claude Desktop sessions and terminals).

    Each carries the session ids in its arguments and in Claude Code's registry, its status there
    (busy, idle, waiting), its recent CPU use (measured between two calls in the same process, so
    None on the first look) and its child processes.
    """
    try:
        out = subprocess.run(["ps", "-axo", "pid=,ppid=,stat=,time=,lstart=,command="], capture_output=True,
                             text=True, timeout=10, env=_C_LOCALE).stdout
    except (OSError, subprocess.SubprocessError):
        return []
    rows = []
    for line in out.splitlines():
        parts = line.split(None, 9)
        if len(parts) < 10:
            continue
        try:
            pid, ppid = int(parts[0]), int(parts[1])
        except ValueError:
            continue
        if parts[2].startswith("Z"):
            continue   # exited, not yet collected by its parent: it holds nothing
        try:
            start: Optional[float] = time.mktime(time.strptime(" ".join(parts[4:9]), "%a %b %d %H:%M:%S %Y"))
        except ValueError:
            start = None   # unknown: left out of the guesses below that need it
        rows.append((pid, ppid, parts[3], start, parts[9]))
    kids: dict[int, list[dict]] = {}
    for pid, ppid, _cpu, start, cmd in rows:
        kids.setdefault(ppid, []).append({"pid": pid, "start": start, "command": cmd[:100]})
    now = time.time()
    reg = _registry()
    procs = []
    for pid, ppid, cputext, start, cmd in rows:
        exe = cmd.split(" --", 1)[0].split(" -p", 1)[0].strip()
        entry = reg.get(pid)
        known = entry is not None and _same_process(entry, start)   # e.g. Claude Code run by node from npm
        if "/Helpers/disclaimer" in exe or not (exe == "claude" or exe.endswith("/claude") or known):
            continue
        cpu, recent = _cpu_seconds(cputext), None
        prev = _cpu_seen.get(pid)
        if cpu is not None:
            if prev and now - prev[1] >= 1 and cpu >= prev[0]:
                recent = round((cpu - prev[0]) / (now - prev[1]) * 100, 1)
            if not prev or now - prev[1] >= 1:
                _cpu_seen[pid] = (cpu, now)
        ids = re.findall(r"(?:--resume|--session-id|-r)[= ]([0-9a-fA-F-]{36})", cmd)
        proc = {"pid": pid, "ppid": ppid, "start": start, "ids": ids, "desktop": "Application Support/Claude/" in exe,
                "cwd": None, "cpu_recent": recent, "children": kids.get(pid, []), "status": None}
        if known:
            if entry["sessionId"] not in ids:
                ids.append(entry["sessionId"])   # the session it has open now (a copy made by --fork-session, say)
            proc.update(status=entry.get("status"), waiting_for=entry.get("waitingFor"),
                        entrypoint=entry.get("entrypoint"), desktop_session=entry.get("hostSessionId"),
                        remote_control_link=bool(entry.get("bridgeSessionId")))
            if entry.get("entrypoint"):
                proc["desktop"] = entry["entrypoint"] == "claude-desktop"
        procs.append(proc)
    live = {r[0] for r in rows}
    for pid in [p for p in _cpu_seen if p not in live]:
        del _cpu_seen[pid]
    return procs


def app_name(p: dict) -> str:
    if p["desktop"]:
        return "Claude Desktop"
    if str(p.get("entrypoint") or "").startswith("sdk"):
        return "another program running Claude Code"
    return "a terminal"


def _cwd_of(pid: int) -> Optional[str]:
    try:
        out = subprocess.run(["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"], capture_output=True,
                             text=True, timeout=10).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    for line in out.splitlines():
        if line.startswith("n"):
            return line[1:]
    return None


def transcript_turn(path: Optional[str]) -> dict:
    """Whether the session's last turn finished, read from the end of its transcript.

    finished: Claude ended its turn. in_progress: a prompt or tool result is waiting for Claude.
    tool_pending: Claude's last step is a tool call with no result yet (a command still running,
    or a permission prompt / question waiting for the person).
    """
    if not path:
        return {"turn": "unknown"}
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            f.seek(max(0, size - 400_000))
            chunk = f.read()
    except OSError:
        return {"turn": "unknown"}
    lines = chunk.splitlines()
    if size > 400_000:
        lines = lines[1:]
    for raw in reversed(lines):
        try:
            d = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(d, dict) or d.get("isSidechain"):
            continue
        t, at = d.get("type"), d.get("timestamp")
        if t == "system" and d.get("subtype") in ("stop_hook_summary", "turn_duration"):
            return {"turn": "finished", "at": at}
        if t == "user":
            content = (d.get("message") or {}).get("content")
            if isinstance(content, list):
                if any(isinstance(b, dict) and b.get("type") == "tool_result" for b in content):
                    return {"turn": "in_progress", "at": at}
                text = " ".join(b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text")
            else:
                text = str(content or "")
            if d.get("isMeta") or "<local-command-stdout>" in text or "<local-command-caveat>" in text:
                continue
            if text.startswith("[Request interrupted"):
                return {"turn": "finished", "at": at}
            return {"turn": "in_progress", "at": at}
        if t == "assistant":
            m = d.get("message") or {}
            blocks = m.get("content") or []
            if any(isinstance(b, dict) and b.get("type") == "tool_use" for b in blocks):
                return {"turn": "tool_pending", "at": at}
            if m.get("stop_reason") in ("end_turn", "stop_sequence", "max_tokens", "refusal", "pause_turn"):
                return {"turn": "finished", "at": at}
            return {"turn": "in_progress", "at": at}
    return {"turn": "unknown"}


_desk_cache: dict[str, tuple[float, dict]] = {}


def desktop_record(local_id: str) -> Optional[dict]:
    """What Claude Desktop has saved about one of its sessions (read-only, cached by file time)."""
    paths = glob.glob(str(DESKTOP_DIR / "claude-code-sessions" / "*" / "*" / f"{glob.escape(local_id)}.json"))
    if not paths:
        return None
    try:
        mtime = os.path.getmtime(paths[0])
        hit = _desk_cache.get(paths[0])
        if hit and hit[0] == mtime:
            return hit[1]
        with open(paths[0], encoding="utf-8") as f:
            d = json.load(f)
    except (OSError, ValueError):
        return None
    # remote_control: the switch as saved, which Desktop writes only once you flip it yourself.
    # permission_mode: the mode Desktop runs the session in when you continue there.
    mode = d.get("permissionMode")
    rec = {"local_id": local_id, "title": d.get("title"), "cli_session_id": d.get("cliSessionId"),
           "remote_control": bool(d.get("remoteControlUserEnabled") or d.get("remoteControlEnabled")),
           "permission_mode": mode if isinstance(mode, str) and mode else None,
           "archived": bool(d.get("isArchived")), "scheduled_task": bool(d.get("scheduledTaskId"))}
    _desk_cache[paths[0]] = (mtime, rec)
    return rec


def remote_control_on(rec: Optional[dict], holder: Optional[dict]) -> bool:
    """Whether Remote Control is on for a session, as far as it matters here: while a process holds it.

    The live signal is the Remote Control link on the holding process: its Claude Code registry
    entry has a bridgeSessionId while the link is up, and loses it the moment you turn Remote Control
    off. Desktop's saved switch is the fallback (on but still connecting). The saved switch alone
    misses most sessions: one that Desktop turns on by itself, under "Remote Control on by default",
    has no switch saved at all.
    """
    if holder is not None and holder.get("remote_control_link"):
        return True
    return bool(rec and rec["remote_control"])


_log_cache: dict[str, Any] = {"key": None, "view": {}, "focus": None}
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_LOG_TS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) ")


def desktop_log_view() -> dict:
    """From the end of Claude Desktop's own log: the selected session and recent pause/warm events."""
    try:
        st = os.stat(DESKTOP_LOG)
        key = (st.st_size, st.st_mtime)
        if _log_cache["key"] == key:
            return _log_cache["view"]
        with open(DESKTOP_LOG, "rb") as f:
            f.seek(max(0, st.st_size - 2_000_000))
            text = f.read().decode("utf-8", "replace")
    except OSError:
        return {}
    view: dict[str, Any] = {"focus_seen": False, "focused": None, "paused": {}, "warmed": {}, "idle_armed": {},
                            "imports": {}}
    for line in text.splitlines():
        m = _LOG_TS.match(line)
        if not m:
            continue
        try:
            at = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
        except ValueError:
            continue
        if "setFocusedSession: sessionId=" in line:
            sid = line.rsplit("sessionId=", 1)[1].strip().rstrip(",")
            view["focus_seen"], view["focused"] = True, None if sid in ("", "null", "undefined") else sid
        elif (pm := re.search(r"\[CCD\] Pausing session (local_[\w-]+) \(([\w-]+)\)", line)):
            view["paused"][pm.group(1)] = (at, pm.group(2))
        elif (wm := re.search(r"\[WarmLifecycle:session\] Warming up session (local_[\w-]+)", line)):
            view["warmed"][wm.group(1)] = at
        elif (im := re.search(r"\[WarmLifecycle:session\] Starting idle timeout for (local_[\w-]+): (\d+)s", line)):
            view["idle_armed"][im.group(1)] = (at, int(im.group(2)))
        elif "CLI session" in line and (um := _UUID.search(line)):
            ok = "Imported CLI session" in line or "already imported as" in line or "already belongs to" in line
            if ok or "Failed to import CLI session" in line:
                view["imports"][um.group(0).lower()] = (at, "ok" if ok else "failed", line[20:400])
    if view["focus_seen"]:
        _log_cache["focus"] = view["focused"]
    elif _log_cache["focus"] is not None or _log_cache["key"] is not None:
        view["focus_seen"], view["focused"] = True, _log_cache["focus"]   # rolled out of the part read
    _log_cache.update(key=key, view=view)
    return view


def _iso_ts(text: Optional[str]) -> Optional[float]:
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _clock(t: float) -> str:
    return time.strftime("%H:%M", time.localtime(t))


def session_state(opts: dict, project: str, our_last_finish: Optional[float], procs: list[dict]) -> dict:
    """Whether a session can be resumed safely right now, and if not, why and what would free it.

    States: closed (nothing holds it), open_idle (a Claude process holds it but no turn is running),
    active (Claude is working in it), waiting_for_input (Claude's last step waits on a person: a
    permission prompt or a question), possibly_open (a guess, see below).

    Any process holding the session blocks a job, even an idle one: that process keeps the
    conversation in memory and never sees turns another process adds, so its next turn would split
    the conversation. Claude Desktop stops idle sessions by itself, except while Remote Control is on.
    """
    now = time.time()
    ids = set(opts.get("chain_ids") or [])
    local_ids = [i for i in ids if i.startswith("local_")]
    rec = next((r for r in (desktop_record(i) for i in local_ids) if r), None)
    view = desktop_log_view() if local_ids else {}
    transcript = opts.get("transcript")
    try:
        mtime = os.stat(transcript).st_mtime if transcript else None
    except OSError:
        mtime = None
    turn = transcript_turn(transcript)
    turn_at = _iso_ts(turn.get("at"))
    # Claude writes a few bookkeeping lines just after a job's result; those are ours, unless a new turn began
    # since (a job that crashed leaves its own turn unfinished, with entries from before it ended)
    ours = bool(our_last_finish and mtime and mtime <= our_last_finish + 10
                and (turn["turn"] == "finished" or (turn_at and turn_at <= our_last_finish)))
    written_recently = bool(mtime and now - mtime < ACTIVE_WINDOW and not ours)
    out: dict[str, Any] = {"checked_at": iso(now)}
    holder = next((p for p in procs if ids & set(p["ids"])), None)
    rc = remote_control_on(rec, holder)
    if rec is not None or rc:
        out["remote_control_on"] = rc
    if view.get("focus_seen"):
        out["selected_in_desktop"] = view.get("focused") in local_ids
    if holder is not None and transcript:
        _holder_marks[transcript] = (holder["pid"], now)
    elif holder is None and written_recently and transcript:
        mark = _holder_marks.get(transcript)
        if (mark and mtime <= mark[1] + EXIT_GRACE and not any(p["pid"] == mark[0] for p in procs)
                and turn["turn"] == "finished"):
            written_recently = False   # written by the process that held it as it exited; no turn was started since
    if holder is None and not written_recently:
        created = opts.get("head_created")
        local = rec["local_id"] if rec else None
        for p in procs if created else []:
            if p["ids"] or p["start"] is None or p["start"] > created + 5:
                continue
            paused = (view.get("paused") or {}).get(local) if local else None
            if paused and paused[0] >= p["start"]:
                continue   # Desktop paused this session after that process started, so it isn't holding it
            if p["cwd"] is None:
                p["cwd"] = _cwd_of(p["pid"]) or ""
            if p["cwd"] and os.path.realpath(p["cwd"]) == os.path.realpath(project):
                app = app_name(p)
                out.update(state="possibly_open", executing=None, safe_to_run_now=False,
                           blocking_process={"pid": p["pid"], "app": app, "started_at": iso(p["start"])},
                           summary=(f"It may be open in {app}: process {p['pid']} works in the same folder and was "
                                    "already running when this session's transcript was created. Claude Code doesn't "
                                    "say which session such a process holds, so this is a guess."),
                           required_action=(f"If this session is open in {app}, close it there (or quit {app}); "
                                            "the job then starts by itself."))
                return out
        out.update(state="closed", executing=False, safe_to_run_now=True,
                   summary="Not open anywhere, so a job can resume it now.")
        return out
    if holder is None:
        out.update(state="active", executing=True, safe_to_run_now=False,
                   summary="Something wrote to this session in the last two minutes, so it is in use.",
                   required_action=None, expected_start="Once it has been quiet for two minutes.")
        return out

    app = app_name(holder)
    late = [c for c in holder["children"]
            if c["start"] and holder["start"] and c["start"] > holder["start"] + LATE_CHILD]
    cpu = holder["cpu_recent"]
    reg = holder.get("status") if holder.get("status") in ("busy", "idle", "waiting") else None
    finished = turn["turn"] == "finished"
    starting = bool(holder["start"] and now - holder["start"] < STARTUP_GRACE)
    busy_cpu = cpu is not None and cpu >= BUSY_CPU and not (starting and finished)
    if mtime:
        out["last_written_seconds_ago"] = int(now - mtime)
    out["blocking_process"] = {"pid": holder["pid"], "app": app, "started_at": iso(holder["start"]),
                               "cpu_percent_recent": cpu, "commands_running": len(late),
                               "last_turn": turn["turn"], "last_turn_at": turn.get("at"),
                               "claude_status": reg, "waiting_for": holder.get("waiting_for") if reg == "waiting" else None}
    out["blocking_process"] = {k: v for k, v in out["blocking_process"].items() if v is not None}
    out["safe_to_run_now"] = False
    selected = out.get("selected_in_desktop")
    if reg == "waiting":
        what = holder.get("waiting_for") or "an answer"
        out.update(state="waiting_for_input", executing=False,
                   summary=f"Open in {app} (process {holder['pid']}) and waiting for you there ({what}), as Claude Code reports.",
                   required_action=f"Answer it in {app}. The job starts by itself once the session is free.")
        return out
    if reg == "busy":
        out.update(state="active", executing=True,
                   summary=f"Claude is working in this session in {app} (process {holder['pid']}), as Claude Code reports.",
                   required_action=None,
                   expected_start="After Claude finishes and the session is released (see below)." if holder["desktop"]
                   else f"After that Claude Code session ({app}) ends.")
        if holder["desktop"] and rc:
            out["note"] = ("Remote Control is on for this session, so even when Claude finishes, Claude Desktop "
                           "keeps it running and it won't be released by itself.")
        return out
    if reg is None and turn["turn"] == "tool_pending" and not late and not busy_cpu and not written_recently:
        out.update(state="waiting_for_input", executing=False,
                   summary=(f"Open in {app} (process {holder['pid']}) and waiting for you there: Claude's last step "
                            "is a tool call with no result yet, most likely a permission prompt or a question."),
                   required_action=(f"Answer it in {app}. The job starts by itself once the session is free."))
        return out
    if reg is None and (not finished and turn["turn"] != "unknown" or busy_cpu or late
                        or (written_recently and not finished)):
        why = []
        if turn["turn"] in ("in_progress", "tool_pending"):
            why.append("its last turn hasn't finished")
        if written_recently and not finished:
            why.append("it was written in the last two minutes")
        if late:
            why.append("commands are running")
        if busy_cpu:
            why.append("Claude is using the CPU")
        out.update(state="active", executing=True,
                   summary=f"Claude is working in this session in {app} (process {holder['pid']}): {', '.join(why)}.",
                   required_action=None,
                   expected_start="After Claude finishes and the session is released (see below)." if holder["desktop"]
                   else f"After that Claude Code session ({app}) ends.")
        if holder["desktop"] and rc:
            out["note"] = ("Remote Control is on for this session, so even when Claude finishes, Claude Desktop "
                           "keeps it running and it won't be released by itself.")
        return out

    out.update(state="open_idle", executing=False)
    where = f"Open in {app} (process {holder['pid']}) but idle: Claude isn't working in it"
    if not holder["desktop"]:
        out.update(summary=where + ".",
                   required_action=f"End that Claude Code session ({app}); the job then starts by itself.")
        return out
    if selected is False:
        where += ", and it isn't the session selected in Claude Desktop"
    if rc:
        out.update(desktop_releases_it=False,
                   summary=(where + ". Claude Desktop keeps the process of a session with Remote Control on running "
                            "all the time, so your phone and claude.ai can reach it, and it never releases it by itself."),
                   safe_handoff=("Not by itself while Remote Control is on. Claude Desktop's process holds the "
                                 "conversation in memory; a turn added by another process would be invisible to it, "
                                 "and its next turn would split the conversation, so the job waits until that process "
                                 "is gone. release_session stops it cleanly, which also ends the Remote Control link."),
                   required_action=("Call release_session for this session: it stops Claude Desktop's idle process now "
                                    "(ending its Remote Control link) and the job starts within seconds. Or turn off "
                                    "Remote Control for it in Claude Desktop (the switch under Environment, beside the "
                                    "conversation), and Desktop stops it by itself later. Or quit Claude Desktop."))
        return out
    armed = (view.get("idle_armed") or {}).get(rec["local_id"]) if rec else None
    if armed and armed[0] + armed[1] > now:
        when = f"Claude Desktop's idle timer for it runs out at about {_clock(armed[0] + armed[1])}"
    else:
        when = "Claude Desktop stops idle sessions by itself, usually 15 to 30 minutes after their last use"
    out.update(desktop_releases_it=True,
               expected_start=f"{when}, and sooner when the Mac is short of memory. The job starts then.",
               summary=where + ". Claude Desktop will release it by itself.",
               safe_handoff=("Automatic: Claude Desktop stops idle sessions on its own, and the server starts the "
                             "job as soon as the process is gone. Desktop reloads the session from disk the next time "
                             "it's opened, so the reply shows up there."),
               required_action=("Nothing is required. To start it now, call release_session for this session. "
                                + ("Otherwise switch to another session in Claude Desktop, or quit it." if selected
                                   else "Or quit Claude Desktop.")))
    return out


def held_by(opts: dict, project: str, our_last_finish: Optional[float], procs: list[dict]) -> Optional[str]:
    """Why the session can't be written to right now, or None if it is free."""
    st = session_state(opts, project, our_last_finish, procs)
    return None if st["state"] == "closed" else st["summary"]


# ---------------------------------------------------------------- grants ---
# Folders approved on this Mac, by you, with `jobs.py grant` (it asks you to confirm in Terminal).
# A grant lets ChatGPT send prompts to sessions in that folder (and start new ones there), like
# CSM_ALLOWED_ROOTS, and can also allow bypassPermissions there. Nothing reachable over MCP can
# add or widen one.

_grants_cache: dict[str, Any] = {"key": None, "grants": []}


def grants() -> list[dict]:
    try:
        st = os.stat(GRANTS_FILE)
    except OSError:
        return []
    key = (st.st_mtime_ns, st.st_size)
    if _grants_cache["key"] == key:
        return _grants_cache["grants"]
    try:
        with open(GRANTS_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return []
    items = data.get("grants") if isinstance(data, dict) else None
    out = [g for g in items or [] if isinstance(g, dict) and isinstance(g.get("folder"), str)
           and os.path.isabs(g["folder"])]
    _grants_cache.update(key=key, grants=out)
    return out


def grant_for(folder: str) -> Optional[dict]:
    """The approval that covers a folder (the closest one), if any."""
    p = Path(folder).expanduser().resolve()
    best = None
    now = time.time()
    for g in grants():
        if g.get("expires_at") and g["expires_at"] <= now:
            continue
        gp = Path(g["folder"])
        if (p == gp or gp in p.parents) and (best is None or len(g["folder"]) > len(best["folder"])):
            best = g
    return best


def _write_grants(items: list[dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = GRANTS_FILE.with_name(GRANTS_FILE.name + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump({"grants": items}, f, indent=2)
    os.replace(tmp, GRANTS_FILE)
    os.chmod(GRANTS_FILE, 0o600)


def _grant_refusal(folder: Path, bypass: bool, server_folder_ok: bool = False) -> Optional[str]:
    home, here = Path.home().resolve(), HERE.resolve()
    if not folder.is_dir():
        return f"{folder} isn't a folder."
    if folder == home or folder in home.parents:
        return "That would cover your whole home folder or more. Approve a project folder instead."
    if folder in here.parents:
        return (f"That folder contains this server's own folder ({here}), with its key and settings. "
                "Approve the project folder itself instead.")
    if bypass and (folder == here or here in folder.parents) and not server_folder_ok:
        return ("That is this server's own folder. A bypassPermissions job there can read the server's key and "
                "change the server's own limits without asking anyone. If you want that anyway, add "
                "--include-server-folder (and consider --for 8h so it ends by itself).")
    return None


_DURATION = re.compile(r"^(\d+(?:\.\d+)?)\s*([mhd])$")


def parse_duration(text: str) -> float:
    m = _DURATION.match(text.strip().lower())
    if not m:
        raise ValueError("Use a number and m, h or d, for example 30m, 8h or 2d.")
    return float(m.group(1)) * {"m": 60, "h": 3600, "d": 86400}[m.group(2)]


def project_permissions(folder: str, allowed_roots: list[Path], allowed_modes: list[str]) -> dict:
    """What remote jobs may do in a project folder, from every source that decides it."""
    p = Path(folder).expanduser().resolve()
    root = next((r for r in allowed_roots if p == r or r in p.parents), None)
    g = grant_for(str(p))
    if root is not None:
        access = {"allowed": True, "by": "CSM_ALLOWED_ROOTS in settings.env", "folder": str(root)}
    elif g is not None:
        access = {"allowed": True, "by": "approved on this Mac with jobs.py grant", "folder": g["folder"],
                  "since": g.get("granted_at"), "expires": iso(g["expires_at"]) if g.get("expires_at") else None}
    else:
        access = {"allowed": False, "by": None,
                  "how_to_allow": f".venv/bin/python jobs.py grant {shlex.quote(str(p))} (run by you, in Terminal)"}
    bypass = bool(g and g.get("bypass_permissions"))
    modes = list(allowed_modes) + (["bypassPermissions"] if bypass else [])
    here = HERE.resolve()
    out = {
        "project": str(p),
        "exists": p.is_dir(),
        "access": {k: v for k, v in access.items() if v is not None},
        "permission_modes_accepted": modes if access["allowed"] else [],
        "default_permission_mode": None,
        "defaults": effective_defaults(str(p)),
        "bypass_permissions": ("allowed: approved with --bypass-permissions" if bypass else
                               "not allowed here (needs jobs.py grant <folder> --bypass-permissions)"),
        "is_this_servers_folder": p == here or here in p.parents,
        "remote_approvals": REMOTE_APPROVALS,
        "approval_timeout_seconds": APPROVAL_TIMEOUT,
        "protected_from_claudes_file_tools": protected_rules(),
        "claude_code_rules": _claude_rules(p),
    }
    out["default_permission_mode"] = (out["defaults"].get("permission_mode") or {}).get("value", DEFAULT_MODE)
    return out


def _claude_rules(project: Path) -> list[dict]:
    """Claude Code's own permission rules that apply in a project (only the permissions part of each file)."""
    out = []
    for f in (CLAUDE_HOME / "settings.json", project / ".claude" / "settings.json",
              project / ".claude" / "settings.local.json"):
        try:
            with open(f, encoding="utf-8") as fh:
                perms = (json.load(fh) or {}).get("permissions") or {}
        except (OSError, ValueError, AttributeError):
            continue
        if not isinstance(perms, dict) or not perms:
            continue
        entry: dict[str, Any] = {"file": str(f)}
        for k in ("defaultMode", "allow", "ask", "deny", "additionalDirectories"):
            v = perms.get(k)
            if isinstance(v, list):
                entry[k] = [clip(str(x), 200) for x in v[:60]] + ([f"... {len(v) - 60} more"] if len(v) > 60 else [])
            elif isinstance(v, str):
                entry[k] = v
        out.append(entry)
    return out


def protected_rules() -> list[str]:
    """Claude Code permission rules every job runs with: the server's key, settings and job store, and the
    Cloudflare tunnel's credentials, can't be read or changed with Claude's file tools, in any permission mode."""
    rules = []
    for f in (HERE / ".token", HERE / ".chatgpt-url", HERE / "settings.env", HERE / ".claude-oauth-token"):
        rules += [f"Read(/{f})", f"Edit(/{f})"]
    rules += [f"Read(/{DATA_DIR}/**)", f"Edit(/{DATA_DIR}/**)", f"Edit(/{HERE / 'releases'}/**)"]
    # the named tunnel's credentials: whoever has them can serve the stable ChatGPT hostname
    cf = Path.home() / ".cloudflared"
    rules += [f"Read(/{cf}/**)", f"Edit(/{cf}/**)"]
    return rules


BYPASS_REFUSED = ("bypassPermissions is only for project folders you've approved for it on this Mac, and {project} "
                  "isn't one. To approve it, run this yourself in Terminal, in the server's folder: "
                  ".venv/bin/python jobs.py grant '{project}' --bypass-permissions")


# ---------------------------------------------------------------- defaults ---
# The permission mode, model and effort a job uses when its call doesn't say. For each one, in order:
#   1. the call's own value;
#   2. model only, when a session is resumed: the session's own model;
#   3. the closest project folder's default (set_defaults with a project, or jobs.py defaults set --project);
#      for the permission mode, also a folder approval made with --default-bypass, which only the user can
#      make, in Terminal; at the same folder the safer one (the stored default) wins;
#   4. the default for all projects;
#   5. permission mode only: CSM_PERMISSION_MODE in settings.env;
#   6. Manual mode, and no --model or --effort (Claude Code's own settings).
# A default that would be bypassPermissions in a folder not approved for it gives Manual mode instead of
# refusing the job; a call that asks for bypassPermissions there is still refused.

SETTINGS = ("permission_mode", "model", "effort")
WHEN_OPEN = ("wait", "fork", "release")
DEFAULT_KEYS = (*SETTINGS, "when_open")   # when_open: send_prompt only
_defaults_cache: dict[str, Any] = {"key": None, "data": None}
_defaults_lock = threading.Lock()
BYPASS_DEFAULT_REFUSED = (
    "bypassPermissions can't be made a default from here. Only you can, in Terminal, for a folder already "
    "approved for it: .venv/bin/python jobs.py grant {folder} --bypass-permissions --default-bypass")


def _clean_entry(d: Any) -> dict:
    """The valid settings in a stored defaults entry. Bypass is never a stored default: only an approval is."""
    out: dict[str, Any] = {}
    if not isinstance(d, dict):
        return out
    mode = normalize_mode(d.get("permission_mode")) if isinstance(d.get("permission_mode"), str) else None
    if mode and mode != "bypassPermissions":
        out["permission_mode"] = mode
    for key, norm in (("model", normalize_model), ("effort", normalize_effort)):
        try:
            v = norm(d.get(key)) if isinstance(d.get(key), str) else None
        except ValueError:
            v = None
        if v:
            out[key] = v
    if d.get("when_open") in WHEN_OPEN:
        out["when_open"] = d["when_open"]
    for key in ("updated_at", "updated_via"):
        if isinstance(d.get(key), str):
            out[key] = d[key]
    return out


def read_defaults() -> dict:
    """{"all_projects": {...}, "projects": [{"folder": ..., ...}, ...]} as stored; bad entries are left out."""
    try:
        st = os.stat(DEFAULTS_FILE)
    except OSError:
        return {"all_projects": {}, "projects": []}
    key = (st.st_mtime_ns, st.st_size)
    if _defaults_cache["key"] == key:
        return _defaults_cache["data"]
    try:
        with open(DEFAULTS_FILE, encoding="utf-8") as f:
            raw = json.load(f)
    except (OSError, ValueError):
        raw = {}
    raw = raw if isinstance(raw, dict) else {}
    projects = []
    for e in raw.get("projects") or []:
        if isinstance(e, dict) and isinstance(e.get("folder"), str) and os.path.isabs(e["folder"]):
            c = _clean_entry(e)
            if any(k in c for k in DEFAULT_KEYS):
                projects.append({"folder": e["folder"], **c})
    data = {"all_projects": _clean_entry(raw.get("all_projects")), "projects": projects}
    _defaults_cache.update(key=key, data=data)
    return data


def _write_defaults(data: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    tmp = DEFAULTS_FILE.with_name(DEFAULTS_FILE.name + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, DEFAULTS_FILE)
    os.chmod(DEFAULTS_FILE, 0o600)


def _covers(folder: str, p: Path) -> bool:
    f = Path(folder)
    return p == f or f in p.parents


def _closest(entries: list[dict], p: Path, key: str) -> Optional[dict]:
    best = None
    for e in entries:
        if key in e and _covers(e["folder"], p) and (best is None or len(e["folder"]) > len(best["folder"])):
            best = e
    return best


def set_defaults(folder: Optional[str], values: dict, clear: list[str], via: str) -> dict:
    """Store defaults for all projects (folder None) or for a folder and its subfolders. values: the settings
    given (raw, as a caller wrote them); "default" for a model or effort clears it. clear: settings to remove."""
    bad = [k for k in list(values) + list(clear) if k not in DEFAULT_KEYS]
    if bad:
        raise ValueError(f"Unknown setting {bad[0]!r}: use permission_mode, model, effort or when_open.")
    p = Path(folder).expanduser().resolve() if folder else None
    if p is not None and not p.is_dir():
        raise ValueError(f"{p} isn't a folder.")
    new: dict[str, Optional[str]] = {}
    for key, raw in values.items():
        if raw is None:
            continue
        if key == "permission_mode":
            mode = normalize_mode(raw)
            if mode == "bypassPermissions":
                raise PermissionError(BYPASS_DEFAULT_REFUSED.format(folder=shlex.quote(str(p)) if p else "<folder>"))
            if mode not in ALLOWED_MODES:
                raise ValueError(f"permission_mode must be one of: {', '.join(ALLOWED_MODES)}.")
            new[key] = mode
        elif key == "model":
            new[key] = normalize_model(raw)
        elif key == "when_open":
            w = str(raw).strip().lower()
            if w not in (*WHEN_OPEN, "default"):
                raise ValueError("when_open must be wait, fork or release.")
            new[key] = None if w == "default" else w
        else:
            new[key] = normalize_effort(raw)
    with _defaults_lock:
        data = read_defaults()
        data = {"all_projects": dict(data["all_projects"]), "projects": [dict(e) for e in data["projects"]]}
        if p is None:
            entry = data["all_projects"]
        else:
            entry = next((e for e in data["projects"] if Path(e["folder"]) == p), None)
            if entry is None:
                entry = {"folder": str(p)}
                data["projects"].append(entry)
        before = {k: entry.get(k) for k in DEFAULT_KEYS if entry.get(k)}
        if new or clear:
            for key in clear:
                entry.pop(key, None)
            for key, v in new.items():
                if v:
                    entry[key] = v
                else:
                    entry.pop(key, None)
            entry.update(updated_at=iso(time.time()), updated_via=via)
            data["projects"] = [e for e in data["projects"] if any(k in e for k in DEFAULT_KEYS)]
            if not any(k in data["all_projects"] for k in DEFAULT_KEYS):
                data["all_projects"] = {}
            _write_defaults(data)
            after = {k: entry.get(k) for k in DEFAULT_KEYS if entry.get(k)}
            audit(db(), "set_defaults", None, None, scope=str(p) if p else "all projects", before=before,
                  after=after, via=via)
        else:
            after = before
    out: dict[str, Any] = {"scope": str(p) if p else "all projects", "defaults": after}
    if before != after:
        out["changed_from"] = before
    if p is not None:
        out["effective_for_this_folder"] = effective_defaults(str(p))
    else:
        out["project_defaults"] = read_defaults()["projects"]
    return out


def resolve_settings(kind: str, project: str, permission_mode: Optional[str], model: Optional[str],
                     effort: Optional[str], session_model: Optional[str] = None,
                     when_open: Optional[str] = None) -> dict:
    """The permission mode, model and effort a job runs with, where each came from, and any note.
    Raises PermissionError for a call's own mode that isn't allowed here (as before defaults existed)."""
    p = Path(project).expanduser().resolve()
    stored = read_defaults()
    g = grant_for(str(p))
    src: dict[str, dict] = {}
    notes: list[str] = []

    mode = normalize_mode(permission_mode)
    if mode:
        src["permission_mode"] = {"source": "call"}
        if mode == "bypassPermissions":
            if not (g and g.get("bypass_permissions")):
                msg = BYPASS_REFUSED.format(project=project)
                here = HERE.resolve()
                if p == here or here in p.parents:
                    msg += " --include-server-folder (this is the server's own folder; see docs/HOW_IT_WORKS.md first)"
                raise PermissionError(msg)
        elif mode not in ALLOWED_MODES:
            raise PermissionError(f"permission_mode must be one of: {', '.join(ALLOWED_MODES)}, or bypassPermissions "
                                  "in a folder approved for it.")
    else:
        pd = _closest(stored["projects"], p, "permission_mode")
        gd = g if (g and g.get("default_permission_mode") == "bypassPermissions") else None
        if gd and (pd is None or len(gd["folder"]) > len(pd["folder"])):
            mode, src["permission_mode"] = "bypassPermissions", {"source": "approval", "folder": gd["folder"]}
        elif pd:
            mode, src["permission_mode"] = pd["permission_mode"], {"source": "project", "folder": pd["folder"]}
        elif stored["all_projects"].get("permission_mode"):
            mode, src["permission_mode"] = stored["all_projects"]["permission_mode"], {"source": "all_projects"}
        elif ENV_MODE:
            mode, src["permission_mode"] = normalize_mode(ENV_MODE), {"source": "server_setting"}
        else:
            mode, src["permission_mode"] = "default", {"source": "built_in"}
        why = None
        if mode == "bypassPermissions" and not (g and g.get("bypass_permissions")):
            why = "this folder isn't approved for bypassPermissions"
        elif mode != "bypassPermissions" and mode not in ALLOWED_MODES:
            why = f"{mode} isn't one of the allowed modes (CSM_ALLOWED_PERMISSION_MODES)"
        if why:
            if "default" not in ALLOWED_MODES:
                raise PermissionError(f"The default permission mode here is {mode}, but {why}, and Manual mode isn't "
                                      f"allowed either. Pass one of: {', '.join(ALLOWED_MODES)}.")
            notes.append(f"The default permission mode here is {mode} ({_source_text(src['permission_mode'], 'permission_mode')}), "
                         f"but {why}, so the job runs in Manual mode: Claude asks before risky actions.")
            mode, src["permission_mode"] = "default", {"source": "fallback", "instead_of": mode}

    m = normalize_model(model)
    if m:
        src["model"] = {"source": "call"}
    elif kind == "send_prompt" and session_model:
        m, src["model"] = session_model, {"source": "session"}
    else:
        pd = _closest(stored["projects"], p, "model")
        if pd:
            m, src["model"] = pd["model"], {"source": "project", "folder": pd["folder"]}
        elif stored["all_projects"].get("model"):
            m, src["model"] = stored["all_projects"]["model"], {"source": "all_projects"}
        else:
            src["model"] = {"source": "built_in"}

    e = normalize_effort(effort)
    if e:
        src["effort"] = {"source": "call"}
    else:
        pd = _closest(stored["projects"], p, "effort")
        if pd:
            e, src["effort"] = pd["effort"], {"source": "project", "folder": pd["folder"]}
        elif stored["all_projects"].get("effort"):
            e, src["effort"] = stored["all_projects"]["effort"], {"source": "all_projects"}
        else:
            src["effort"] = {"source": "built_in"}

    w = when_open
    if kind == "send_prompt":
        if w:
            if w not in WHEN_OPEN:
                raise ValueError("when_open must be wait, fork or release.")
            src["when_open"] = {"source": "call"}
        else:
            pd = _closest(stored["projects"], p, "when_open")
            if pd:
                w, src["when_open"] = pd["when_open"], {"source": "project", "folder": pd["folder"]}
            elif stored["all_projects"].get("when_open"):
                w, src["when_open"] = stored["all_projects"]["when_open"], {"source": "all_projects"}
            else:
                w, src["when_open"] = "wait", {"source": "built_in"}

    bypass_grant = g if mode == "bypassPermissions" else None
    return {"permission_mode": mode, "model": m, "effort": e, "when_open": w, "from": src, "notes": notes,
            "bypass_grant": bypass_grant}


def _source_text(s: Optional[dict], key: str) -> str:
    s = s or {"source": "call"}
    kind = s.get("source")
    if kind == "call":
        return "given in the call"
    if kind == "session":
        return "the session's own model"
    if kind == "project":
        return f"default for {s.get('folder')}"
    if kind == "approval":
        return f"default in the approval for {s.get('folder')} (jobs.py grant --default-bypass)"
    if kind == "all_projects":
        return "default for all projects"
    if kind == "server_setting":
        return "CSM_PERMISSION_MODE in settings.env"
    if kind == "fallback":
        return f"Manual instead of the default {s.get('instead_of')}, which isn't allowed here"
    if kind == "approval_ended":
        return "Manual: the folder's approval for bypassPermissions ended before the job started"
    if key == "when_open":
        return "built-in: wait"
    return "built-in: Manual mode" if key == "permission_mode" else "none set: Claude Code's own setting"


def settings_text(src: Optional[dict]) -> Optional[dict]:
    """Where a job's permission mode, model and effort came from, in words."""
    if not src:
        return None
    return {k: _source_text(src.get(k), k) for k in DEFAULT_KEYS if k in src}


def effective_defaults(folder: str) -> dict:
    """What a call that gives no permission mode, model or effort gets in a folder, and from where."""
    out: dict[str, Any] = {}
    try:
        r = resolve_settings("send_prompt", folder, None, None, None)
    except PermissionError as e:
        return {"error": str(e)}
    for k in DEFAULT_KEYS:
        out[k] = {"value": r[k] or "Claude Code's own setting", "from": _source_text(r["from"][k], k)}
    out["when_open"]["applies_to"] = "send_prompt"
    if r["notes"]:
        out["note"] = " ".join(r["notes"])
    out["order"] = ("A call's own value wins. When a session is resumed, its own model wins over a default model. "
                    "Then the closest project folder's default, then the default for all projects, then Manual mode "
                    "and Claude Code's own model and effort.")
    return out


# ------------------------------------------------------------------ submit ---


def _hash(kind: str, target: str, prompt: str) -> str:
    return hashlib.sha256(f"{kind}\0{target}\0{prompt}".encode()).hexdigest()


def submit(kind: str, session_id: str, session_name: Optional[str], project: str, prompt: str,
           permission_mode: Optional[str], model: Optional[str], options: dict,
           idempotency_key: Optional[str] = None, allow_repeat: bool = False,
           effort: Optional[str] = None, session_model: Optional[str] = None) -> tuple[dict, bool]:
    """Store a job and start it if possible. Returns (status, was_duplicate).

    permission_mode, model and effort are what the call gave (None: not given); defaults fill in the rest
    (resolve_settings). session_model: a resumed session's own model, used when the call gives none."""
    r = resolve_settings(kind, project, permission_mode, model, effort, session_model,
                         options.get("when_open") if kind == "send_prompt" else None)
    mode, model, effort, bypass_grant = r["permission_mode"], r["model"], r["effort"], r["bypass_grant"]
    options = {**options, "settings_from": r["from"], **({"settings_notes": r["notes"]} if r["notes"] else {})}
    if kind == "send_prompt":
        options["when_open"] = r["when_open"]
    if not prompt.strip():
        raise ValueError("The prompt is empty.")
    if len(prompt) > 100_000:
        raise ValueError("The prompt is longer than 100,000 characters.")
    if not signed_in():
        raise PermissionError(SIGN_IN_NEEDED)
    phash = _hash(kind, project if kind == "start_session" else session_id, prompt)
    now = time.time()
    con = db()
    con.execute("BEGIN IMMEDIATE")
    try:
        dup = None
        if idempotency_key:
            dup = con.execute("SELECT job_id FROM jobs WHERE idempotency_key=?", (idempotency_key,)).fetchone()
        if dup is None and not allow_repeat:
            dup = con.execute(
                "SELECT job_id FROM jobs WHERE prompt_hash=? AND created_at>? AND status NOT IN "
                "('failed','cancelled','interrupted') ORDER BY created_at DESC LIMIT 1",
                (phash, now - DUPLICATE_WINDOW)).fetchone()
        if dup is not None:
            con.execute("COMMIT")
            audit(con, "duplicate_returned", dup["job_id"], session_id, kind=kind)
            return status(dup["job_id"]), True
        job_id = "job_" + secrets.token_hex(6)
        con.execute(
            "INSERT INTO jobs (job_id, kind, status, session_id, session_name, project, prompt, prompt_hash, "
            "idempotency_key, permission_mode, model, effort, options, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (job_id, kind, "queued", session_id, session_name, project, prompt, phash, idempotency_key or None,
             mode, model, effort, json.dumps(options), now))
        _new_message(con, job_id, session_id, "queue" if kind == "send_prompt" else "start", prompt, "queued")
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    audit(con, "submit", job_id, session_id, kind=kind, session_name=session_name, project=project,
          permission_mode=mode, model=model, effort=effort, settings_from=settings_text(r["from"]),
          prompt=clip(prompt, 2000))
    if bypass_grant:
        audit(con, "bypass_permissions_requested", job_id, session_id, project=project,
              approved_folder=bypass_grant["folder"], approved_at=bypass_grant.get("granted_at"),
              source=_source_text(r["from"]["permission_mode"], "permission_mode"))
    add_event(con, job_id, "queued", f"Queued for session {session_name or session_id}.")
    if r["notes"] or any(v.get("source") in ("project", "approval", "all_projects") for v in r["from"].values()):
        words = settings_text(r["from"]) or {}
        add_event(con, job_id, "settings", "Settings: " + "; ".join(
            f"{label} {r[k] or 'not set'} ({words[k]})" for k, label in
            (("permission_mode", "permission mode"), ("model", "model"), ("effort", "effort"),
             ("when_open", "when_open")) if k in words) + "."
            + "".join(" " + n for n in r["notes"]))
    dispatch()
    return status(job_id), False


# ---------------------------------------------------------------- dispatch ---

_dispatch_lock = threading.Lock()
_children: list[subprocess.Popen] = []


def dispatch() -> list[str]:
    """Start every queued job that can run now. Safe to call from any process."""
    with _dispatch_lock:
        con = db()
        queued = con.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY created_at").fetchall()
        if not queued:
            return []
        procs = claude_processes() if any(j["kind"] == "send_prompt" for j in queued) else []
        started: list[str] = []
        waits: list[tuple[str, str]] = []
        releases: list[tuple[str, str, dict, set[str]]] = []
        con.execute("BEGIN IMMEDIATE")
        try:
            active = con.execute(f"SELECT session_id, options FROM jobs WHERE status IN {ACTIVE}").fetchall()
            # a job working in a copy (fork) never writes to the original session, so it doesn't hold it
            busy = {r["session_id"] for r in active if not _opts(r).get("fork")}
            waiting_ahead: set[str] = set()  # sessions with an earlier job still waiting in the queue
            slots = MAX_CONCURRENT - len(active)
            for j in con.execute("SELECT * FROM jobs WHERE status='queued' ORDER BY created_at").fetchall():
                reason = None
                opts = _opts(j)
                wants_fork = j["kind"] == "send_prompt" and (opts.get("fork") or opts.get("when_open") == "fork")
                if j["session_id"] in busy or (j["session_id"] in waiting_ahead and not wants_fork):
                    reason = "Waiting for the earlier job on this session to finish."
                elif slots <= 0:
                    reason = f"Waiting for a free slot ({MAX_CONCURRENT} jobs run at once)."
                elif j["session_id"] in waiting_ahead and not opts.get("fork"):
                    # when_open=fork and an earlier job is still waiting for this session: run in a copy now
                    # rather than wait behind it (and never jump ahead of it into the session itself)
                    opts.update(fork=True, fork_reason="An earlier job on this session is still waiting for it.")
                    con.execute("UPDATE jobs SET options=? WHERE job_id=?", (json.dumps(opts), j["job_id"]))
                elif j["kind"] == "send_prompt" and not opts.get("fork"):
                    last = con.execute("SELECT MAX(finished_at) FROM jobs WHERE session_id=?",
                                       (j["session_id"],)).fetchone()[0]
                    st = session_state(opts, j["project"], last, procs)
                    if st["state"] != "closed" and opts.get("when_open") == "fork":
                        opts.update(fork=True, fork_reason=st["summary"])
                        con.execute("UPDATE jobs SET options=? WHERE job_id=?", (json.dumps(opts), j["job_id"]))
                    elif st["state"] != "closed" and opts.get("when_open") == "release":
                        reason, holder = _auto_release_step(j, opts, st, procs)
                        if holder is not None:
                            releases.append((j["job_id"], j["session_id"], holder,
                                             set(opts.get("chain_ids") or []) | {j["session_id"]}))
                    elif st["state"] != "closed":
                        reason = " ".join(x for x in (st["summary"], st.get("expected_start"),
                                                      st.get("required_action")) if x)
                if reason:
                    waiting_ahead.add(j["session_id"])
                    if reason != j["waiting_reason"]:
                        con.execute("UPDATE jobs SET waiting_reason=? WHERE job_id=?", (reason, j["job_id"]))
                        waits.append((j["job_id"], reason))
                    continue
                con.execute("UPDATE jobs SET status='starting', waiting_reason=NULL, dispatched_at=? "
                            "WHERE job_id=? AND status='queued'", (time.time(), j["job_id"]))
                if not opts.get("fork"):
                    busy.add(j["session_id"])
                slots -= 1
                started.append(j["job_id"])
            con.execute("COMMIT")
        except BaseException:
            con.execute("ROLLBACK")
            raise
        for job_id, reason in waits:
            add_event(con, job_id, "waiting", reason)
        for job_id in started:
            _spawn_runner(con, job_id)
        for job_id, session_id, holder, idset in releases:   # outside the lock: a release takes a few seconds
            _start_auto_release(job_id, session_id, holder, idset)
        return started


def _spawn_runner(con: sqlite3.Connection, job_id: str) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    try:
        with open(LOG_DIR / f"{job_id}.log", "ab") as log:
            # the runner runs the same code as this server (a deployed release), never half-edited files
            p = subprocess.Popen([sys.executable, str(CODE_DIR / "jobs.py"), "run", job_id], cwd=str(HERE),
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
                                 env={**os.environ, "CSM_HOME": str(HERE)})
            con.execute("UPDATE jobs SET runner_caps=? WHERE job_id=?", (RUNNER_CAPS, job_id))
    except OSError as e:
        con.execute("UPDATE jobs SET status='failed', finished_at=?, error=? WHERE job_id=?",
                    (time.time(), f"Couldn't start the background runner: {e}", job_id))
        return
    _children.append(p)
    con.execute("UPDATE jobs SET runner_pid=? WHERE job_id=? AND runner_pid IS NULL", (p.pid, job_id))


# --------------------------------------------------------------- reconcile ---


def _runner_alive(pid: Optional[int], job_id: str) -> bool:
    if not pid:
        return False
    try:
        out = subprocess.run(["ps", "-o", "stat=,command=", "-p", str(pid)], capture_output=True, text=True,
                             timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return True  # can't tell: assume alive rather than wrongly interrupt
    if not out or out.startswith("Z"):
        return False
    return f"jobs.py run {job_id}" in out


def _kill_group(pid: Optional[int], sig: int, must_contain: str = "") -> None:
    if not pid:
        return
    try:
        if must_contain:
            cmd = subprocess.run(["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True,
                                 timeout=10).stdout
            if must_contain not in cmd:
                return
        os.killpg(pid, sig)
    except (OSError, subprocess.SubprocessError):
        pass


def reconcile() -> list[str]:
    """Mark jobs whose runner is gone as interrupted. Never re-runs anything."""
    for p in list(_children):
        if p.poll() is not None:
            _children.remove(p)
    con = db()
    lost = []
    for j in con.execute(f"SELECT * FROM jobs WHERE status IN {ACTIVE}").fetchall():
        if j["status"] == "starting" and not j["runner_pid"] and time.time() - (j["dispatched_at"] or 0) < 60:
            continue
        if _runner_alive(j["runner_pid"], j["job_id"]):
            continue
        msg = ("The background runner stopped before Claude finished (Mac restart, crash or the process was "
               "killed). Nothing was re-run. Use read_session or get_job_progress to see how far it got, then "
               "send a follow-up prompt if more is needed.")
        cur = con.execute(f"UPDATE jobs SET status='interrupted', finished_at=?, error=? WHERE job_id=? "
                          f"AND status IN {ACTIVE}", (time.time(), msg, j["job_id"]))
        if not cur.rowcount:
            continue
        _kill_group(j["claude_pid"], signal.SIGTERM, must_contain="claude")
        con.execute("UPDATE approvals SET status='cancelled' WHERE job_id=? AND status='pending'", (j["job_id"],))
        add_event(con, j["job_id"], "interrupted", msg)
        audit(con, "interrupted", j["job_id"], j["session_id"])
        close_messages(con, j["job_id"], "The job's background runner stopped before the message reached Claude.")
        lost.append(j["job_id"])
        notify("interrupted", _row(con, j["job_id"]), msg)
    return lost


# ----------------------------------------------------------- notifications ---

_LABELS = {"completed": "Claude finished", "failed": "Claude job failed",
           "waiting_for_approval": "Claude needs your approval", "interrupted": "Claude job interrupted",
           "cancelled": "Claude job cancelled"}


def notify(event: str, row: Optional[sqlite3.Row], summary: str, extra: Optional[dict] = None) -> None:
    if row is None or event not in NOTIFY_EVENTS or not (SLACK_URL or WEBHOOK_URL):
        return
    summary = clip(redact(summary or ""), 600)
    name = row["session_name"] or row["session_id"]
    payload = {"event": event, "job_id": row["job_id"], "status": row["status"], "session_id": row["session_id"],
               "session_name": name, "project": row["project"], "summary": summary, "at": iso(time.time()),
               "elapsed_seconds": _elapsed(row), **(extra or {})}
    targets = []
    if SLACK_URL:
        text = f"*{_LABELS.get(event, event)}*: {name}\nJob `{row['job_id']}` · {row['project']}\n{summary}"
        if extra and extra.get("approval_id"):
            text += f"\nApproval id: `{extra['approval_id']}` (answer it in ChatGPT with respond_to_approval)"
        targets.append((SLACK_URL, json.dumps({"text": text}).encode(), {}))
    if WEBHOOK_URL:
        body = json.dumps(payload, ensure_ascii=False).encode()
        headers = {}
        if WEBHOOK_SECRET:
            headers["X-CSM-Signature"] = "sha256=" + hmac.new(WEBHOOK_SECRET.encode(), body, hashlib.sha256).hexdigest()
        targets.append((WEBHOOK_URL, body, headers))
    con = db()
    for url, body, headers in targets:
        err = None
        for attempt in range(2):
            try:
                req = urllib.request.Request(url, data=body, method="POST",
                                             headers={"Content-Type": "application/json",
                                                      "User-Agent": "longleash", **headers})
                with urllib.request.urlopen(req, timeout=10, context=tls_context()) as r:
                    r.read(200)
                err = None
                break
            except Exception as e:  # noqa: BLE001 - a failed notification must never stop a job
                err = f"{type(e).__name__}: {e}"
                time.sleep(1 + attempt)
        kind = "Slack" if url == SLACK_URL else "webhook"
        add_event(con, row["job_id"], "notification",
                  f"{kind} notification '{event}' " + ("sent" if err is None else f"failed: {err}"), progress=False)


# ------------------------------------------------------------------ status ---


def _elapsed(row: sqlite3.Row) -> Optional[float]:
    if not row["started_at"]:
        return None
    return round((row["finished_at"] or time.time()) - row["started_at"], 1)


def _approvals(con: sqlite3.Connection, job_id: str, pending_only: bool = True) -> list[dict]:
    q = "SELECT * FROM approvals WHERE job_id=?" + (" AND status='pending'" if pending_only else "") + " ORDER BY created_at"
    out = []
    for a in con.execute(q, (job_id,)).fetchall():
        d = {"approval_id": a["approval_id"], "tool": a["tool_name"], "request": a["request"], "status": a["status"],
             "asked_at": iso(a["created_at"])}
        if a["reason"]:
            d["reason"] = a["reason"]
        if a["status"] == "pending":
            d["expires_at"] = iso(a["created_at"] + APPROVAL_TIMEOUT)
        else:
            d["decided_at"] = iso(a["decided_at"])
            if a["decision_note"]:
                d["note"] = a["decision_note"]
        out.append(d)
    return out


def _brief(row: sqlite3.Row) -> dict:
    d = {"job_id": row["job_id"], "status": row["status"], "kind": row["kind"], "session_id": row["session_id"],
         "session_name": row["session_name"], "project": row["project"], "created_at": iso(row["created_at"]),
         "started_at": iso(row["started_at"]), "finished_at": iso(row["finished_at"]),
         "elapsed_seconds": _elapsed(row), "prompt": clip(redact(row["prompt"]), 200),
         "latest_progress": row["last_progress"], "error": redact(row["error"]) if row["error"] else None}
    return {k: v for k, v in d.items() if v is not None}


def _live_state(con: sqlite3.Connection, row: sqlite3.Row, opts: dict) -> dict:
    """The session's state as of now, for a job still waiting to start."""
    ahead = con.execute(f"SELECT job_id, status FROM jobs WHERE session_id=? AND status IN {ACTIVE} LIMIT 1",
                        (row["session_id"],)).fetchone()
    if ahead is not None:
        return {"state": "remote_job", "executing": True, "safe_to_run_now": False, "checked_at": iso(time.time()),
                "summary": f"Job {ahead['job_id']}, sent through this server, is {ahead['status']} in this session. "
                           "This one starts after it."}
    last = con.execute("SELECT MAX(finished_at) FROM jobs WHERE session_id=?", (row["session_id"],)).fetchone()[0]
    return session_state(opts, row["project"], last, claude_processes())


def status(job_id: str) -> dict:
    con = db()
    row = _row(con, job_id)
    if row is None:
        raise LookupError(f"No job with id {job_id}. Call list_jobs to see recent jobs.")
    d = _brief(row)
    opts = _opts(row)
    d.update({"permission_mode": row["permission_mode"], "model": row["model"], "effort": row["effort"],
              "settings_from": settings_text(opts.get("settings_from")),
              "when_open": opts.get("when_open") if row["kind"] == "send_prompt" and not opts.get("fork") else None,
              "settings_note": " ".join(opts["settings_notes"]) if opts.get("settings_notes") else None,
              "waiting_reason": row["waiting_reason"], "latest_progress_at": iso(row["last_progress_at"]),
              "progress_events": row["event_count"], "tool_calls": row["tool_calls"]})
    if row["result_session_id"] and row["result_session_id"] != row["session_id"]:
        d["ran_in_session"] = row["result_session_id"]
    if opts.get("fork"):
        d["forked"] = ("This job ran in a copy of the session because " + opts["fork_reason"]
                       if opts.get("fork_reason") else "This job ran in a copy of the session.")
    if row["status"] == "queued":
        ahead = con.execute(f"SELECT COUNT(*) FROM jobs WHERE session_id=? AND created_at<? AND status IN "
                            f"('queued',{','.join(repr(s) for s in ACTIVE)})",
                            (row["session_id"], row["created_at"])).fetchone()[0]
        d["jobs_ahead_on_this_session"] = ahead
        if row["kind"] == "send_prompt" and not opts.get("fork"):
            d["session_state"] = _live_state(con, row, opts)
    msgs = messages(con, job_id)
    if msgs:
        d["messages"] = msgs
    pending = _approvals(con, job_id)
    if pending:
        d["pending_approvals"] = pending
        d["next_step"] = ("Claude is waiting for permission. Show the user each request and ask them; then call "
                          "respond_to_approval with their decision.")
    elif row["status"] in FINAL:
        d["next_step"] = "Call get_job_result for Claude's response."
    else:
        d["next_step"] = "Call get_job_progress for what Claude has done so far, or check again later."
    if row["status"] in FINAL:
        d.update({**_costs(row), "num_turns": row["num_turns"]})
        if row["result_text"]:
            d["result_preview"] = clip(redact(row["result_text"]), 300)
    else:
        d["watch_on_this_mac"] = f"cd {shlex.quote(str(HERE))} && .venv/bin/python jobs.py watch {job_id}"
    desk = _desktop_info(row, opts)
    if desk:
        d["claude_desktop"] = desk
    return {k: v for k, v in d.items() if v is not None}


def progress(job_id: str, since: int = 0, limit: int = 50) -> dict:
    con = db()
    row = _row(con, job_id)
    if row is None:
        raise LookupError(f"No job with id {job_id}.")
    limit = max(1, min(limit, 200))
    evs = con.execute("SELECT seq, at, kind, text FROM events WHERE job_id=? AND seq>? ORDER BY seq LIMIT ?",
                      (job_id, max(0, since), limit)).fetchall()
    last = evs[-1]["seq"] if evs else max(0, since)
    out = {"job_id": job_id, "status": row["status"], "elapsed_seconds": _elapsed(row),
           "events": [{"seq": e["seq"], "at": iso(e["at"]), "kind": e["kind"], "text": e["text"]} for e in evs],
           "next_since": last, "more": last < row["event_count"]}
    pending = _approvals(con, job_id)
    if pending:
        out["pending_approvals"] = pending
    if row["status"] in FINAL:
        out["note"] = "The job has finished; get_job_result has the full response."
    return {k: v for k, v in out.items() if v is not None}


def result(job_id: str, max_chars: int = 20000) -> dict:
    con = db()
    row = _row(con, job_id)
    if row is None:
        raise LookupError(f"No job with id {job_id}.")
    d = _brief(row)
    d["finished"] = row["status"] in FINAL
    try:
        files = json.loads(row["files_changed"] or "[]")
    except ValueError:
        files = []
    if d["finished"]:
        text = redact(row["result_text"] or "")
        d.update({"response": text[:max_chars] + ("…" if len(text) > max_chars else ""),
                  "response_chars": len(text), "files_changed": files, "tool_calls": row["tool_calls"],
                  **_costs(row), "num_turns": row["num_turns"],
                  "duration_seconds": round(row["duration_ms"] / 1000, 1) if row["duration_ms"] else None,
                  "approvals": _approvals(con, job_id, pending_only=False) or None})
        if row["result_session_id"] and row["result_session_id"] != row["session_id"]:
            d["ran_in_session"] = row["result_session_id"]
        warns = [e["text"] for e in con.execute("SELECT text FROM events WHERE job_id=? AND kind='warning' ORDER BY seq",
                                                 (job_id,))]
        if warns:
            d["warnings"] = warns
        desk = _desktop_info(row, _opts(row))
        if desk:
            d["claude_desktop"] = desk
    else:
        last = con.execute("SELECT text FROM events WHERE job_id=? AND kind='assistant' ORDER BY seq DESC LIMIT 1",
                           (job_id,)).fetchone()
        d.update({"partial_response": last["text"] if last else None, "files_changed_so_far": files,
                  "pending_approvals": _approvals(con, job_id) or None,
                  "note": "Claude is still working; this is what it has said so far."})
    return {k: v for k, v in d.items() if v is not None}


def list_jobs(status_filter: Optional[str] = None, session: Optional[str] = None, limit: int = 20) -> list[dict]:
    con = db()
    q, args = "SELECT * FROM jobs WHERE 1=1", []
    if status_filter == "active":
        q += f" AND status IN ('queued',{','.join(repr(s) for s in ACTIVE)})"
    elif status_filter == "finished":
        q += f" AND status IN {FINAL}"
    elif status_filter:
        if status_filter not in STATUSES:
            raise ValueError(f"status must be one of: active, finished, {', '.join(STATUSES)}.")
        q += " AND status=?"
        args.append(status_filter)
    if session:
        q += " AND (session_id=? OR lower(session_name) LIKE ? OR result_session_id=?)"
        args += [session, f"%{session.lower()}%", session]
    q += " ORDER BY created_at DESC LIMIT ?"
    args.append(max(1, min(limit, 200)))
    out = []
    for r in con.execute(q, args).fetchall():
        d = _brief(r)
        n = con.execute("SELECT COUNT(*) FROM approvals WHERE job_id=? AND status='pending'", (r["job_id"],)).fetchone()[0]
        if n:
            d["pending_approvals"] = n
        if r["waiting_reason"]:
            d["waiting_reason"] = r["waiting_reason"]
        out.append(d)
    return out


def known_session(session: str) -> Optional[sqlite3.Row]:
    """A session this server created (it may have no transcript yet)."""
    con = db()
    return con.execute(
        "SELECT * FROM jobs WHERE kind='start_session' AND (session_id=? OR result_session_id=? OR lower(session_name)=?) "
        "ORDER BY created_at DESC LIMIT 1", (session, session, session.lower())).fetchone()


def made_session(session: str) -> Optional[sqlite3.Row]:
    """The latest job that made this session: a new session, or a copy (fork) of another."""
    con = db()
    return con.execute(
        "SELECT * FROM jobs WHERE result_session_id IS NOT NULL AND (result_session_id=? OR (kind='start_session' "
        "AND lower(session_name)=?)) AND (kind='start_session' OR result_session_id<>session_id) "
        "ORDER BY created_at DESC LIMIT 1", (session, session.lower())).fetchone()


# ----------------------------------------------------------------- control ---


# ----------------------------------------------------------------- messages ---
# Messages into a running job. Claude Code's stream-json input takes a user message at any time:
# sent while Claude is working, it joins the conversation after the current tool call finishes
# (Claude reads it before its next step, in the same turn); sent after Claude finished its turn,
# it starts the next turn. --replay-user-messages makes Claude Code echo each message back, with
# our uuid, at the moment it enters the conversation: that echo is the delivery confirmation.
# An interrupt is Claude Code's own control request; the session and its history stay as they are.

RUNNER_CAPS = "steer"
STEERABLE = ("starting", "running", "waiting_for_approval")
MSG_OPEN = ("accepted", "queued", "sent", "interrupting", "interrupted")   # not in Claude's conversation yet
MESSAGE_STATES = {
    "accepted": "Stored by the server; the job's runner passes it to Claude Code within a second or two.",
    "queued": "The prompt of a job that hasn't started yet; it goes in when the job starts.",
    "sent": "Written into the running Claude Code process. Claude Code adds it to the conversation when the "
            "current tool call finishes (or, if Claude has just finished, as the next turn of the same run).",
    "interrupting": "Stopping Claude's current step so this message runs next.",
    "interrupted": "Claude's current step was stopped (nothing already done was undone); the message goes in next.",
    "delivered": "In Claude's conversation: Claude reads it before its next step.",
    "acknowledged": "Claude has responded since reading it (claude_replied is the start of that response).",
    "rejected": "Not delivered; detail says why. Nothing was sent to Claude.",
}
DELIVERED_HOW = {
    "mid_turn": "during Claude's current turn, after the tool call that was running",
    "next_turn": "as the next turn of the same run, because Claude had just finished its turn",
    "after_interrupt": "right after Claude's current step was stopped",
    "job_start": "as the job's first prompt",
}


def _new_message(con: sqlite3.Connection, job_id: Optional[str], session_id: Optional[str], mode: str, text: str,
                 state: str, client_key: Optional[str] = None, detail: Optional[str] = None) -> sqlite3.Row:
    mid = "msg_" + secrets.token_hex(6)
    seq = con.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM job_messages WHERE job_id IS ?", (job_id,)).fetchone()[0]
    now = time.time()
    con.execute("INSERT INTO job_messages (message_id, job_id, session_id, seq, mode, text, uuid, client_key, state, "
                "created_at, detail, closed_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (mid, job_id, session_id, seq, mode, text, str(uuidlib.uuid4()), client_key, state, now, detail,
                 now if state == "rejected" else None))
    return con.execute("SELECT * FROM job_messages WHERE message_id=?", (mid,)).fetchone()


def _message_view(m: sqlite3.Row) -> dict:
    d = {"message_id": m["message_id"], "delivery_mode": m["mode"], "state": m["state"],
         "meaning": MESSAGE_STATES.get(m["state"]), "job_id": m["job_id"], "session_id": m["session_id"],
         "text": clip(m["text"], 300), "accepted_at": iso(m["created_at"]),
         "sent_to_claude_at": iso(m["sent_at"]) if m["sent_at"] else None,
         "interrupted_at": iso(m["interrupted_at"]) if m["interrupted_at"] else None,
         "delivered_at": iso(m["delivered_at"]) if m["delivered_at"] else None,
         "delivered_how": DELIVERED_HOW.get(m["delivered_how"] or "", m["delivered_how"]),
         "acknowledged_at": iso(m["acknowledged_at"]) if m["acknowledged_at"] else None,
         "claude_replied": clip(m["ack_text"], 300) if m["ack_text"] else None,
         "detail": m["detail"]}
    return {k: v for k, v in d.items() if v is not None}


def messages(con: sqlite3.Connection, job_id: str) -> list[dict]:
    return [_message_view(m) for m in con.execute(
        "SELECT * FROM job_messages WHERE job_id=? ORDER BY seq DESC LIMIT 30", (job_id,)).fetchall()][::-1]


def message_status(message_id: str) -> dict:
    con = db()
    m = con.execute("SELECT * FROM job_messages WHERE message_id=?", ((message_id or "").strip(),)).fetchone()
    if m is None:
        raise LookupError(f"No message with id {message_id}.")
    d = _message_view(m)
    if m["job_id"]:
        row = _row(con, m["job_id"])
        if row is not None:
            d["job_status"] = row["status"]
    return d


def initial_message(con: sqlite3.Connection, job_id: str) -> Optional[sqlite3.Row]:
    return con.execute("SELECT * FROM job_messages WHERE job_id=? AND mode IN ('queue','start') ORDER BY seq LIMIT 1",
                       (job_id,)).fetchone()


def close_messages(con: sqlite3.Connection, job_id: str, reason: str) -> None:
    """Mark the job's messages that never reached Claude as rejected (each one once)."""
    now = time.time()
    for m in con.execute(f"SELECT message_id, mode FROM job_messages WHERE job_id=? AND state IN "
                         f"({','.join('?' * len(MSG_OPEN))})", (job_id, *MSG_OPEN)).fetchall():
        cur = con.execute(f"UPDATE job_messages SET state='rejected', detail=?, closed_at=? WHERE message_id=? AND "
                          f"state IN ({','.join('?' * len(MSG_OPEN))})", (reason, now, m["message_id"], *MSG_OPEN))
        if cur.rowcount and m["mode"] in ("send_now", "interrupt"):
            add_event(con, job_id, "message_rejected",
                      f"Message {m['message_id']} didn't reach Claude: {reason} (message id {m['message_id']})")
            audit(con, "message_rejected", job_id, None, message_id=m["message_id"], reason=reason)


def close_stale_messages() -> None:
    """Messages left open on jobs that have ended (a race with the job's end, or an older runner)."""
    con = db()
    for r in con.execute(f"SELECT DISTINCT m.job_id FROM job_messages m JOIN jobs j ON j.job_id=m.job_id WHERE "
                         f"m.state IN ({','.join('?' * len(MSG_OPEN))}) AND j.status IN "
                         f"({','.join('?' * len(FINAL))})", (*MSG_OPEN, *FINAL)).fetchall():
        close_messages(con, r["job_id"], "The job ended before the message reached Claude.")


def _reject(con: sqlite3.Connection, job_id: Optional[str], session_id: Optional[str], mode: str, text: str,
            why: str, client_key: Optional[str]) -> dict:
    m = _new_message(con, job_id, session_id, mode, text, "rejected", client_key, why)
    audit(con, "message_rejected", job_id, session_id, message_id=m["message_id"], delivery_mode=mode, reason=why,
          text=clip(redact(text), 500))
    out = _message_view(m)
    out["delivered"] = False
    return out


def steer(text: str, mode: str, job_id: Optional[str] = None, session_ids: Optional[list[str]] = None,
          permission_mode: Optional[str] = None, client_key: Optional[str] = None, allow_repeat: bool = False,
          wait: float = 3.0) -> dict:
    """Pass a message to the Claude Code run of an active job: send_now (at the next safe point) or interrupt.

    Never falls back to another mode: if the message can't go into a running job, it is rejected
    with the reason, and nothing reaches Claude."""
    if mode not in ("send_now", "interrupt"):
        raise ValueError("delivery_mode must be send_now or interrupt here.")
    text = (text or "").strip()
    if not text:
        raise ValueError("The message is empty.")
    if len(text) > 100_000:
        raise ValueError("The message is too long (100,000 characters at most).")
    con = db()
    ids = [i for i in (session_ids or []) if i]
    if job_id:
        row = _row(con, job_id)
        if row is None:
            raise LookupError(f"No job with id {job_id}. Call list_jobs to see recent jobs.")
    else:
        if not ids:
            raise ValueError("Say which session or job.")
        q = ",".join("?" * len(ids))
        row = con.execute(f"SELECT * FROM jobs WHERE (session_id IN ({q}) OR result_session_id IN ({q})) AND status IN "
                          f"({','.join('?' * len(STEERABLE))}) ORDER BY created_at DESC LIMIT 1",
                          (*ids, *ids, *STEERABLE)).fetchone()
        if row is None:
            queued = con.execute(f"SELECT job_id FROM jobs WHERE (session_id IN ({q}) OR result_session_id IN ({q})) "
                                 f"AND status='queued' ORDER BY created_at LIMIT 1", (*ids, *ids)).fetchone()
            holder = None
            try:
                holder = next((p for p in claude_processes() if any(i in p["ids"] for i in ids)), None)
            except Exception:  # noqa: BLE001
                holder = None
            if holder is not None:
                why = (f"This session is open in {app_name(holder)} (process {holder['pid']}), not in a job run by "
                       f"this server. Only the program that started a Claude Code process can write into it, and "
                       f"Claude Code offers no supported way for another program to attach to a running session, "
                       f"so {mode} can't reach it. Type the message in {app_name(holder)}, or use "
                       f"delivery_mode='queue' to run it once the session is free (when_open='fork' runs it in "
                       f"a copy now).")
            elif queued is not None:
                why = (f"The session's job {queued['job_id']} is queued and hasn't started, so there's no running "
                       f"Claude to send it to. Use delivery_mode='queue' to run it after that job, or send it again "
                       f"once the job is running.")
            else:
                why = ("Nothing is running in this session. Use delivery_mode='queue' to send it as a new prompt "
                       "(it starts right away).")
            return _reject(con, None, ids[0], mode, text, why, client_key)
    sid = row["result_session_id"] or row["session_id"]
    permission_mode = normalize_mode(permission_mode)
    if permission_mode and permission_mode != row["permission_mode"]:
        raise ValueError(f"Job {row['job_id']} runs in permission mode {row['permission_mode']}; a message can't "
                         f"change that. Leave permission_mode out, or use delivery_mode='queue' for a new job.")
    why = None
    if row["status"] == "queued":
        why = (f"Job {row['job_id']} is queued and hasn't started, so there's no running Claude to send it to. "
               f"Use delivery_mode='queue' to run it after that job.")
    elif row["status"] in FINAL:
        why = (f"Job {row['job_id']} has already ended ({row['status']}). Use delivery_mode='queue' to send it as a "
               f"follow-up prompt.")
    elif row["cancel_requested"]:
        why = f"Job {row['job_id']} is being cancelled."
    elif RUNNER_CAPS not in (row["runner_caps"] or "").split(","):
        why = (f"Job {row['job_id']} was started by an earlier version of this server, whose runner can't take "
               f"messages while it runs. Use delivery_mode='queue' to send it after the job.")
    if why:
        return _reject(con, row["job_id"], sid, mode, text, why, client_key)
    con.execute("BEGIN IMMEDIATE")
    try:
        dup = None
        if client_key:
            dup = con.execute("SELECT * FROM job_messages WHERE job_id=? AND client_key=?",
                              (row["job_id"], client_key)).fetchone()
        elif not allow_repeat:
            dup = con.execute("SELECT * FROM job_messages WHERE job_id=? AND mode=? AND text=? AND created_at>? AND "
                              "state<>'rejected' ORDER BY created_at DESC LIMIT 1",
                              (row["job_id"], mode, text, time.time() - 120)).fetchone()
        m = dup or _new_message(con, row["job_id"], sid, mode, text, "accepted", client_key)
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    if dup is None:
        audit(con, "message_accepted", row["job_id"], sid, message_id=m["message_id"], delivery_mode=mode,
              text=clip(redact(text), 2000))
        add_event(con, row["job_id"], "message",
                  f"Message {m['message_id']} ({mode}) accepted: {clip(text, 300)}")
    end = time.time() + wait
    while time.time() < end and m["state"] == "accepted":
        time.sleep(0.25)
        m = con.execute("SELECT * FROM job_messages WHERE message_id=?", (m["message_id"],)).fetchone()
    out = _message_view(m)
    out.update({"target_job": row["job_id"], "target_session": sid, "job_status": _row(con, row["job_id"])["status"]})
    if dup is not None:
        out["duplicate"] = "The same message was sent to this job moments ago; this is that message."
    out["next_step"] = ("Call get_message_status with the message_id to see when Claude has it (delivered, then "
                        "acknowledged), or follow the job with get_job_progress.")
    return out


def cancel(job_id: str) -> dict:
    con = db()
    row = _row(con, job_id)
    if row is None:
        raise LookupError(f"No job with id {job_id}.")
    if row["status"] in FINAL:
        raise RuntimeError(f"The job already finished ({row['status']}).")
    if row["status"] == "queued":
        cur = con.execute("UPDATE jobs SET status='cancelled', finished_at=?, waiting_reason=NULL "
                          "WHERE job_id=? AND status='queued'", (time.time(), job_id))
        if cur.rowcount:
            add_event(con, job_id, "cancelled", "Cancelled before it started.")
            close_messages(con, job_id, "The job was cancelled before it started.")
            audit(con, "cancel", job_id, row["session_id"], stage="queued")
            dispatch()
            return status(job_id)
    con.execute("UPDATE jobs SET cancel_requested=1 WHERE job_id=?", (job_id,))
    audit(con, "cancel", job_id, row["session_id"], stage=row["status"])
    add_event(con, job_id, "cancelling", "Cancel requested; stopping Claude.")
    d = status(job_id)
    d["note"] = "Stopping Claude. Work already done (file edits, commands) is not undone. Check again in a few seconds."
    return d


def respond(approval_id: str, decision: str, note: Optional[str] = None) -> dict:
    if not REMOTE_APPROVALS:
        raise PermissionError("Answering approvals remotely is turned off (CSM_REMOTE_APPROVALS=0).")
    if decision not in ("allow", "deny"):
        raise ValueError("decision must be 'allow' or 'deny'.")
    con = db()
    a = con.execute("SELECT * FROM approvals WHERE approval_id=?", (approval_id,)).fetchone()
    if a is None:
        raise LookupError(f"No approval request with id {approval_id}.")
    if a["status"] != "pending":
        raise RuntimeError(f"That request was already {a['status']}.")
    cur = con.execute("UPDATE approvals SET status=?, decided_at=?, decision_note=?, decided_via='mcp' "
                      "WHERE approval_id=? AND status='pending'",
                      ("allowed" if decision == "allow" else "denied", time.time(), (note or "")[:2000] or None,
                       approval_id))
    if not cur.rowcount:
        raise RuntimeError("That request was answered or expired a moment ago.")
    row = _row(con, a["job_id"])
    audit(con, "approval_" + ("allowed" if decision == "allow" else "denied"), a["job_id"], row["session_id"],
          approval_id=approval_id, tool=a["tool_name"], request=a["request"], note=note)
    return {"approval_id": approval_id, "decision": decision, "job_id": a["job_id"],
            "note": "Passed to Claude, which continues within a second or two. Check get_job_progress."}


# ------------------------------------------------------------------ runner ---


def _tool_preview(tool: str, inp: dict) -> str:
    if not isinstance(inp, dict):
        return clip(redact(str(inp)), TOOL_CLIP)
    if tool == "Bash":
        s = inp.get("command", "")
        if inp.get("description"):
            s = f"{s}  ({inp['description']})"
    elif tool in ("Edit", "MultiEdit"):
        s = f"{inp.get('file_path')}: replace {clip(inp.get('old_string', ''), 300)!r} with {clip(inp.get('new_string', ''), 300)!r}"
        if tool == "MultiEdit":
            s = f"{inp.get('file_path')}: {len(inp.get('edits') or [])} edits"
    elif tool == "Write":
        s = f"{inp.get('file_path')}: write {len(inp.get('content') or '')} characters: {clip(inp.get('content', ''), 300)}"
    elif tool in ("Read", "NotebookEdit"):
        s = str(inp.get("file_path") or inp.get("notebook_path"))
    elif tool in ("WebFetch", "WebSearch"):
        s = str(inp.get("url") or inp.get("query"))
    else:
        s = json.dumps(inp, ensure_ascii=False)
    return clip(redact(s), TOOL_CLIP)


def _result_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for c in content:
            if isinstance(c, dict):
                parts.append(c.get("text") or ("[image]" if c.get("type") == "image" else ""))
        return "\n".join(p for p in parts if p)
    return str(content or "")


class Runner:
    def __init__(self, job_id: str):
        self.job_id = job_id
        self.con = db()
        self.q: "queue.Queue[tuple[str, Optional[str]]]" = queue.Queue()
        self.proc: Optional[subprocess.Popen] = None
        self.pending: dict[str, tuple[str, dict, float]] = {}   # request_id -> (approval_id, input, asked_at)
        self.result: Optional[dict] = None
        self.files: list[str] = []
        self.tool_calls = 0
        self.session_seen: Optional[str] = None
        self.stderr_tail: list[str] = []
        self.cancel_stage = 0
        self.cancel_at = 0.0
        self.timed_out = False
        self.stdin_closed = False
        self.result_at = 0.0
        self.cost_baseline: Optional[float] = None
        self.watch_ids: set[str] = set()
        self.started_at = 0.0
        self.next_open_check = 0.0
        self.opened_elsewhere: set[int] = set()
        self.results_seen = 0
        self.inflight: dict[str, dict] = {}            # uuid -> message written to Claude, not echoed back yet
        self.awaiting_ack: list[str] = []              # delivered message ids Claude hasn't responded to yet
        self.interrupting: Optional[tuple[str, float]] = None   # (message_id, since)

    # -- plumbing
    def send(self, obj: dict) -> None:
        if self.proc is None or self.stdin_closed or self.proc.stdin is None:
            return
        try:
            self.proc.stdin.write(json.dumps(obj) + "\n")
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError, ValueError):
            self.stdin_closed = True

    def close_stdin(self) -> None:
        if self.proc is not None and self.proc.stdin and not self.stdin_closed:
            try:
                self.proc.stdin.close()
            except OSError:
                pass
        self.stdin_closed = True

    def event(self, kind: str, text: str, progress: bool = True) -> None:
        add_event(self.con, self.job_id, kind, text, progress)

    def _reader(self, stream, tag: str) -> None:
        for line in stream:
            self.q.put((tag, line))
        self.q.put((tag + "_eof", None))

    # -- run
    def run(self) -> None:
        con = self.con
        now = time.time()
        cur = con.execute("UPDATE jobs SET status='running', runner_pid=?, started_at=?, heartbeat_at=?, runner_caps=? "
                          "WHERE job_id=? AND status='starting'", (os.getpid(), now, now, RUNNER_CAPS, self.job_id))
        if not cur.rowcount:
            return
        job = _row(con, self.job_id)
        if job["cancel_requested"]:
            self.finish("cancelled", error="Cancelled before Claude started.")
            return
        if KEEP_AWAKE and shutil.which("caffeinate"):
            try:
                subprocess.Popen(["caffeinate", "-i", "-w", str(os.getpid())], stdin=subprocess.DEVNULL,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except OSError:
                pass
        opts = _opts(job)
        self.cost_baseline = self._cost_baseline(job, opts)
        self.started_at = now
        if job["kind"] == "send_prompt" and not opts.get("fork"):
            self.watch_ids = set(opts.get("chain_ids") or []) | {job["session_id"]}
        cmd = [claude_bin(), "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose",
               "--replay-user-messages", "--permission-prompt-tool", "stdio", "--permission-mode", job["permission_mode"],
               "--disallowedTools", "AskUserQuestion"]
        cmd += ["--settings", json.dumps({"permissions": {"deny": protected_rules()}})]
        if job["kind"] == "start_session":
            cmd += ["--session-id", job["session_id"]]
            if opts.get("name"):
                cmd += ["--name", opts["name"]]
        else:
            cmd += ["--resume", job["session_id"]]
            if opts.get("fork"):
                cmd += ["--fork-session"]
                if opts.get("name"):
                    cmd += ["--name", opts["name"]]   # the copy gets its own name; the original keeps its own
        if job["permission_mode"] == "bypassPermissions":
            g = grant_for(job["project"])
            mode_src = (opts.get("settings_from") or {}).get("permission_mode") or {"source": "call"}
            if not (g and g.get("bypass_permissions")) and mode_src.get("source") == "call":
                self.finish("failed", error="bypassPermissions is no longer approved for this folder, so the job "
                                            "didn't start.")
                return
            if not (g and g.get("bypass_permissions")):
                # bypass came from a default, not from the call: run in Manual mode rather than not at all
                cmd[cmd.index("--permission-mode") + 1] = "default"
                opts.setdefault("settings_from", {})["permission_mode"] = {"source": "approval_ended",
                                                                           "instead_of": "bypassPermissions"}
                con.execute("UPDATE jobs SET permission_mode='default', options=? WHERE job_id=?",
                            (json.dumps(opts), self.job_id))
                audit(con, "bypass_default_ended", self.job_id, job["session_id"], project=job["project"],
                      default_was=_source_text(mode_src, "permission_mode"))
                self.event("settings", "This folder's default was bypassPermissions, but its approval for that ended "
                                       "before the job started, so Claude runs in Manual mode and asks before risky "
                                       "actions.")
            else:
                audit(con, "bypass_permissions_used", self.job_id, job["session_id"], project=job["project"],
                      approved_folder=g["folder"], approved_at=g.get("granted_at"),
                      source=_source_text(mode_src, "permission_mode"))
                self.event("bypass", f"Claude runs with bypassPermissions: it won't ask before any action. This "
                                     f"folder was approved for it on {g.get('granted_at') or 'an earlier date'}"
                                     + ("" if mode_src.get("source") == "call" else
                                        f"; the mode came from the {_source_text(mode_src, 'permission_mode')}") + ".")
        if job["model"]:
            cmd += ["--model", job["model"]]
        if job["effort"]:
            cmd += ["--effort", job["effort"]]
        budget = opts.get("max_budget_usd") or MAX_BUDGET_USD
        if budget:
            cmd += ["--max-budget-usd", str(budget)]
        if not os.path.isdir(job["project"]):
            self.finish("failed", error=f"The project folder {job['project']} doesn't exist any more.")
            return
        if not signed_in(force=True):   # a signed-out run would still write an error turn into the session
            self.finish("failed", error=SIGN_IN_NEEDED)
            return
        try:
            self.proc = subprocess.Popen(cmd, cwd=job["project"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                         stderr=subprocess.PIPE, env=child_env(), text=True, encoding="utf-8",
                                         errors="replace", bufsize=1, start_new_session=True)
        except OSError as e:
            self.finish("failed", error=f"Couldn't start Claude ({cmd[0]}): {e}")
            return
        con.execute("UPDATE jobs SET claude_pid=? WHERE job_id=?", (self.proc.pid, self.job_id))
        how = "a copy of the session" if opts.get("fork") else ("a new session" if job["kind"] == "start_session"
                                                               else "the session")
        self.event("started", f"Claude Code started in {how} ({job['project']}), permission mode "
                              f"{cmd[cmd.index('--permission-mode') + 1]}"
                              + (f", model {job['model']}" if job["model"] else "")
                              + (f", effort {job['effort']}" if job["effort"] else "") + ".")
        threading.Thread(target=self._reader, args=(self.proc.stdout, "out"), daemon=True).start()
        threading.Thread(target=self._reader, args=(self.proc.stderr, "err"), daemon=True).start()
        self.send({"type": "control_request", "request_id": "csm_init",
                   "request": {"subtype": "initialize", "hooks": None}})
        first = initial_message(con, self.job_id)
        uid = first["uuid"] if first is not None else str(uuidlib.uuid4())
        self.send({"type": "user", "message": {"role": "user", "content": job["prompt"]},
                   "parent_tool_use_id": None, "session_id": job["session_id"], "uuid": uid})
        if first is not None:
            con.execute("UPDATE job_messages SET state='sent', sent_at=? WHERE message_id=?", (time.time(),
                                                                                                first["message_id"]))
            self.inflight[uid] = {"message_id": first["message_id"], "results": 0, "how": "job_start", "mode": "queue"}
        self.loop(job)

    def _cost_baseline(self, job: sqlite3.Row, opts: dict) -> Optional[float]:
        """The session's running cost before this job, when known.

        Claude Code reports total_cost_usd as a running total: a resumed session starts from what
        all its earlier work cost. A new session starts at zero. For a resumed session the starting
        point is known only from our own previous job there, and only if nothing else has used the
        session since (its transcript is unchanged since that job finished).
        """
        if job["kind"] == "start_session":
            return 0.0
        if opts.get("fork"):
            return None
        prev = self.con.execute(
            "SELECT session_cost_usd, finished_at FROM jobs WHERE result_session_id=? AND job_id<>? "
            "AND session_cost_usd IS NOT NULL AND finished_at IS NOT NULL ORDER BY finished_at DESC LIMIT 1",
            (job["session_id"], self.job_id)).fetchone()
        if prev is None:
            return None
        path = opts.get("transcript") or next(iter(glob.glob(os.path.expanduser(
            f"~/.claude/projects/*/{glob.escape(job['session_id'])}.jsonl"))), None)
        try:
            if not path or os.path.getmtime(path) > prev["finished_at"] + 10:
                return None
        except OSError:
            return None
        return prev["session_cost_usd"]

    def loop(self, job: sqlite3.Row) -> None:
        deadline = time.time() + JOB_TIMEOUT
        last_poll = 0.0
        out_done = err_done = False
        exited_at = 0.0
        while True:
            try:
                tag, line = self.q.get(timeout=0.5)
            except queue.Empty:
                tag, line = None, None
            if tag == "out" and line:
                self.handle(line)
            elif tag == "err" and line:
                if len(self.stderr_tail) < 400:
                    self.stderr_tail.append(line.rstrip())
            elif tag == "out_eof":
                out_done = True
            elif tag == "err_eof":
                err_done = True
            if out_done and err_done and self.q.empty():
                break
            now = time.time()
            # Claude has exited but something it started still holds its output open: stop waiting.
            if self.proc.poll() is not None and self.q.empty():
                exited_at = exited_at or now
                if now - exited_at > 5:
                    break
            if now - last_poll >= 1.0:
                last_poll = now
                self.poll(now, deadline)
        try:
            self.proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            _kill_group(self.proc.pid, signal.SIGKILL)
        self.conclude()

    def poll(self, now: float, deadline: float) -> None:
        con = self.con
        row = con.execute("SELECT cancel_requested FROM jobs WHERE job_id=?", (self.job_id,)).fetchone()
        con.execute("UPDATE jobs SET heartbeat_at=? WHERE job_id=?", (now, self.job_id))
        if self.pending:
            self.deliver_decisions(now)
        if not row["cancel_requested"]:
            self.pump_messages(now)
        if (row["cancel_requested"] or (now > deadline and not self.timed_out)) and self.cancel_stage == 0:
            if not row["cancel_requested"]:
                self.timed_out = True
                self.event("timeout", f"Stopped after the {JOB_TIMEOUT // 60}-minute limit (CSM_JOB_TIMEOUT).")
            for rid, (aid, _inp, _t) in list(self.pending.items()):
                con.execute("UPDATE approvals SET status='cancelled' WHERE approval_id=? AND status='pending'", (aid,))
                self.send(self._deny(rid, "The job was cancelled."))
            self.pending.clear()
            self.send({"type": "control_request", "request_id": "csm_interrupt",
                       "request": {"subtype": "interrupt"}})
            self.cancel_stage, self.cancel_at = 1, now
        elif self.cancel_stage == 1 and now - self.cancel_at > 15:
            self.close_stdin()
            _kill_group(self.proc.pid, signal.SIGTERM)
            self.cancel_stage = 2
        elif self.cancel_stage == 2 and now - self.cancel_at > 25:
            _kill_group(self.proc.pid, signal.SIGKILL)
            self.cancel_stage = 3
        if self.watch_ids and now >= self.next_open_check:
            self.next_open_check = now + 10
            self.check_opened_elsewhere()
        if self.result is not None:
            # A message written before Claude finished becomes the next turn: keep the input open for it
            # (bounded, in case Claude Code never takes it; finish() then reports it as not delivered).
            if (self.inflight or self.interrupting) and now - self.result_at < 90 and not self.cancel_stage:
                return
            self.close_stdin()
            if now - self.result_at > 30 and self.proc.poll() is None:
                _kill_group(self.proc.pid, signal.SIGTERM)

    def pump_messages(self, now: float) -> None:
        """Pass accepted messages to Claude Code, in order. An interrupt holds back everything after it."""
        con = self.con
        if self.interrupting is not None:
            mid, since = self.interrupting
            if now - since > 30:
                self.interrupting = None
                reason = ("Claude didn't stop within 30 seconds of the interrupt, so the message wasn't sent (it was "
                          "not sent as send_now instead).")
                cur = con.execute("UPDATE job_messages SET state='rejected', detail=?, closed_at=? WHERE message_id=? "
                                  "AND state='interrupting'", (reason, now, mid))
                if cur.rowcount:
                    self.event("message_rejected", f"Message {mid} didn't reach Claude: {reason} (message id {mid})")
                    audit(con, "message_rejected", self.job_id, None, message_id=mid, reason=reason)
            return
        if self.proc is None or self.stdin_closed or self.cancel_stage:
            return
        for m in con.execute("SELECT * FROM job_messages WHERE job_id=? AND state='accepted' AND mode IN "
                             "('send_now','interrupt') ORDER BY seq", (self.job_id,)).fetchall():
            if m["mode"] == "interrupt" and self.result is None:
                for rid, (aid, _inp, _t) in list(self.pending.items()):
                    con.execute("UPDATE approvals SET status='cancelled' WHERE approval_id=? AND status='pending'",
                                (aid,))
                    self.send(self._deny(rid, "Interrupted: the user sent a new instruction."))
                    self.event("approval", f"Request {aid} was withdrawn: the user interrupted with a new instruction.")
                self.pending.clear()
                con.execute("UPDATE jobs SET status='running' WHERE job_id=? AND status='waiting_for_approval'",
                            (self.job_id,))
                self.send({"type": "control_request", "request_id": f"csm_steer_{m['message_id']}",
                           "request": {"subtype": "interrupt"}})
                con.execute("UPDATE job_messages SET state='interrupting' WHERE message_id=? AND state='accepted'",
                            (m["message_id"],))
                self.event("message", f"Stopping Claude's current step for message {m['message_id']} (interrupt).")
                self.interrupting = (m["message_id"], now)
                return
            how = None
            if m["mode"] == "interrupt":
                how = "next_turn"
                con.execute("UPDATE job_messages SET detail=? WHERE message_id=?",
                            ("Claude had already finished its turn, so there was nothing to interrupt.",
                             m["message_id"]))
            self.write_message(m, how)

    def write_message(self, m: sqlite3.Row, how: Optional[str]) -> None:
        self.send({"type": "user", "message": {"role": "user", "content": m["text"]}, "parent_tool_use_id": None,
                   "session_id": self.session_seen or m["session_id"], "uuid": m["uuid"]})
        now = time.time()
        if self.stdin_closed:
            reason = "Claude Code's input had already closed (the run was ending)."
            self.con.execute("UPDATE job_messages SET state='rejected', detail=?, closed_at=? WHERE message_id=?",
                             (reason, now, m["message_id"]))
            self.event("message_rejected", f"Message {m['message_id']} didn't reach Claude: {reason} "
                                           f"(message id {m['message_id']})")
            return
        self.con.execute("UPDATE job_messages SET state='sent', sent_at=? WHERE message_id=?", (now, m["message_id"]))
        if how is None and self.result is not None:
            how = "next_turn"     # Claude had already finished its turn
        self.inflight[m["uuid"]] = {"message_id": m["message_id"], "results": self.results_seen, "how": how,
                                    "mode": m["mode"]}
        self.event("message", f"Message {m['message_id']} passed to Claude Code; it joins the conversation "
                              f"{'now' if self.result is not None else 'when the current tool call finishes'}.",
                   progress=False)

    def message_echoed(self, uid: str) -> None:
        info = self.inflight.pop(uid)
        mid = info["message_id"]
        how = info["how"] or ("mid_turn" if self.results_seen == info["results"] else "next_turn")
        now = time.time()
        self.con.execute("UPDATE job_messages SET state='delivered', delivered_at=?, delivered_how=? WHERE "
                         "message_id=? AND state IN ('sent','interrupted')", (now, how, mid))
        self.awaiting_ack.append(mid)
        if self.result is not None:   # Claude Code started another turn for it: the run isn't over
            self.result = None
        if info["mode"] in ("send_now", "interrupt"):
            self.event("message_delivered", f"Message {mid} reached Claude {DELIVERED_HOW.get(how, how)} "
                                            f"(message id {mid}).")
            audit(self.con, "message_delivered", self.job_id, None, message_id=mid, how=how)

    def interrupted_for(self, ev: dict) -> None:
        mid = self.interrupting[0] if self.interrupting else None
        self.interrupting = None
        m = self.con.execute("SELECT * FROM job_messages WHERE message_id=?", (mid,)).fetchone()
        if m is None or m["state"] != "interrupting":
            return
        now = time.time()
        stopped = (ev.get("subtype") or "") != "success"
        if stopped:
            names = ", ".join(os.path.basename(f) for f in self.files[:10]) + (" ..." if len(self.files) > 10 else "")
            last = self.con.execute("SELECT text FROM events WHERE job_id=? AND kind='assistant' ORDER BY seq DESC "
                                    "LIMIT 1", (self.job_id,)).fetchone()
            partial = (f"Claude was stopped. Work done before that stays as it is (nothing is undone): "
                       f"{self.tool_calls} tool calls so far, {len(self.files)} files changed"
                       + (f" ({names})" if self.files else "") + "."
                       + (f" Its last message: {clip(last['text'], 300)}" if last else ""))
            self.con.execute("UPDATE job_messages SET state='interrupted', interrupted_at=?, detail=? WHERE "
                             "message_id=?", (now, partial, mid))
            self.event("message", f"Interrupted for message {mid}. {partial}")
            audit(self.con, "job_interrupted_by_message", self.job_id, None, message_id=mid,
                  tool_calls=self.tool_calls, files_changed=len(self.files))
        else:
            self.con.execute("UPDATE job_messages SET detail=? WHERE message_id=?",
                             ("Claude had already finished its turn when the interrupt arrived; nothing was cut "
                              "short.", mid))
        m = self.con.execute("SELECT * FROM job_messages WHERE message_id=?", (mid,)).fetchone()
        self.write_message(m, "after_interrupt" if stopped else "next_turn")

    def check_opened_elsewhere(self) -> None:
        """Warn if Claude Desktop or a terminal opens this session while the job is writing to it."""
        for p in claude_processes():
            if (p["pid"] == (self.proc.pid if self.proc else None) or p["pid"] in self.opened_elsewhere
                    or not (self.watch_ids & set(p["ids"])) or not p["start"] or p["start"] < self.started_at - 2):
                continue
            self.opened_elsewhere.add(p["pid"])
            app = app_name(p)
            self.event("warning", f"This session was opened in {app} (process {p['pid']}) while this job was "
                                  f"running. {app} loaded the conversation before this job finished, so it won't "
                                  "know about this job's reply until the session is restarted there. Don't type in "
                                  f"it until this job has finished and {app} has been restarted (quit and reopen it), "
                                  "or the conversation will split.")
            audit(self.con, "opened_elsewhere_during_job", self.job_id, None, pid=p["pid"], app=app)

    def deliver_decisions(self, now: float) -> None:
        con = self.con
        for rid, (aid, inp, asked) in list(self.pending.items()):
            a = con.execute("SELECT status, decision_note FROM approvals WHERE approval_id=?", (aid,)).fetchone()
            if a["status"] == "pending" and now - asked > APPROVAL_TIMEOUT:
                con.execute("UPDATE approvals SET status='expired', decided_at=? WHERE approval_id=? AND status='pending'",
                            (now, aid))
                a = {"status": "expired", "decision_note": None}
                audit(con, "approval_expired", self.job_id, None, approval_id=aid)
            if a["status"] == "pending":
                continue
            if a["status"] == "allowed":
                self.send({"type": "control_response", "response": {
                    "subtype": "success", "request_id": rid,
                    "response": {"behavior": "allow", "updatedInput": inp}}})
                self.event("approval", f"Allowed ({aid})" + (f": {a['decision_note']}" if a["decision_note"] else ""))
            else:
                why = {"denied": "The user denied this request remotely.",
                       "expired": f"No answer within {APPROVAL_TIMEOUT // 60} minutes, so it was denied."}.get(
                    a["status"], "The request was cancelled.")
                if a["decision_note"]:
                    why += f" Their note: {a['decision_note']}"
                self.send(self._deny(rid, why))
                self.event("approval", f"Denied ({aid}): {why}")
            con.execute("UPDATE approvals SET delivered_at=? WHERE approval_id=?", (now, aid))
            del self.pending[rid]
        if not self.pending:
            con.execute("UPDATE jobs SET status='running' WHERE job_id=? AND status='waiting_for_approval'",
                        (self.job_id,))

    @staticmethod
    def _deny(rid: str, message: str) -> dict:
        return {"type": "control_response", "response": {
            "subtype": "success", "request_id": rid,
            "response": {"behavior": "deny", "message": message, "interrupt": False}}}

    def handle(self, line: str) -> None:
        try:
            ev = json.loads(line)
        except ValueError:
            return
        t = ev.get("type")
        if t == "system" and ev.get("subtype") == "init":
            self.session_seen = ev.get("session_id")
            self.con.execute("UPDATE jobs SET result_session_id=? WHERE job_id=?", (self.session_seen, self.job_id))
            self.event("system", f"Session {self.session_seen}, model {ev.get('model')}, "
                                 f"Claude Code {ev.get('claude_code_version') or ''}".strip(), progress=False)
        elif t == "system" and ev.get("subtype") == "compact_boundary":
            self.event("system", "Claude compacted the conversation to free up context.")
        elif t == "assistant":
            if self.awaiting_ack:
                blocks = (ev.get("message") or {}).get("content") or []
                said = next((b.get("text", "") for b in blocks if b.get("type") == "text" and b.get("text", "").strip()),
                            None)
                if said is None:
                    tb = next((b for b in blocks if b.get("type") == "tool_use"), None)
                    said = f"(used {tb.get('name')}: {_tool_preview(tb.get('name') or 'tool', tb.get('input') or {})})" \
                        if tb else None
                if said:
                    now = time.time()
                    for mid in self.awaiting_ack:
                        self.con.execute("UPDATE job_messages SET state='acknowledged', acknowledged_at=?, ack_text=? "
                                         "WHERE message_id=? AND state='delivered'", (now, clip(said, 1000), mid))
                    self.awaiting_ack = []
            for block in (ev.get("message") or {}).get("content") or []:
                bt = block.get("type")
                if bt == "text" and block.get("text", "").strip():
                    self.event("assistant", block["text"])
                elif bt == "tool_use":
                    name, inp = block.get("name") or "tool", block.get("input") or {}
                    self.tool_calls += 1
                    if name in EDIT_TOOLS and isinstance(inp, dict):
                        fp = inp.get("file_path") or inp.get("notebook_path")
                        if fp and fp not in self.files:
                            self.files.append(fp)
                    self.con.execute("UPDATE jobs SET tool_calls=?, files_changed=? WHERE job_id=?",
                                     (self.tool_calls, json.dumps(self.files), self.job_id))
                    self.event("tool_call", f"{name}: {_tool_preview(name, inp)}")
        elif t == "user" and ev.get("isReplay"):
            if ev.get("uuid") in self.inflight:
                self.message_echoed(ev["uuid"])
        elif t == "user":
            content = (ev.get("message") or {}).get("content")
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, dict) and block.get("type") == "tool_result":
                        text = _result_text(block.get("content"))
                        prefix = "error: " if block.get("is_error") else ""
                        self.event("tool_result", prefix + _cut(text, TOOL_CLIP) if text else prefix + "(no output)")
        elif t == "result":
            self.results_seen += 1
            if self.interrupting is not None and not self.cancel_stage:
                self.interrupted_for(ev)    # the stopped turn's result isn't the job's result
            else:
                self.result, self.result_at = ev, time.time()
        elif t == "control_request":
            self.control(ev)
        elif t == "control_cancel_request":
            rid = ev.get("request_id")
            if rid in self.pending:
                aid = self.pending.pop(rid)[0]
                self.con.execute("UPDATE approvals SET status='cancelled' WHERE approval_id=? AND status='pending'",
                                 (aid,))
                self.event("approval", f"Claude withdrew request {aid}.")
                if not self.pending:
                    self.con.execute("UPDATE jobs SET status='running' WHERE job_id=? AND status='waiting_for_approval'",
                                     (self.job_id,))
        elif t == "control_response":
            resp = ev.get("response") or {}
            if resp.get("subtype") == "error" and resp.get("request_id") != "csm_init":
                self.event("system", f"Claude answered a control request with an error: {resp.get('error')}",
                           progress=False)

    def control(self, ev: dict) -> None:
        rid = ev.get("request_id")
        req = ev.get("request") or {}
        if req.get("subtype") != "can_use_tool":
            self.send({"type": "control_response", "response": {
                "subtype": "error", "request_id": rid, "error": f"Not supported: {req.get('subtype')}"}})
            return
        tool = req.get("tool_name") or "tool"
        inp = req.get("input") or {}
        if self.cancel_stage:
            self.send(self._deny(rid, "The job is being cancelled."))
            return
        aid = "apr_" + secrets.token_hex(6)
        preview = _tool_preview(tool, inp)
        reason = req.get("decision_reason") or req.get("blocked_path")
        now = time.time()
        self.con.execute("INSERT INTO approvals (approval_id, job_id, request_id, tool_name, request, reason, status, "
                         "created_at) VALUES (?,?,?,?,?,?,?,?)",
                         (aid, self.job_id, rid, tool, preview, clip(redact(str(reason)), 500) if reason else None,
                          "pending", now))
        self.pending[rid] = (aid, inp, now)
        self.con.execute("UPDATE jobs SET status='waiting_for_approval' WHERE job_id=? AND status='running'",
                         (self.job_id,))
        self.event("approval_request", f"Claude asks to use {tool}: {preview} (approval id {aid})")
        audit(self.con, "approval_requested", self.job_id, None, approval_id=aid, tool=tool, request=preview)
        notify("waiting_for_approval", _row(self.con, self.job_id), f"{tool}: {preview}",
               {"approval_id": aid, "tool": tool, "request": preview})

    def conclude(self) -> None:
        if self.watch_ids:
            self.check_opened_elsewhere()
        row = _row(self.con, self.job_id)
        r = self.result
        err = None
        if row["cancel_requested"]:
            final = "cancelled"
            err = "Cancelled on request."
        elif self.timed_out:
            final, err = "failed", f"Stopped after the {JOB_TIMEOUT // 60}-minute limit."
        elif r is None:
            final = "failed"
            tail = "\n".join(self.stderr_tail[-15:])
            err = f"Claude exited (code {self.proc.returncode}) without a result." + (f" Its output: {tail}" if tail else "")
        elif r.get("is_error") or (r.get("subtype") or "success") != "success":
            final = "failed"
            err = r.get("result") or ", ".join(map(str, r.get("errors") or [])) or r.get("subtype")
        else:
            final = "completed"
        text = (r or {}).get("result")
        if not text:
            last = self.con.execute("SELECT text FROM events WHERE job_id=? AND kind='assistant' ORDER BY seq DESC "
                                    "LIMIT 1", (self.job_id,)).fetchone()
            text = last["text"] if last else None
        if err and "auth" in err.lower() and ("login" in err.lower() or "oauth" in err.lower()):
            err += (" The Claude command line on this Mac isn't signed in: run `claude auth login` (or "
                    "`claude setup-token`) in Terminal once.")
        self.finish(final, error=err, text=text, r=r)

    def finish(self, final: str, error: Optional[str] = None, text: Optional[str] = None,
               r: Optional[dict] = None) -> None:
        r = r or {}
        now = time.time()
        total = r.get("total_cost_usd")
        total = float(total) if isinstance(total, (int, float)) else None
        own = (round(total - self.cost_baseline, 6)
               if total is not None and self.cost_baseline is not None and total >= self.cost_baseline else None)
        cur = self.con.execute(
            f"UPDATE jobs SET status=?, finished_at=?, error=?, result_text=?, cost_usd=?, session_cost_usd=?, "
            f"num_turns=?, duration_ms=?, files_changed=?, tool_calls=?, waiting_reason=NULL "
            f"WHERE job_id=? AND status IN {ACTIVE}",
            (final, now, redact(error) if error else None, text, own, total, r.get("num_turns"),
             r.get("duration_ms"), json.dumps(self.files), self.tool_calls, self.job_id))
        if not cur.rowcount:
            return
        self.con.execute("UPDATE approvals SET status='cancelled' WHERE job_id=? AND status='pending'", (self.job_id,))
        close_messages(self.con, self.job_id, {"cancelled": "The job was cancelled before Claude Code took it.",
                                               "completed": "Claude finished and the run ended before Claude Code "
                                                            "took it."}.get(final, f"The job {final} before Claude "
                                                                                    f"Code took it."))
        label = {"completed": "Finished.", "failed": f"Failed: {error}", "cancelled": "Cancelled."}.get(final, final)
        self.event(final, label)
        row = _row(self.con, self.job_id)
        audit(self.con, "finish", self.job_id, row["session_id"], status=final, error=error,
              cost_usd=own, session_cost_usd=total)
        notify(final, row, (text or "") if final == "completed" else (error or ""))


def run_job(job_id: str) -> None:
    runner = Runner(job_id)
    try:
        runner.run()
    except Exception as e:  # noqa: BLE001
        import traceback

        traceback.print_exc()
        try:
            if runner.proc is not None and runner.proc.poll() is None:
                _kill_group(runner.proc.pid, signal.SIGTERM)
            runner.finish("failed", error=f"The background runner hit an error: {type(e).__name__}: {e}")
        except Exception:  # noqa: BLE001
            traceback.print_exc()
    finally:
        try:
            dispatch()   # hand over to the next queued job even if the MCP server isn't running
        except Exception:  # noqa: BLE001
            import traceback

            traceback.print_exc()

# ---------------------------------------------------------- Claude Desktop ---
# A copy of a session (fork) or a new session made by a job exists only for Claude Code until
# Claude Desktop imports it. Desktop's own link, claude://resume?session=<id>, does that: it adds
# the session to Desktop's list under its title (the newest custom-title entry in its
# transcript), with the same session id and transcript, and shows it. Desktop refuses while
# another process is using the session, so the server opens it only once the job's Claude has
# exited. From then on Desktop holds it like any session of its own.


def desktop_link(session_id: str) -> str:
    return f"claude://resume?session={session_id}"


def _transcript_of(session_id: str) -> Optional[str]:
    hits = glob.glob(str(CLAUDE_HOME / "projects" / "*" / f"{glob.escape(session_id)}.jsonl"))
    return hits[0] if hits else None


def _last_title(path: str) -> Optional[str]:
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            f.seek(max(0, size - 262_144))
            lines = f.read().splitlines()
    except OSError:
        return None
    for raw in reversed(lines):
        if b'"custom-title"' not in raw:
            continue
        try:
            d = json.loads(raw)
        except ValueError:
            continue
        if isinstance(d, dict) and d.get("type") == "custom-title":
            return d.get("customTitle")
    return None


def _set_title(path: str, session_id: str, name: str) -> None:
    """Name a session the way Claude Code's /rename and Claude Desktop's rename do: append a
    custom-title entry. Only while no process has the session open."""
    if _last_title(path) == name:
        return
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps({"type": "custom-title", "customTitle": name, "sessionId": session_id},
                           ensure_ascii=False) + "\n")


def _launch_link(url: str) -> Optional[str]:
    try:
        r = subprocess.run([*shlex.split(OPEN_COMMAND), url], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as e:
        return f"{type(e).__name__}: {e}"
    return None if r.returncode == 0 else ((r.stderr or r.stdout or "").strip()[:300] or f"exit code {r.returncode}")


# Claude Desktop picks a session's permission mode when it imports it: the mode recorded on the
# transcript's last prompt, or else its default for the folder (Manual), and never Bypass, which it
# turns into Accept edits. Claude Code records no mode on a prompt that starts with a slash command.
MODE_LABELS = {"default": "Manual", "acceptEdits": "Accept edits", "plan": "Plan", "auto": "Auto",
               "dontAsk": "Don't ask", "bypassPermissions": "Bypass permissions"}


def _mode_label(mode: Optional[str]) -> str:
    return MODE_LABELS.get(mode or "default", mode or "Manual")


def desktop_mode_note(desktop_mode: Optional[str], job_mode: Optional[str] = None, prompt: Optional[str] = None,
                      job: bool = False) -> str:
    """One sentence on the permission mode Claude Desktop uses when you continue a session there."""
    if not desktop_mode:
        return ""
    there = _mode_label(desktop_mode)
    if not job:
        return f" Claude Desktop uses {there} mode for it when you continue there."
    ran = job_mode or "default"
    if ran == desktop_mode:
        return f" Claude Desktop uses the same permission mode, {there}, when you continue there."
    if ran == "bypassPermissions":
        why = ", because Desktop never takes Bypass permissions over from another program"
    elif (prompt or "").lstrip().startswith("/"):
        why = ", because a prompt that starts with a slash command doesn't record its mode"
    else:
        why = ""
    return (f" This job ran in {_mode_label(ran)} mode; Claude Desktop uses {there} when you continue there{why}. "
            f"To keep {_mode_label(ran)}, switch it in Desktop's permission mode picker.")


def _desktop_import_result(session_id: str, since: float, row: Optional[sqlite3.Row] = None) -> Optional[tuple[str, str]]:
    rec = desktop_record(f"local_{session_id}")
    if rec is not None:
        mode = desktop_mode_note(rec["permission_mode"], row["permission_mode"] if row else None,
                                 row["prompt"] if row else None, job=row is not None)
        return "opened", f"In Claude Desktop as “{rec['title'] or session_id}”.{mode}"
    hit = (desktop_log_view().get("imports") or {}).get(session_id.lower())
    if hit and hit[0] >= since - 2:
        if hit[1] == "ok":
            return "opened", "In Claude Desktop."
        why = ("another process was still using the session" if "running" in hit[2].lower()
               else "see Claude Desktop's log")
        return "failed", f"Claude Desktop didn't import it: {why}."
    return None


def _holds(session_id: str, procs: list[dict]) -> Optional[dict]:
    return next((p for p in procs if session_id in p["ids"]), None)


def _pid_alive(pid: Optional[int]) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _set_desktop(con: sqlite3.Connection, job_id: str, state: str, note: Optional[str], at: Optional[float] = None,
                 only_from: Optional[tuple] = None) -> bool:
    sql = "UPDATE jobs SET desktop_state=?, desktop_note=?" + (", desktop_at=?" if at is not None else "") + " WHERE job_id=?"
    args: list[Any] = [state, note] + ([at] if at is not None else []) + [job_id]
    if only_from is not None:
        sql += " AND (desktop_state IS NULL" + "".join(" OR desktop_state=?" for _ in only_from) + ")"
        args += list(only_from)
    return con.execute(sql, args).rowcount > 0


def desktop_handoffs() -> None:
    """Open the sessions finished jobs created (copies and new sessions) in Claude Desktop."""
    con = db()
    now = time.time()
    rows = con.execute(
        f"SELECT * FROM jobs WHERE status IN {FINAL} AND finished_at>? AND result_session_id IS NOT NULL "
        "AND (desktop_state IS NULL OR desktop_state IN ('waiting','opening')) AND options LIKE '%open_in_desktop%'",
        (now - 6 * 3600,)).fetchall()
    procs: Optional[list[dict]] = None
    for row in rows:
        opts = _opts(row)
        if opts.get("open_in_desktop") != "when_done":
            continue
        job_id, sid = row["job_id"], row["result_session_id"]
        if row["desktop_state"] == "opening":
            res = _desktop_import_result(sid, row["desktop_at"] or now, row)
            if res is None and now - (row["desktop_at"] or now) > 90:
                res = ("unconfirmed", "Claude Desktop didn't confirm the import. Open it with open_link.")
            if res is not None:
                _set_desktop(con, job_id, res[0], res[1])
                add_event(con, job_id, "desktop", res[1], progress=False)
                audit(con, "desktop_" + res[0], job_id, sid)
            continue
        if row["kind"] != "start_session" and sid == row["session_id"]:
            _set_desktop(con, job_id, "not_needed", "The job ran in the session itself, which stays where it was.")
            continue
        path = _transcript_of(sid)
        if path is None:
            _set_desktop(con, job_id, "skipped", "Claude didn't save this session, so there's nothing to open.")
            continue
        known = desktop_record(f"local_{sid}")
        if known is not None:
            _set_desktop(con, job_id, "opened", "Already in Claude Desktop." + desktop_mode_note(
                known["permission_mode"], row["permission_mode"], row["prompt"], job=True))
            continue
        if procs is None:
            procs = claude_processes()
        holder = _holds(sid, procs)
        if holder is not None or _pid_alive(row["claude_pid"]):
            if now - row["finished_at"] > 600:
                _set_desktop(con, job_id, "skipped", "Another process still has the session open, so it wasn't "
                                                     "added to Claude Desktop. Use open_in_desktop once it's free.")
            elif row["desktop_state"] != "waiting":
                _set_desktop(con, job_id, "waiting", "Waiting for the job's Claude process to exit.")
            continue
        if not _set_desktop(con, job_id, "opening", "Asked Claude Desktop to import it.", at=now,
                            only_from=("waiting",)):
            continue
        if opts.get("name"):
            try:
                _set_title(path, sid, opts["name"])
            except OSError:
                pass
        err = _launch_link(desktop_link(sid))
        if err:
            _set_desktop(con, job_id, "failed", f"Couldn't open the link: {err}")
            continue
        audit(con, "open_in_desktop", job_id, sid, name=opts.get("name"), by="job_finished")


def _desktop_info(row: sqlite3.Row, opts: dict) -> Optional[dict]:
    if "open_in_desktop" not in opts or not (row["kind"] == "start_session" or opts.get("fork")
                                             or opts.get("when_open") == "fork"):
        return None
    sid = row["result_session_id"]
    if opts["open_in_desktop"] != "when_done":
        state = "off"
    elif row["desktop_state"]:
        state = row["desktop_state"]
    else:
        state = "pending" if row["status"] in FINAL else "after_the_job"
    d = {"state": state, "note": row["desktop_note"], "name": opts.get("name") if opts.get("fork") or
         row["kind"] == "start_session" else None}
    if sid and (row["kind"] == "start_session" or sid != row["session_id"]):
        d["session_id"] = sid
        d["open_link"] = desktop_link(sid)
        rec = desktop_record(f"local_{sid}") if state == "opened" else None
        if rec is not None and rec["permission_mode"]:
            d["permission_mode_in_desktop"] = rec["permission_mode"]   # as it is now: you may have switched it since
    if state == "after_the_job":
        d["note"] = ("If the job makes a copy of the session or a new one, it's added to Claude Desktop when the "
                     "job ends. Desktop can't show a session while another process is using it.")
    return {k: v for k, v in d.items() if v is not None}


def open_in_desktop(session_id: str, name: Optional[str] = None, desktop_id: Optional[str] = None) -> dict:
    """Add a Claude Code session to Claude Desktop (and show it there), naming it first if asked."""
    if desktop_id:
        return {"session_id": session_id, "state": "already_in_desktop", "desktop_session": desktop_id,
                "note": "It's already a Claude Desktop session; pick it in Desktop's sidebar."}
    con = db()
    busy = con.execute(f"SELECT job_id FROM jobs WHERE (session_id=? OR result_session_id=?) AND status IN {ACTIVE}",
                       (session_id, session_id)).fetchone()
    if busy is not None:
        raise RuntimeError(f"Job {busy['job_id']} is running in that session. Claude Desktop can't take it over while "
                           "another process is using it; open it once the job has finished.")
    path = _transcript_of(session_id)
    if path is None:
        raise LookupError("Claude Code has no transcript for that session on this Mac.")
    holder = _holds(session_id, claude_processes())
    if holder is not None:
        app = app_name(holder)
        raise RuntimeError(f"Process {holder['pid']} ({app}) has that session open. Claude Desktop refuses to import "
                           "a session another process is using, and two processes writing it would split it.")
    rec = desktop_record(f"local_{session_id}")
    if name:
        _set_title(path, session_id, name)
    since = time.time()
    err = _launch_link(desktop_link(session_id))
    audit(con, "open_in_desktop", None, session_id, name=name, by="tool", error=err)
    if err:
        raise RuntimeError(f"Couldn't open the link: {err}")
    res = None
    for _ in range(20):
        res = _desktop_import_result(session_id, since)
        if res is not None:
            break
        time.sleep(0.5)
    state, note = res or ("unconfirmed", "Asked Claude Desktop to open it; it didn't confirm within 10 seconds.")
    now_rec = desktop_record(f"local_{session_id}")
    if rec is not None and state == "opened":
        note = "It was already in Claude Desktop; Desktop now shows it." + desktop_mode_note(
            now_rec["permission_mode"] if now_rec else None)
    out = {"session_id": session_id, "state": state, "note": note, "open_link": desktop_link(session_id),
           "name": name or _last_title(path)}
    if now_rec is not None and now_rec["permission_mode"]:
        out["permission_mode_in_desktop"] = now_rec["permission_mode"]
    return out


def _running(pid: int) -> bool:
    """Alive and not a zombie (one that has exited but that its parent hasn't collected yet)."""
    if not _pid_alive(pid):
        return False
    try:
        st = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, timeout=5,
                            env=_C_LOCALE).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return True
    return bool(st) and not st.startswith("Z")


# Desktop is still setting a process up for a moment after it starts one; stopping it then shows as an error there
RELEASE_MIN_AGE = float(os.environ.get("CSM_RELEASE_MIN_AGE", "10"))


AUTO_RELEASE_QUIET = float(os.environ.get("CSM_AUTO_RELEASE_QUIET", "300"))
AUTO_RELEASE_HERE = False   # set by the MCP server: only that long-running process releases sessions by itself
AUTO_RELEASE_TRIES = 2
_releasing: set[str] = set()
_releasing_lock = threading.Lock()


def _release_refusal(holder: dict, transcript: Optional[str]) -> Optional[str]:
    """Why a process holding a session may not be stopped now, or None. No side effects."""
    pid, app = holder["pid"], app_name(holder)
    if not holder["desktop"]:
        return (f"Process {pid} ({app}) has this session open. release_session stops only Claude Desktop's "
                f"processes; end that Claude Code session in {app} instead.")
    status = holder.get("status")
    if status == "busy":
        return (f"Claude is working in this session in Claude Desktop (process {pid}). Stopping it now would cut "
                "its turn short; release it once Claude has finished.")
    if status == "waiting":
        return (f"Claude is waiting for you in Claude Desktop (process {pid}): {holder.get('waiting_for') or 'an answer'}. "
                "Answer it there; the session can be released once it's idle.")
    if status != "idle":
        return f"Claude Code doesn't report whether process {pid} is idle, so the server won't stop it."
    turn = transcript_turn(transcript)
    if turn["turn"] in ("in_progress", "tool_pending"):
        return f"The session's last turn hasn't finished, so Claude may still be working in it (process {pid})."
    age = time.time() - holder["start"] if holder["start"] else None
    if age is None or age < RELEASE_MIN_AGE:
        return (f"Claude Desktop started process {pid} only moments ago and may still be setting it up. "
                f"It can be released {int(RELEASE_MIN_AGE)} seconds after it started.")
    return None


def release_session(session_id: str, ids: list[str]) -> dict:
    """Stop the idle process Claude Desktop keeps for a session, so jobs waiting for it can start now.

    Sends SIGINT, which ends an idle Claude Code process cleanly: Desktop logs it as it logs its own
    idle stop ("query iterator completed"), doesn't start it again, and reloads the session from disk
    when it's next opened. It may note "stream_ended_no_result" on the chat for its diagnostics, which
    the next turn clears. SIGTERM, SIGHUP and SIGKILL show in Desktop as a crash ("process_interrupted").
    Only Claude Desktop's processes, only while Claude Code reports them idle with the last turn
    finished, and not in their first seconds. Refusals raise; every request is audited.
    """
    con = db()
    idset = set(ids) | {session_id}
    holder = next((p for p in claude_processes() if idset & set(p["ids"])), None)
    plain = [i for i in idset if not i.startswith("local_")]
    marks = ",".join("?" * len(plain))
    waiting = [r["job_id"] for r in con.execute(
        f"SELECT job_id FROM jobs WHERE session_id IN ({marks}) AND status='queued' ORDER BY created_at", plain)]
    if holder is None:
        audit(con, "release_session", None, session_id, outcome="nothing_to_release")
        return {"session_id": session_id, "released": False, "state": "closed", "jobs_waiting": waiting,
                "note": "No Claude process has this session open, so there is nothing to release"
                        + (": the waiting jobs can start now." if waiting else ".")}

    def refuse(why: str) -> NoReturn:
        audit(con, "release_session", None, session_id, outcome="refused", pid=holder["pid"], reason=why)
        raise RuntimeError(why)

    why = _release_refusal(holder, _transcript_of(session_id))
    if why:
        refuse(why)
    return _stop_holder(con, session_id, idset, holder, waiting, refuse)


def _stop_holder(con: sqlite3.Connection, session_id: str, idset: set[str], holder: dict, waiting: list[str],
                 refuse: Callable[[str], NoReturn], by: str = "request", job_id: Optional[str] = None) -> dict:
    """SIGINT to a holder that passed _release_refusal, after looking at it once more; audited."""
    pid, app = holder["pid"], app_name(holder)
    rc = remote_control_on(None, holder)
    # look again just before stopping it: it must be the same process, still idle
    again = next((p for p in claude_processes() if p["pid"] == pid), None)
    if again is None:
        audit(con, "release_session", job_id, session_id, outcome="already_gone", pid=pid, by=by)
        return {"session_id": session_id, "released": True, "jobs_waiting": waiting,
                "note": "Claude Desktop's process for it had just ended by itself."}
    if again["start"] != holder["start"] or again.get("status") != "idle":
        refuse(f"Process {pid} changed while it was being checked (Claude may have started working). Nothing was stopped.")
    try:
        os.kill(pid, signal.SIGINT)
    except ProcessLookupError:
        pass
    except PermissionError as e:
        refuse(f"Couldn't signal process {pid}: {e}")
    deadline = time.time() + 10
    while _running(pid) and time.time() < deadline:
        time.sleep(0.25)
    if _running(pid):
        audit(con, "release_session", job_id, session_id, outcome="still_running", pid=pid, by=by)
        raise RuntimeError(f"Asked Claude Desktop's process {pid} to stop, but it was still running 10 seconds later. "
                           "Nothing else was done; quit Claude Desktop to free the session.")
    time.sleep(2)   # Desktop could start the session again (it doesn't for an idle one, as tested)
    # a waiting job may already have started in those 2 seconds: its Claude process is this server's, not a restart
    ours = {r[0] for r in con.execute(f"SELECT runner_pid FROM jobs WHERE status IN {ACTIVE} AND runner_pid IS NOT NULL")}
    back = next((p for p in claude_processes() if idset & set(p["ids"]) and p.get("ppid") not in ours), None)
    audit(con, "release_session", job_id, session_id, outcome="restarted" if back else "released", pid=pid,
          desktop_session=holder.get("desktop_session"), remote_control=rc or None, jobs_waiting=waiting or None,
          by=by)
    out: dict[str, Any] = {"session_id": session_id, "released": back is None,
                           "stopped_process": {"pid": pid, "app": app, "started_at": iso(holder["start"])},
                           "remote_control_was_on": rc, "jobs_waiting": waiting}
    if back is not None:
        out["note"] = (f"Claude Desktop's idle process {pid} stopped, but Desktop opened the session again right away "
                       f"(process {back['pid']}), so it's still held."
                       + (" Turn Remote Control off for it in Desktop, then try again." if rc else ""))
        return out
    first = (f"Job {waiting[0]} starts within a few seconds." if len(waiting) == 1 else
             f"The {len(waiting)} waiting jobs start in order, the first within a few seconds." if waiting else
             "No job is waiting for it.")
    out["note"] = ("Stopped Claude Desktop's idle process for it, cleanly: Desktop logs it like its own idle stop and "
                   "doesn't start it again. "
                   f"{first} The session stays in Desktop's list, and Desktop reloads it from disk when it's opened, "
                   "so a job's turns show up there. Don't open it in Claude Desktop while a job is running in it: "
                   "Desktop would start a new process on it." + (" Its Remote Control link ended with the process."
                                                                    if rc else ""))
    return out


# ------------------------------------------------- when_open=release: automatic release ---


def _auto_release_refusal(st: dict) -> Optional[str]:
    """The extra checks for releasing without being asked each time. No side effects."""
    if st.get("remote_control_on"):
        return ("Remote Control is on for it, and releasing would end that link, so it isn't released automatically. "
                "Call release_session to release it anyway, or turn Remote Control off for it in Claude Desktop "
                "(the switch under Environment).")
    quiet = st.get("last_written_seconds_ago")
    if st.get("selected_in_desktop") and (quiet is None or quiet < AUTO_RELEASE_QUIET):
        return (f"It's the chat selected in Claude Desktop and was used in the last {int(AUTO_RELEASE_QUIET // 60)} "
                "minutes, so you may be about to type in it. It's released automatically once it has been quiet that "
                "long, or as soon as you switch to another chat.")
    return None


def _auto_release_step(job: sqlite3.Row, opts: dict, st: dict, procs: list[dict]) -> tuple[str, Optional[dict]]:
    """For a when_open=release job whose session is held: its waiting reason, and the holder to release now (or None)."""
    plain = " ".join(x for x in (st["summary"], st.get("expected_start"), st.get("required_action")) if x)
    if st["state"] != "open_idle":
        return plain + " With when_open=release it's released automatically once Claude is idle there.", None
    pid = (st.get("blocking_process") or {}).get("pid")
    holder = next((p for p in procs if p["pid"] == pid), None)
    if holder is None:
        return plain, None
    if opts.get("auto_release_tries", 0) >= AUTO_RELEASE_TRIES:
        return (f"{st['summary']} Automatic release was tried {AUTO_RELEASE_TRIES} times and Claude Desktop kept the "
                f"session, so the job waits for it instead. {st.get('required_action') or ''}").strip(), None
    why = (_release_refusal(holder, opts.get("transcript") or _transcript_of(job["session_id"]))
           or _auto_release_refusal(st))
    if why:
        return f"{st['summary']} Not released automatically yet: {why}", None
    if not AUTO_RELEASE_HERE:
        return f"{st['summary']} The server releases it automatically within seconds (when_open=release).", None
    return (f"Releasing Claude Desktop's idle process {pid} so this job can run in the session itself "
            "(when_open=release)."), holder


def _start_auto_release(job_id: str, session_id: str, holder: dict, idset: set[str]) -> None:
    with _releasing_lock:
        if session_id in _releasing:
            return
        _releasing.add(session_id)
    threading.Thread(target=_auto_release, args=(job_id, session_id, holder, idset), daemon=True,
                     name=f"auto-release-{session_id[:8]}").start()


def _auto_release(job_id: str, session_id: str, holder: dict, idset: set[str]) -> None:
    con = db()

    def refuse(why: str) -> NoReturn:
        audit(con, "release_session", job_id, session_id, outcome="refused", pid=holder["pid"], reason=why, by="auto")
        raise RuntimeError(why)

    def count_try() -> None:
        row = _row(con, job_id)
        if row is not None:
            o = _opts(row)
            o["auto_release_tries"] = o.get("auto_release_tries", 0) + 1
            con.execute("UPDATE jobs SET options=? WHERE job_id=? AND status='queued'", (json.dumps(o), job_id))

    try:
        out = _stop_holder(con, session_id, idset, holder, [job_id], refuse, by="auto", job_id=job_id)
        if out.get("released"):
            add_event(con, job_id, "released",
                      f"Released Claude Desktop's idle process {holder['pid']} for this session (when_open=release), "
                      "cleanly, the way Desktop's own idle stop does. The job runs in the session itself. Don't open "
                      "the chat in Claude Desktop until the job has finished: Desktop would start a new process on it.")
        else:
            count_try()
            add_event(con, job_id, "waiting", out.get("note") or "Claude Desktop kept the session.")
    except Exception as e:  # noqa: BLE001
        count_try()
        add_event(con, job_id, "waiting", f"Automatic release didn't work: {e}")
    finally:
        with _releasing_lock:
            _releasing.discard(session_id)
    try:
        dispatch()
    except Exception:  # noqa: BLE001
        pass


# --------------------------------------------------------- command line ---

def cli_watch(job_id: str) -> int:
    """Follow a job's progress live in Terminal."""
    con = db()
    since = 0
    shown_status = None
    while True:
        row = _row(con, job_id)
        if row is None:
            print(f"No job {job_id}.")
            return 1
        if row["status"] != shown_status:
            shown_status = row["status"]
            print(f"== {job_id} ({row['session_name'] or row['session_id']}): {shown_status}", flush=True)
        for e in con.execute("SELECT seq, at, kind, text FROM events WHERE job_id=? AND seq>? ORDER BY seq",
                             (job_id, since)).fetchall():
            print(f"{time.strftime('%H:%M:%S', time.localtime(e['at']))}  {e['kind']:<17} {e['text']}", flush=True)
            since = e["seq"]
        if row["status"] in FINAL:
            return 0
        time.sleep(1)


def cli_grant(args: list[str]) -> int:
    import argparse
    ap = argparse.ArgumentParser(prog="jobs.py grant",
                                 description="Let ChatGPT send prompts to sessions in a project folder.")
    ap.add_argument("folder")
    ap.add_argument("--bypass-permissions", action="store_true",
                    help="also allow permission_mode=bypassPermissions there (Claude never asks)")
    ap.add_argument("--include-server-folder", action="store_true",
                    help="allow --bypass-permissions in this server's own folder")
    ap.add_argument("--default-bypass", action="store_true",
                    help="with --bypass-permissions: jobs there run in bypassPermissions when the prompt names no "
                         "mode (a call can still ask for a safer one)")
    ap.add_argument("--for", dest="duration", default=None, help="end the approval by itself after this long: 30m, 8h, 2d")
    ap.add_argument("--note", default=None)
    a = ap.parse_args(args)
    folder = Path(a.folder).expanduser().resolve()
    if a.default_bypass and not a.bypass_permissions:
        print("--default-bypass needs --bypass-permissions as well.")
        return 2
    try:
        expires = time.time() + parse_duration(a.duration) if a.duration else None
    except ValueError as e:
        print(e)
        return 2
    server_folder = folder == HERE.resolve() or HERE.resolve() in folder.parents
    why = _grant_refusal(folder, a.bypass_permissions, a.include_server_folder)
    if why:
        print(why)
        return 1
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        print("Run this yourself in Terminal: it asks you to confirm, so nothing else can approve a folder for you.")
        return 1
    print(f"\nFolder: {folder}")
    print("ChatGPT (anyone with the connector's URL) will be able to send prompts to Claude Code sessions in this "
          "folder and its subfolders, and start new sessions there.")
    if a.bypass_permissions:
        print("\nbypassPermissions: Claude will run commands, edit files and use the network there WITHOUT asking "
              "you first, when a prompt asks for that mode. That is running anything as you, on this Mac, for "
              "whoever has the connector's URL. Each use is recorded in the audit log.")
        if server_folder:
            print("\nTHIS IS THE SERVER'S OWN FOLDER. A bypassPermissions job here can also read the server's key, "
                  "change settings.env, approvals and the audit log, and deploy new server code, without asking. "
                  "Claude's file tools stay blocked from the key and settings, but shell commands are not.")
        if a.default_bypass:
            print("\nDefault: jobs there run in bypassPermissions even when a prompt doesn't ask for it (unless it "
                  "names another mode). This replaces any other default mode for this folder.")
    else:
        print("Claude still asks before risky actions, as your Claude Code settings say; you answer in ChatGPT.")
    print(f"\nEnds: {iso(expires) if expires else 'only when you run jobs.py revoke'}")
    word = ("BYPASS SERVER" if server_folder else "BYPASS") if a.bypass_permissions else "ALLOW"
    try:
        answer = input(f"\nType {word} to confirm: ").strip()
    except EOFError:
        answer = ""
    if answer != word:
        print("Nothing changed.")
        return 1
    items = [g for g in grants() if Path(g["folder"]) != folder]
    entry = {"folder": str(folder), "bypass_permissions": bool(a.bypass_permissions),
             "default_permission_mode": "bypassPermissions" if a.default_bypass else None,
             "granted_at": iso(time.time()), "expires_at": expires, "note": a.note}
    items.append({k: v for k, v in entry.items() if v is not None})
    _write_grants(items)
    audit(db(), "grant", None, None, folder=str(folder), bypass_permissions=bool(a.bypass_permissions),
          default_bypass=bool(a.default_bypass), server_folder=server_folder, expires=iso(expires) if expires else None)
    print("Done. It takes effect at once (no restart). Undo with: .venv/bin/python jobs.py revoke "
          f"{shlex.quote(str(folder))}")
    return 0


def cli_revoke(args: list[str]) -> int:
    if len(args) != 1:
        print("usage: jobs.py revoke <folder>")
        return 2
    folder = Path(args[0]).expanduser().resolve()
    items = grants()
    keep = [g for g in items if Path(g["folder"]) != folder]
    if len(keep) == len(items):
        print(f"No approval for {folder}.")
        return 1
    _write_grants(keep)
    audit(db(), "revoke", None, None, folder=str(folder))
    print(f"Removed the approval for {folder}.")
    return 0


def cli_grants() -> int:
    items = grants()
    if not items:
        print("No folders approved with jobs.py grant. (CSM_ALLOWED_ROOTS in settings.env still applies.)")
    for g in items:
        extra = ", bypassPermissions allowed" if g.get("bypass_permissions") else ""
        if g.get("default_permission_mode") == "bypassPermissions":
            extra += ", and the default when a prompt names no mode"
        if g.get("expires_at"):
            extra += (", ended " if g["expires_at"] <= time.time() else ", ends ") + iso(g["expires_at"])
        print(f"{g['folder']}  (since {g.get('granted_at')}{extra})")
    return 0


def cli_defaults(args: list[str]) -> int:
    import argparse
    if not args or args[0] in ("list", "show"):
        d = read_defaults()
        a = d["all_projects"]
        print("All projects: " + (", ".join(f"{k} {a[k]}" for k in DEFAULT_KEYS if a.get(k)) or "nothing set"))
        for e in sorted(d["projects"], key=lambda e: e["folder"]):
            print(f"{e['folder']}: " + ", ".join(f"{k} {e[k]}" for k in DEFAULT_KEYS if e.get(k)))
        for g in grants():
            if g.get("default_permission_mode") == "bypassPermissions" and not (g.get("expires_at") and g["expires_at"] <= time.time()):
                print(f"{g['folder']}: permission_mode bypassPermissions (from its approval; jobs.py grant)")
        print(f"Then: CSM_PERMISSION_MODE={ENV_MODE}" if ENV_MODE else "Then: Manual mode, and Claude Code's own "
              "model and effort.")
        return 0
    ap = argparse.ArgumentParser(prog=f"jobs.py defaults {args[0]}",
                                 description="Default permission mode, model and effort for jobs whose call doesn't say.")
    ap.add_argument("--project", default=None, help="a project folder (and its subfolders); without it, all projects")
    if args[0] == "set":
        ap.add_argument("--mode", dest="permission_mode", default=None,
                        help="manual, auto, acceptEdits, plan or dontAsk (for bypassPermissions use jobs.py grant)")
        ap.add_argument("--model", default=None)
        ap.add_argument("--effort", default=None)
        ap.add_argument("--when-open", dest="when_open", default=None,
                        help="send_prompt to a session that's open elsewhere: wait, fork or release")
    elif args[0] == "clear":
        for k in ("mode", "model", "effort", "when-open"):
            ap.add_argument(f"--{k}", action="store_true")
    else:
        print("usage: jobs.py defaults [list | set ... | clear ...]")
        return 2
    a = ap.parse_args(args[1:])
    try:
        if args[0] == "set":
            values = {k: getattr(a, k) for k in DEFAULT_KEYS if getattr(a, k) is not None}
            if not values:
                print("Give --mode, --model, --effort or --when-open.")
                return 2
            out = set_defaults(a.project, values, [], "terminal")
        else:
            clear = [k for k, f in (("permission_mode", a.mode), ("model", a.model), ("effort", a.effort),
                                    ("when_open", a.when_open)) if f]
            out = set_defaults(a.project, {}, clear or list(DEFAULT_KEYS), "terminal")
    except (ValueError, PermissionError) as e:
        print(e)
        return 1
    print(json.dumps({k: out[k] for k in ("scope", "defaults", "changed_from") if k in out}, indent=2))
    return 0


USAGE = """usage:
  jobs.py watch <job_id>                        follow a job live
  jobs.py grant <folder> [--bypass-permissions [--default-bypass] [--include-server-folder]] [--for 8h]
                                                approve a project folder for ChatGPT (asks you to confirm)
  jobs.py defaults [set|clear] [--project <folder>] [--mode M] [--model M] [--effort E] [--when-open W]
                                                default permission mode, model and effort
  jobs.py revoke <folder>                       remove an approval
  jobs.py grants                                list approvals"""


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "run":
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
        raise_file_limit()
        run_job(sys.argv[2])
    elif len(sys.argv) == 3 and sys.argv[1] == "watch":
        sys.exit(cli_watch(sys.argv[2]))
    elif len(sys.argv) >= 3 and sys.argv[1] == "grant":
        sys.exit(cli_grant(sys.argv[2:]))
    elif len(sys.argv) >= 2 and sys.argv[1] == "revoke":
        sys.exit(cli_revoke(sys.argv[2:]))
    elif len(sys.argv) == 2 and sys.argv[1] == "grants":
        sys.exit(cli_grants())
    elif len(sys.argv) >= 2 and sys.argv[1] == "defaults":
        sys.exit(cli_defaults(sys.argv[2:]))
    else:
        print(USAGE, file=sys.stderr)
        sys.exit(2)
