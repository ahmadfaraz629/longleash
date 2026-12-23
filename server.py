#!/usr/bin/env python3
"""
Longleash: an MCP server for your Claude sessions
-------------------------------------------------
Lets an MCP client (ChatGPT, Claude Desktop, Cursor, ...) see and drive the
Claude Code and Cowork sessions on this Mac.

Where sessions come from (everything is read-only):
  claude_code   ~/.claude/projects/*/*.jsonl                     terminal and desktop-app Code sessions
                .../Application Support/Claude/claude-code-sessions/   the names the desktop app shows
  cowork        .../Application Support/Claude/local-agent-mode-sessions/   Cowork sessions that ran on this Mac
                .../Application Support/Claude/IndexedDB/https_claude.ai_0.*   cloud Cowork sessions, as the
                                                                 desktop app caches them

Phase 1 (default): read-only
  - list_sessions     recent sessions, newest first, filterable by type and project
  - read_session      the conversation of one session, optionally with tool calls and results
  - search_sessions   find sessions by name, id, project path or conversation text
  - session_sources   what was found where, and what each source can and can't provide

Remote control (only when CSM_ALLOW_WRITE=1, Claude Code sessions only; see jobs.py):
  - send_prompt / start_session   queue a prompt as a background job; return a job_id at once
  - get_job_status / get_job_progress / get_job_result / list_jobs   follow jobs
  - cancel_job, respond_to_approval   stop a job; answer Claude's permission requests

Transports
  python server.py           -> HTTP on 127.0.0.1:8765/mcp, token required
  python server.py --stdio   -> stdio, for local clients like Claude Desktop
"""

from __future__ import annotations

import difflib
import json
import mmap
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
import unicodedata
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Literal, Optional
from urllib.parse import parse_qs

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chromium_cache as cc  # noqa: E402
from common import CODE_DIR, HERE, RELEASE, env_for_restart, redact  # noqa: E402  (also loads settings.env into the environment)
import jobs  # noqa: E402
import events  # noqa: E402

# ---------------------------------------------------------------- settings ---

CLAUDE_DIR = Path(os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude"))).expanduser()
PROJECTS_DIR = CLAUDE_DIR / "projects"

DESKTOP_DIR = Path(os.environ.get(
    "CSM_DESKTOP_DIR", str(Path.home() / "Library" / "Application Support" / "Claude"))).expanduser()
DESKTOP_CODE_DIR = DESKTOP_DIR / "claude-code-sessions"
COWORK_LOCAL_DIR = DESKTOP_DIR / "local-agent-mode-sessions"
IDB_DIR = DESKTOP_DIR / "IndexedDB" / "https_claude.ai_0.indexeddb.leveldb"
IDB_BLOB_DIR = DESKTOP_DIR / "IndexedDB" / "https_claude.ai_0.indexeddb.blob"
DESKTOP_CONFIG = DESKTOP_DIR / "claude_desktop_config.json"

COWORK_ENABLED = os.environ.get("CSM_COWORK", "1") != "0"
REDACT = os.environ.get("CSM_REDACT", "1") != "0"

TOKEN = os.environ.get("CSM_TOKEN", "")
HOST = os.environ.get("CSM_HOST", "127.0.0.1")
PORT = int(os.environ.get("CSM_PORT", "8765"))

ALLOW_WRITE = os.environ.get("CSM_ALLOW_WRITE", "0") == "1"
ALLOWED_ROOTS = [
    Path(p).expanduser().resolve()
    for p in os.environ.get("CSM_ALLOWED_ROOTS", "").split(":")
    if p.strip()
]
ACTIVE_WINDOW = 120                                           # seconds: "recently active"
TOOL_CLIP = 1500                                              # chars kept per tool call / result
TAIL_BYTES = 8_000_000                                        # where renames are looked for first
SEARCH_BUDGET = float(os.environ.get("CSM_SEARCH_SECONDS", "25"))  # max time spent scanning conversation text

SESSION_ID_RE = re.compile(r"^[0-9A-Za-z_-]{8,100}$")
SessionType = Literal["all", "claude_code", "cowork"]
SearchIn = Literal["all", "names", "content"]

CLOUD_NOTE = ("Cloud Cowork session. Its transcript is the copy the Claude desktop app cached the "
              "last time the chat was opened there; newer messages appear after it is opened again.")


def _make_server() -> FastMCP:
    kwargs: dict[str, Any] = {"host": HOST, "port": PORT}
    # The server sits behind a token and usually behind a tunnel whose Host header
    # is the tunnel's domain, so the SDK's localhost-only Host check is turned off.
    try:
        from mcp.server.transport_security import TransportSecuritySettings

        kwargs["transport_security"] = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    except ImportError:
        pass
    # No per-connection state: a restart (a new release) doesn't break ChatGPT's connection.
    kwargs["stateless_http"] = os.environ.get("CSM_STATELESS_HTTP", "1") != "0"
    return FastMCP("longleash", **kwargs)


mcp = _make_server()


def _declare_events() -> None:
    """Add `events` to the capabilities in the initialize reply (MCP Events, as ChatGPT reads it)."""
    low = mcp._mcp_server
    original = low.get_capabilities

    def capabilities(*a: Any, **k: Any) -> Any:
        caps = original(*a, **k)
        if ALLOW_WRITE and events.ENABLED:
            return type(caps)(**caps.model_dump(exclude_none=True), events={})
        return caps

    low.get_capabilities = capabilities


_declare_events()
READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, openWorldHint=False)
WRITES = ToolAnnotations(readOnlyHint=False, destructiveHint=False, openWorldHint=False)

# ------------------------------------------------------------------ helpers ---


def _clip(text: str, n: int) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= n else text[: n - 1] + "…"


def _iso(ts: Optional[float]) -> Optional[str]:
    if not ts:
        return None
    try:
        return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")
    except (OverflowError, OSError, ValueError):
        return None


def _ms(v: Any) -> Optional[float]:
    return v / 1000 if isinstance(v, (int, float)) and v > 0 else None


def _parse_iso(v: Any) -> Optional[float]:
    if not isinstance(v, str) or not v:
        return None
    try:
        return datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


_cache: dict[tuple[str, str], tuple[tuple[int, int], Any]] = {}
_build_lock = threading.RLock()


def _cached(kind: str, path: Path, fn: Callable[[Path], Any]) -> Any:
    """fn(path), recomputed only when the file's size or modification time changes."""
    try:
        st = path.stat()
    except OSError:
        return None
    sig = (st.st_mtime_ns, st.st_size)
    key = (kind, str(path))
    hit = _cache.get(key)
    if hit is not None and hit[0] == sig:
        return hit[1]
    try:
        val = fn(path)
    except Exception:
        val = None
    _cache[key] = (sig, val)
    return val


def _read_json(path: Path) -> Any:
    return json.loads(path.read_bytes())


# --------------------------------------------------------------- redaction ---


# Masking lives in common.py, shared with the background job runner.


# ------------------------------------------------------------------ sessions ---


@dataclass
class Session:
    session_id: str
    session_type: str                     # "claude_code" | "cowork"
    origin: str                           # claude_code_cli | claude_code_desktop | cowork_local | cowork_cloud
    updated: float                        # epoch seconds, for sorting
    path: Optional[Path] = None           # JSONL transcript, when there is one on disk
    name: Optional[str] = None            # what the Claude app shows
    name_source: Optional[str] = None     # user | app | first prompt
    original_title: Optional[str] = None  # auto-generated title, or the opening prompt
    first_prompt: Optional[str] = None
    project: Optional[str] = None
    folders: list[str] = field(default_factory=list)
    created: Optional[float] = None
    model: Optional[str] = None
    archived: Optional[bool] = None
    status: Optional[str] = None
    running: Optional[bool] = None
    aliases: list[str] = field(default_factory=list)  # other ids that refer to this session
    chat_id: Optional[str] = None
    cloud_messages: Optional[list] = None
    cloud_cached_at: Optional[float] = None
    lineage: list[str] = field(default_factory=list)  # earlier transcripts this one was continued from
    prev: Optional["Session"] = None      # the transcript this one continues (after a compaction)
    next: Optional["Session"] = None      # the transcript that continues this one
    loaded: bool = True


# ---- transcript files (Claude Code and local Cowork use the same JSONL format)


def _iter_events(path: Path) -> Iterator[dict]:
    with path.open(encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(ev, dict):
                yield ev


def _tool_text(block: dict) -> str:
    inner = block.get("content")
    if isinstance(inner, str):
        return inner
    parts = []
    for b in inner or []:
        if isinstance(b, dict):
            if b.get("type") == "text":
                parts.append(b.get("text", ""))
            elif b.get("type") == "image":
                parts.append("[image]")
    return "\n".join(p for p in parts if p)


def _text_of(content: Any, include_tools: bool = False) -> tuple[str, str]:
    """(text, kind) of a message's content; kind is text, tool_call or tool_result."""
    if isinstance(content, str):
        return content, "text"
    parts: list[str] = []
    kind = "text"
    for block in content or []:
        if not isinstance(block, dict):
            continue
        t = block.get("type")
        if t == "text":
            parts.append(block.get("text", ""))
        elif include_tools and t == "tool_use":
            args = json.dumps(block.get("input"), ensure_ascii=False)
            parts.append(f"[tool call: {block.get('name')}] {args[:TOOL_CLIP]}")
            kind = "tool_call"
        elif include_tools and t == "tool_result":
            err = " (error)" if block.get("is_error") else ""
            parts.append(f"[tool result{err}] {_tool_text(block)[:TOOL_CLIP]}")
            kind = "tool_result"
    return "\n".join(p for p in parts if p), kind


def _event_messages(events: Iterator[dict], include_tools: bool = False) -> Iterator[dict]:
    for ev in events:
        kind = ev.get("type")
        if kind not in ("user", "assistant") or ev.get("isMeta"):
            continue
        text, k = _text_of((ev.get("message") or {}).get("content"), include_tools)
        text = text.strip()
        if text:
            yield {"role": kind, "time": ev.get("timestamp"), "kind": k, "text": text}


def _is_prompt(ev: dict) -> Optional[str]:
    """The text of a real typed prompt, or None for tool results, notes and summaries."""
    if ev.get("type") != "user" or ev.get("isMeta") or ev.get("isCompactSummary") or ev.get("isSidechain"):
        return None
    text, kind = _text_of((ev.get("message") or {}).get("content"))
    text = text.strip()
    if not text or kind != "text" or text.startswith("<") or text.startswith("This session is being continued"):
        return None
    return text


_TITLE_RX = re.compile(rb'"type"\s*:\s*"(custom-title|ai-title|summary|derived-from)"')
_TITLE_FIELDS = {b"custom-title": ("custom_title", "customTitle"),
                 b"ai-title": ("ai_title", "aiTitle"),
                 b"summary": ("summary", "summary")}


def _line_at(mm: mmap.mmap, pos: int) -> Optional[dict]:
    start = mm.rfind(b"\n", 0, pos) + 1
    end = mm.find(b"\n", pos)
    try:
        ev = json.loads(mm[start: len(mm) if end < 0 else end])
    except ValueError:
        return None
    return ev if isinstance(ev, dict) else None


def _jsonl_light(path: Path) -> dict:
    """Names, folder and opening prompt of a transcript, without parsing all of it.

    Renames are appended to the transcript as custom-title events, so the latest one
    wins; they are looked for at the end of the file first.
    """
    out: dict[str, Any] = {}
    size = path.stat().st_size
    if not size:
        return out
    with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as mm:
        last: dict[bytes, int] = {}
        start = max(0, size - TAIL_BYTES)
        for m in _TITLE_RX.finditer(mm, start):
            last[m.group(1)] = m.start()
        if start and (b"custom-title" not in last or b"derived-from" not in last):
            earlier: dict[bytes, int] = {}
            for m in _TITLE_RX.finditer(mm, 0, start):
                earlier[m.group(1)] = m.start()
            for k, v in earlier.items():
                last.setdefault(k, v)
        for kind, pos in last.items():
            ev = _line_at(mm, pos)
            if kind == b"derived-from":
                seq: list[str] = []
                for x in (ev or {}).get("sessions") or []:
                    if isinstance(x, dict) and x.get("type") == "claude_code_session" and isinstance(x.get("id"), str):
                        if x["id"] != path.stem and x["id"] not in seq:
                            seq.append(x["id"])
                if seq:
                    out["lineage"] = seq
                continue
            key, fld = _TITLE_FIELDS[kind]
            if ev and isinstance(ev.get(fld), str) and ev[fld].strip():
                out[key] = ev[fld].strip()
        pos = lines = 0
        while pos < size and lines < 500 and ("first_prompt" not in out or "cwd" not in out):
            end = mm.find(b"\n", pos)
            end = size if end < 0 else end
            raw = mm[pos:end]
            pos, lines = end + 1, lines + 1
            try:
                ev = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(ev, dict):
                continue
            if "cwd" not in out and isinstance(ev.get("cwd"), str) and ev["cwd"]:
                out["cwd"] = ev["cwd"]
            if "created" not in out and ev.get("timestamp"):
                out["created"] = _parse_iso(ev["timestamp"])
            if "first_prompt" not in out:
                prompt = _is_prompt(ev)
                if prompt:
                    out["first_prompt"] = _clip(prompt, 500)
    return out


def _jsonl_full(path: Path) -> dict:
    """Message count, last message and model; parses the whole transcript."""
    state: dict[str, Any] = {"model": None}

    def events() -> Iterator[dict]:
        for ev in _iter_events(path):
            if ev.get("type") == "assistant":
                m = (ev.get("message") or {}).get("model")
                if isinstance(m, str) and m and not m.startswith("<"):
                    state["model"] = m
            yield ev

    count, last = 0, None
    for msg in _event_messages(events()):
        count += 1
        last = msg
    return {"messages": count, "last": last, "model": state["model"]}


# ---- Claude Code


def _read_desktop_record(path: Path) -> Optional[dict]:
    d = _read_json(path)
    if not isinstance(d, dict):
        return None
    keep = ("sessionId", "cliSessionId", "lastAssistantCliSessionId", "title", "titleSource",
            "isArchived", "cwd", "lastActivityAt", "createdAt", "model")
    return {k: d.get(k) for k in keep}


def _desktop_code_index() -> dict[str, dict]:
    """CLI session id -> the desktop app's record for it (name, archived, ...)."""
    primary: dict[str, dict] = {}
    secondary: dict[str, dict] = {}
    if not DESKTOP_CODE_DIR.is_dir():
        return primary
    with _build_lock:
        for p in DESKTOP_CODE_DIR.glob("*/*/local_*.json"):
            rec = _cached("desktop-code", p, _read_desktop_record)
            if not rec:
                continue
            for cid, table in ((rec.get("cliSessionId"), primary), (rec.get("lastAssistantCliSessionId"), secondary)):
                if isinstance(cid, str) and cid:
                    cur = table.get(cid)
                    if cur is None or (rec.get("lastActivityAt") or 0) >= (cur.get("lastActivityAt") or 0):
                        table[cid] = rec
    return {**secondary, **primary}


def _code_stub(path: Path) -> Optional[Session]:
    try:
        st = path.stat()
    except OSError:
        return None
    return Session(session_id=path.stem, session_type="claude_code", origin="claude_code_cli",
                   updated=st.st_mtime, path=path, loaded=False)


def _fill_code(s: Session, desk: Optional[dict] = None) -> Session:
    if s.loaded:
        return s
    light = _cached("light", s.path, _jsonl_light) or {}
    rec = (desk if desk is not None else _desktop_code_index()).get(s.session_id)
    first = light.get("first_prompt")
    auto = light.get("ai_title") or light.get("summary")
    s.first_prompt = first
    s.original_title = auto or (_clip(first, 80) if first else None)
    if rec and isinstance(rec.get("title"), str) and rec["title"].strip():
        s.name = rec["title"].strip()
        s.name_source = "user" if rec.get("titleSource") == "user" else "app"
    elif light.get("custom_title"):
        s.name, s.name_source = light["custom_title"], "user"
    elif auto:
        s.name, s.name_source = auto, "app"
    elif first:
        s.name, s.name_source = _clip(first, 80), "first prompt"
    s.project = light.get("cwd") or (rec or {}).get("cwd") or s.path.parent.name
    s.created = light.get("created") or _ms((rec or {}).get("createdAt"))
    s.lineage = list(light.get("lineage") or [])
    if rec:
        s.origin = "claude_code_desktop"
        s.archived = rec.get("isArchived")
        if rec.get("sessionId"):
            s.aliases = [rec["sessionId"]]
    s.loaded = True
    return s


def _code_files() -> list[Path]:
    if not PROJECTS_DIR.is_dir():
        return []
    return [p for p in PROJECTS_DIR.glob("*/*.jsonl") if p.is_file()]


def _link_chains(sessions: list[Session]) -> None:
    """Connect transcripts that continue one another.

    When a conversation fills its context, Claude compacts it and carries on in a new
    transcript file that records where it came from (a derived-from event). The app
    shows the whole chain as one session, so the chain is read as one history.
    """
    by_id = {s.session_id: s for s in sessions}
    for t in sessions:
        if not t.lineage:
            continue
        parent = by_id.get(t.lineage[-1])
        if parent is None or parent is t or not t.created:
            continue
        if parent.updated > t.created + 300:
            continue  # the earlier one kept going: a real fork, not a continuation
        t.prev = parent
        if parent.next is None or (parent.next.created or 0) > t.created:
            parent.next = t


def _chain(s: Session) -> list[Session]:
    """The transcripts that make up this session's history, oldest first."""
    out = [s]
    while out[0].prev is not None and out[0].prev not in out and len(out) < 100:
        out.insert(0, out[0].prev)
    return out


def _head(s: Session) -> Session:
    seen = {id(s)}
    while s.next is not None and id(s.next) not in seen:
        s = s.next
        seen.add(id(s))
    return s


def _code_sessions(filled: bool) -> list[Session]:
    stubs = [s for s in (_code_stub(p) for p in _code_files()) if s]
    if filled:
        with _build_lock:
            desk = _desktop_code_index()
            for s in stubs:
                _fill_code(s, desk)
        _link_chains(stubs)
    return stubs


# ---- Cowork on this Mac (local VM sessions)


def _folders_of(value: Any) -> list[str]:
    out = []
    for f in value or []:
        if isinstance(f, str) and f:
            out.append(f)
        elif isinstance(f, dict):
            p = f.get("path") or f.get("hostPath") or f.get("folder")
            if isinstance(p, str) and p:
                out.append(p)
    return out


def _read_cowork_meta(path: Path) -> Optional[dict]:
    d = _read_json(path)
    if not isinstance(d, dict) or not d.get("sessionId"):
        return None
    keep = ("sessionId", "cliSessionId", "title", "createdAt", "lastActivityAt", "model", "isArchived",
            "sessionType", "scheduledTaskId", "userSelectedFolders", "initialMessage")
    out = {k: d.get(k) for k in keep}
    if isinstance(out.get("initialMessage"), str):
        out["initialMessage"] = out["initialMessage"][:500]
    return out


def _cowork_transcript(meta_path: Path, cli_id: Optional[str]) -> Optional[Path]:
    folder = meta_path.with_suffix("")
    if cli_id:
        for p in folder.glob(f".claude/projects/*/{cli_id}.jsonl"):
            return p
    found = sorted(folder.glob(".claude/projects/*/*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    if found:
        return found[0]
    audit = folder / "audit.jsonl"
    return audit if audit.is_file() else None


def _cowork_local_session(meta_path: Path) -> Optional[Session]:
    m = _cached("cowork-meta", meta_path, _read_cowork_meta)
    if not m:
        return None
    path = _cowork_transcript(meta_path, m.get("cliSessionId"))
    updated = _ms(m.get("lastActivityAt")) or 0
    if path:
        updated = max(updated, path.stat().st_mtime)
    folders = _folders_of(m.get("userSelectedFolders"))
    first = m.get("initialMessage") if isinstance(m.get("initialMessage"), str) else None
    if path and not first:
        first = (_cached("light", path, _jsonl_light) or {}).get("first_prompt")
    title = m.get("title") if isinstance(m.get("title"), str) and m["title"].strip() else None
    s = Session(session_id=m["sessionId"], session_type="cowork", origin="cowork_local", updated=updated,
                path=path, first_prompt=first, project=folders[0] if folders else None, folders=folders,
                created=_ms(m.get("createdAt")), model=m.get("model"), archived=m.get("isArchived"))
    s.original_title = _clip(first, 80) if first else None
    s.name = title or s.original_title
    s.name_source = "app" if title else ("first prompt" if first else None)
    if m.get("sessionType"):
        s.status = f"{m['sessionType']} task" + (f" ({m['scheduledTaskId']})" if m.get("scheduledTaskId") else "")
    if m.get("cliSessionId"):
        s.aliases = [m["cliSessionId"]]
    return s


def _cowork_local_sessions() -> list[Session]:
    if not COWORK_ENABLED or not COWORK_LOCAL_DIR.is_dir():
        return []
    out = []
    for p in COWORK_LOCAL_DIR.glob("*/*/local_*.json"):
        s = _cowork_local_session(p)
        if s:
            out.append(s)
    return out


# ---- Cowork in the cloud (cached by the desktop app)

_idb_state: dict[str, Any] = {"sig": None, "val": None}


def _idb_signature() -> tuple:
    sig = []
    for base in (IDB_DIR, IDB_BLOB_DIR):
        if not base.is_dir():
            continue
        for p in base.rglob("*"):
            try:
                st = p.stat()
            except OSError:
                continue
            if p.is_file():
                sig.append((str(p), st.st_mtime_ns, st.st_size))
    return tuple(sorted(sig))


def _iter_conversations(data: Any) -> Iterator[dict]:
    if isinstance(data, list):
        for x in data:
            if isinstance(x, dict) and x.get("uuid"):
                yield x
            elif isinstance(x, (dict, list)):
                yield from _iter_conversations(x)
    elif isinstance(data, dict):
        for k in ("pages", "data"):
            if isinstance(data.get(k), list):
                yield from _iter_conversations(data[k])


def _folder_maps() -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """(remote session id -> folders, chat id -> folders) granted to cloud sessions on this Mac."""
    by_session: dict[str, list[str]] = {}
    by_chat: dict[str, list[str]] = {}
    for p in COWORK_LOCAL_DIR.glob("*/*/remote-session-spaces.json"):
        d = _cached("json", p, _read_json) or {}
        for e in d.get("entries") or []:
            if isinstance(e, dict) and e.get("sessionId"):
                by_session[e["sessionId"]] = _folders_of(e.get("folders"))
    prefs = (_cached("json", DESKTOP_CONFIG, _read_json) or {}).get("preferences") or {}
    for sid, folders in (prefs.get("remoteSessionFolderGrants") or {}).items():
        by_session.setdefault(sid, _folders_of(folders))
    for chat, grant in (prefs.get("remoteChatFolderGrants") or {}).items():
        if isinstance(grant, dict):
            by_chat[chat] = _folders_of(grant.get("folders"))
    return by_session, by_chat


def _build_cloud_index() -> dict:
    values = list(cc.iter_idb_values(IDB_DIR, IDB_BLOB_DIR, {"keyval-store", "claude-conversation-store"},
                                     decode_blob=lambda f: _cached("idb-blob", f, cc.decode_blob_file)))
    remote: dict[str, dict] = {}
    chat_to_session: dict[str, str] = {}
    convs: dict[str, dict] = {}
    transcripts: dict[str, dict] = {}

    def keep_transcript(uuid: str, msgs: list, at: float, source: str) -> None:
        cur = transcripts.get(uuid)
        if cur is None or (at, len(msgs)) > (cur["at"], len(cur["messages"])):
            transcripts[uuid] = {"messages": msgs, "at": at, "source": source}

    clients = [v for v in values if isinstance(v, dict) and isinstance(v.get("clientState"), dict)]
    clients.sort(key=lambda v: v.get("timestamp") or 0)  # newest last, so it wins
    for client in clients:
        for q in client["clientState"].get("queries") or []:
            if not isinstance(q, dict):
                continue
            key = q.get("queryKey")
            state = q.get("state") or {}
            data = state.get("data")
            if not isinstance(key, list) or not key or data is None:
                continue
            at = _ms(state.get("dataUpdatedAt")) or _ms(client.get("timestamp")) or 0
            kind = key[0]
            if kind == "cowork-remote-sessions" and isinstance(data, list):
                for s in data:
                    if isinstance(s, dict) and isinstance(s.get("sessionId"), str):
                        remote[s["sessionId"]] = s
            elif kind == "cowork-session-chats" and isinstance(data, dict):
                for sid, x in data.items():
                    if isinstance(x, dict) and isinstance(x.get("chat"), str):
                        chat_to_session[x["chat"]] = sid
            elif kind == "chat_conversation_list":
                for c in _iter_conversations(data):
                    cur = convs.get(c["uuid"])
                    if cur is None or (c.get("updated_at") or "") >= (cur.get("updated_at") or ""):
                        convs[c["uuid"]] = c
            elif kind == "hub_transcript" and isinstance(data, dict):
                ref = key[2] if len(key) > 2 and isinstance(key[2], dict) else {}
                if isinstance(ref.get("uuid"), str) and isinstance(data.get("messages"), list):
                    keep_transcript(ref["uuid"], data["messages"], at, "desktop app query cache")
    for v in values:
        if isinstance(v, dict) and isinstance(v.get("conversationUuid"), str) and isinstance(v.get("tree"), dict):
            tree = v["tree"]
            if isinstance(tree.get("messages"), list) and tree["messages"]:
                at = _ms(v.get("fetchedAt")) or _ms(v.get("writtenAt")) or 0
                keep_transcript(v["conversationUuid"], tree["messages"], at, "desktop app conversation store")
            if isinstance(tree.get("proxiedCoworkSessionId"), str):
                chat_to_session[v["conversationUuid"]] = tree["proxiedCoworkSessionId"]
    for uuid, c in convs.items():
        if isinstance(c.get("workspace_session_id"), str) and c["workspace_session_id"]:
            chat_to_session[uuid] = c["workspace_session_id"]

    by_session, by_chat = _folder_maps()
    sessions: dict[str, Session] = {}

    def get(sid: str) -> Session:
        if sid not in sessions:
            sessions[sid] = Session(session_id=sid, session_type="cowork", origin="cowork_cloud", updated=0)
        return sessions[sid]

    for sid, r in remote.items():
        s = get(sid)
        if isinstance(r.get("title"), str) and r["title"].strip():
            s.name, s.name_source = r["title"].strip(), "app"
        s.model = r.get("model")
        s.created = _ms(r.get("createdAt"))
        s.updated = max(s.updated, _ms(r.get("lastActivityAt")) or 0)
        s.archived = r.get("isArchived")
        s.status = r.get("liveStatus") or r.get("rawSessionStatus")
        s.running = r.get("isRunning")
        s.folders = _folders_of(r.get("userSelectedFolders"))
    for chat, sid in chat_to_session.items():
        s = get(sid)
        s.chat_id = s.chat_id or chat
        c = convs.get(chat)
        if c:
            if not s.name and isinstance(c.get("name"), str) and c["name"].strip():
                s.name, s.name_source = c["name"].strip(), "app"
            s.model = s.model or c.get("model")
            s.created = s.created or _parse_iso(c.get("created_at"))
            s.updated = max(s.updated, _parse_iso(c.get("updated_at")) or 0)
            if s.archived is None:
                s.archived = c.get("is_archived")
    for s in sessions.values():
        suffix = s.session_id[4:] if s.session_id.startswith("cse_") else None
        s.aliases = [a for a in (f"session_{suffix}" if suffix else None, s.chat_id) if a]
        folders = list(s.folders)
        for extra in (by_session.get(f"session_{suffix}") if suffix else None, by_chat.get(s.chat_id or "")):
            for f in extra or []:
                if f not in folders:
                    folders.append(f)
        s.folders = folders
        s.project = folders[0] if folders else None
        t = transcripts.get(s.chat_id or "")
        if t:
            s.cloud_messages = t["messages"]
            s.cloud_cached_at = t["at"]
            first = next((m for m in t["messages"] if isinstance(m, dict) and m.get("sender") == "human"), None)
            if first:
                text = " ".join(b.get("text", "") for b in first.get("content") or []
                                if isinstance(b, dict) and b.get("type") == "text").strip()
                if text:
                    s.first_prompt = _clip(text, 500)
                    s.original_title = _clip(text, 80)
            if not s.updated:
                s.updated = t["at"]
        if not s.name and s.original_title:
            s.name, s.name_source = s.original_title, "first prompt"
    return {"sessions": sessions, "transcripts": len(transcripts), "built": time.time()}


def _cloud_index() -> dict:
    empty = {"sessions": {}, "transcripts": 0, "built": None}
    if not COWORK_ENABLED or not IDB_DIR.is_dir():
        return empty
    with _build_lock:
        sig = _idb_signature()
        if _idb_state["sig"] != sig:
            try:
                _idb_state["val"] = _build_cloud_index()
            except Exception as e:  # an app update may change the cache format
                _idb_state["val"] = {**empty, "error": f"{type(e).__name__}: {e}"}
            _idb_state["sig"] = sig
        return _idb_state["val"]


def _cloud_sessions() -> list[Session]:
    return list(_cloud_index()["sessions"].values())


def _cloud_block(block: dict) -> Optional[tuple[str, str]]:
    t = block.get("type")
    if t == "tool_use":
        name = block.get("hub_chrome_tool") or block.get("name") or "tool"
        line = f"[tool call: {name}]"
        if block.get("message"):
            line += f" {block['message']}"
        if block.get("input"):
            line += " " + json.dumps(block["input"], ensure_ascii=False)[:TOOL_CLIP]
        return "tool_call", line
    if t == "tool_result":
        parts = []
        for c in block.get("content") or []:
            if isinstance(c, dict):
                if isinstance(c.get("text"), str):
                    parts.append(c["text"])
                elif c.get("type") == "image":
                    parts.append("[image]")
            elif isinstance(c, str):
                parts.append(c)
        for f in block.get("saved_files") or []:
            if isinstance(f, dict) and f.get("path"):
                parts.append(f"[saved file: {f['path']}]")
        if not parts:
            return None
        err = " (error)" if block.get("is_error") else ""
        return "tool_result", f"[tool result: {block.get('name') or 'tool'}{err}] " + "\n".join(parts)[:TOOL_CLIP]
    if t == "thinking":
        bits = [x.get("summary") for x in block.get("summaries") or [] if isinstance(x, dict) and x.get("summary")]
        if isinstance(block.get("thinking"), str) and block["thinking"].strip():
            bits.append(block["thinking"][:TOOL_CLIP])
        return ("thinking", "[thinking] " + " / ".join(bits)) if bits else None
    return None


def _cloud_messages(raw: list, include_tools: bool = False) -> Iterator[dict]:
    for m in raw or []:
        if not isinstance(m, dict):
            continue
        role = "user" if m.get("sender") == "human" else "assistant"
        when = m.get("created_at")
        texts: list[str] = []
        for b in m.get("content") or []:
            if not isinstance(b, dict):
                continue
            if b.get("type") == "text":
                if isinstance(b.get("text"), str) and b["text"].strip():
                    texts.append(b["text"].strip())
                continue
            if not include_tools:
                continue
            got = _cloud_block(b)
            if not got:
                continue
            if texts:
                yield {"role": role, "time": when, "kind": "text", "text": "\n\n".join(texts)}
                texts = []
            yield {"role": role, "time": b.get("start_timestamp") or when, "kind": got[0], "text": got[1]}
        if role == "user":
            names = [a.get("file_name") for a in (m.get("attachments") or []) + (m.get("files") or [])
                     if isinstance(a, dict) and a.get("file_name")]
            if names:
                texts.append("[attached: " + ", ".join(names) + "]")
        if texts:
            yield {"role": role, "time": when, "kind": "text", "text": "\n\n".join(texts)}


# ---- all sessions


def _wants(session_type: str, kind: str) -> bool:
    return session_type in ("all", kind)


def _all_sessions(session_type: str = "all", filled: bool = True) -> list[Session]:
    out: list[Session] = []
    if _wants(session_type, "claude_code"):
        out += _code_sessions(filled)
    if _wants(session_type, "cowork"):
        out += _cowork_local_sessions()
        out += _cloud_sessions()
    out.sort(key=lambda s: s.updated, reverse=True)
    return out


def _messages(s: Session, include_tools: bool = False) -> Iterator[dict]:
    if s.path is not None:
        yield from _event_messages(_iter_events(s.path), include_tools)
    elif s.cloud_messages:
        yield from _cloud_messages(s.cloud_messages, include_tools)


def _resolve(session_id: str) -> Session:
    sid = (session_id or "").strip()
    if not SESSION_ID_RE.match(sid):
        raise ValueError("That doesn't look like a session id. Call list_sessions or search_sessions to see the ids.")
    code = _code_sessions(filled=True)
    for s in code:
        if s.session_id == sid:
            return s
    for s in code:
        if sid in s.aliases:
            return s
    for s in _cowork_local_sessions() + _cloud_sessions():
        if s.session_id == sid or sid in s.aliases:
            return s
    raise ValueError(f"No session with id {sid}. Call list_sessions or search_sessions to see the ids.")


def _describe(s: Session) -> dict:
    """The summary of one session that tools return."""
    if s.session_type == "claude_code":
        _fill_code(s)
    count: Optional[int] = None
    last = None
    model = s.model
    chain = _chain(s)
    if s.path is not None:
        full = _cached("full", s.path, _jsonl_full) or {}
        count, last = full.get("messages", 0), full.get("last")
        model = model or full.get("model")
        for seg in chain[:-1]:
            count += (_cached("full", seg.path, _jsonl_full) or {}).get("messages", 0)
    elif s.cloud_messages is not None:
        msgs = list(_cloud_messages(s.cloud_messages))
        count, last = len(msgs), (msgs[-1] if msgs else None)
    age = time.time() - s.updated if s.updated else None
    active = bool(s.running) or (age is not None and age < ACTIVE_WINDOW)
    out: dict[str, Any] = {
        "session_id": s.session_id,
        "session_type": s.session_type,
        "origin": s.origin,
        "title": redact(s.name),
        "display_name": redact(s.name),
        "name_source": s.name_source,
        "original_title": redact(next((c.original_title for c in chain if c.original_title), None)),
        "project": s.project,
        "folders": s.folders if s.session_type == "cowork" else None,
        "created_at": _iso(chain[0].created or s.created),
        "last_updated": _iso(s.updated),
        "recently_active": active,
        "messages": count,
        "last_message": redact(f"{last['role']}: {_clip(last['text'], 200)}") if last else None,
        "model": model,
        "archived": s.archived,
        "status": s.status,
        "other_ids": s.aliases or None,
        "transcript_available": s.path is not None or bool(s.cloud_messages),
        "earlier_segments": [c.session_id for c in chain[:-1]] or None,
        "continued_in": _head(s).session_id if s.next is not None else None,
    }
    if s.origin == "cowork_cloud":
        out["chat_id"] = s.chat_id
        out["transcript_cached_at"] = _iso(s.cloud_cached_at)
    return {k: v for k, v in out.items() if v is not None}


def _project_matches(s: Session, needle: str) -> bool:
    n = needle.lower()
    return any(n in str(p).lower() for p in [s.project, *s.folders] if p)


# ------------------------------------------------------------------ search ---


def _norm(text: str) -> str:
    text = unicodedata.normalize("NFKC", str(text)).casefold()
    return " ".join("".join(ch if unicodedata.category(ch)[0] in "LMN" else " " for ch in text).split())


def _token_match(q: str, t: str) -> bool:
    if q == t or t.startswith(q):
        return True
    if len(q) >= 3 and q in t:
        return True
    return len(q) >= 4 and len(t) >= 4 and difflib.SequenceMatcher(None, q, t).ratio() >= 0.8


def _name_score(query: str, text: Optional[str]) -> int:
    """How well a name matches: exact 95, contains 90, every word (fuzzily) 75, else 0."""
    if not text:
        return 0
    nq, nt = _norm(query), _norm(text)
    if not nq or not nt:
        return 0
    if nq == nt:
        return 95
    if nq in nt:
        return 90
    words = nt.split()
    if all(any(_token_match(q, w) for w in words) for q in nq.split()):
        return 75
    return 0


def _meta_match(s: Session, query: str) -> tuple[int, list[str]]:
    q = query.strip().lower()
    ids = [s.session_id, *s.aliases]
    if any(i and (i.lower() == q or (len(q) >= 8 and i.lower().startswith(q))) for i in ids):
        return 100, ["session_id"]
    best, why = 0, []
    for label, text in (("name", s.name), ("original_title", s.original_title)):
        sc = _name_score(query, text)
        if sc > best:
            best, why = sc, [label]
        elif sc and sc == best:
            why.append(label)
    paths = [p for p in [s.project, *s.folders] if p]
    if any(q in p.lower() for p in paths) and best < 50:
        best, why = 50, ["project"]
    return best, why


def _raw_contains(path: Path, needle: bytes) -> bool:
    """Case-insensitive (ASCII) check of a file's raw bytes, read in chunks."""
    chunk, keep = 32 << 20, len(needle)
    prev = b""
    with path.open("rb") as f:
        while True:
            buf = f.read(chunk)
            if not buf:
                return False
            if needle in (prev + buf).lower():
                return True
            prev = buf[-keep:]


def _content_hit(s: Session, query: str, include_tools: bool) -> Optional[str]:
    q = query.lower()
    if s.path is not None and query.isascii() and '"' not in query and "\\" not in query:
        # Cheap pre-check on the raw file before parsing it.
        try:
            if not _raw_contains(s.path, q.encode()):
                return None
        except OSError:
            return None
    for msg in _messages(s, include_tools):
        i = msg["text"].lower().find(q)
        if i >= 0:
            start = max(0, i - 80)
            return f"{msg['role']}: …{_clip(msg['text'][start:i + 160], 240)}"
    return None


# ------------------------------------------------------------ tool bodies ---


def _list_sessions(limit: int, project_contains: Optional[str], session_type: str) -> list[dict]:
    limit = max(1, min(limit, 100))
    out: list[dict] = []
    for s in _all_sessions(session_type, filled=True):
        if s.next is not None:
            continue  # shown as part of the session that continues it
        if project_contains and not _project_matches(s, project_contains):
            continue
        info = _describe(s)
        if s.session_type == "claude_code" or s.origin == "cowork_local":
            if not info.get("messages"):
                continue
        out.append(info)
        if len(out) >= limit:
            break
    return out


def _read_session(session_id: str, last_n: int, include_tool_calls: bool, max_chars: int,
                  offset: int, full_history: bool) -> dict:
    s = _resolve(session_id)
    segments = _chain(s) if full_history else [s]
    msgs: list[dict] = []
    for seg in segments:
        for m in _messages(seg, include_tool_calls):
            if len(segments) > 1:
                m["segment"] = seg.session_id
            msgs.append(m)
    last_n = max(1, min(last_n, 500))
    max_chars = max(200, min(max_chars, 50_000))
    end = len(msgs) - max(0, min(offset, len(msgs)))
    start = max(0, end - last_n)
    shown = msgs[start:end]
    for i, m in enumerate(shown):
        m["index"] = start + i
        m["text"] = redact(m["text"][:max_chars])
    out = {**_describe(s), "total_messages": len(msgs), "showing": len(shown), "first_index": start,
           "conversation": shown}
    if start > 0:
        out["more"] = f"{start} earlier messages; call again with offset={len(msgs) - start} to page back."
    if s.first_prompt:
        out["first_prompt"] = redact(s.first_prompt)
    if s.origin == "cowork_cloud":
        out["note"] = CLOUD_NOTE if s.cloud_messages else (
            "Cloud Cowork session with no cached transcript on this Mac. Open it once in the Claude "
            "desktop app and it becomes readable here.")
    return out


def _search_sessions(query: str, limit: int, session_type: str, search_in: str, include_tool_calls: bool) -> list[dict]:
    query = (query or "").strip()
    if not query:
        raise ValueError("Give some text to search for.")
    limit = max(1, min(limit, 50))
    sessions = _all_sessions(session_type, filled=True)
    hits: list[tuple[Session, list[str], Optional[str]]] = []
    if search_in in ("all", "names"):
        scored = []
        for s in sessions:
            if s.next is not None:
                continue
            score, why = _meta_match(s, query)
            if score:
                scored.append((score, s.updated, s, why))
        scored.sort(key=lambda x: (-x[0], -x[1]))
        hits = [(s, why, None) for _, _, s, why in scored[:limit]]
    if search_in in ("all", "content") and len(hits) < limit:
        seen = {id(h[0]) for h in hits}
        deadline = time.time() + SEARCH_BUDGET
        for s in sessions:
            if time.time() > deadline:
                break  # keep replies inside the client's patience; newest sessions were searched first
            head = _head(s)
            if id(head) in seen:
                continue
            snippet = _content_hit(s, query, include_tool_calls)
            if snippet:
                seen.add(id(head))
                if head is not s:
                    snippet += f" (in earlier segment {s.session_id})"
                hits.append((head, ["content"], snippet))
                if len(hits) >= limit:
                    break
    out = []
    for s, why, snippet in hits:
        info = _describe(s)
        info["matched_on"] = why
        if snippet:
            info["match"] = redact(snippet)
        out.append(info)
    return out


def _session_sources() -> dict:
    code = _code_files()
    local = _cowork_local_sessions()
    cloud = _cloud_index()
    cloud_sessions = list(cloud["sessions"].values())
    out = {
        "claude_code": {
            "sessions": len(code),
            "transcripts": str(PROJECTS_DIR),
            "names_from": str(DESKTOP_CODE_DIR) + " (desktop app) and custom-title events in each transcript",
            "detail": "Full history: messages, tool calls and results.",
        },
        "cowork_local": {
            "sessions": len(local),
            "metadata": str(COWORK_LOCAL_DIR),
            "detail": "Cowork sessions that ran in the desktop app's local VM. Full history.",
        },
        "cowork_cloud": {
            "sessions": len(cloud_sessions),
            "with_cached_transcript": sum(1 for s in cloud_sessions if s.cloud_messages),
            "cache": str(IDB_DIR.parent),
            "cache_read_at": _iso(cloud.get("built")),
            "detail": ("Cowork sessions that run in the cloud. Only what the desktop app has cached is "
                       "visible: the recent session list and transcripts of chats opened in the app. Tool "
                       "inputs and outputs are as the app shows them, sometimes shortened or omitted."),
        },
    }
    if cloud.get("error"):
        out["cowork_cloud"]["error"] = cloud["error"]
    if not COWORK_ENABLED:
        out["cowork_local"]["detail"] = out["cowork_cloud"]["detail"] = "Turned off (CSM_COWORK=0)."
    out["remote_control"] = _remote_control_info()
    return out


# ------------------------------------------------------------ read tools ---


@mcp.tool(annotations=READ_ONLY)
async def list_sessions(limit: int = 20, project_contains: Optional[str] = None,
                        session_type: SessionType = "all") -> list[dict]:
    """List Claude Code and Cowork sessions on this Mac, newest first.

    Each entry has the session id, its type (claude_code or cowork), the name shown in
    the Claude app (title / display_name), the auto-generated or first-prompt title
    (original_title), the project folder, created and last-changed times, whether it
    changed in the last two minutes (a sign it is running), and the last message.

    Args:
        limit: how many sessions to return (1-100).
        project_contains: only sessions whose project or folder path contains this text.
        session_type: "claude_code", "cowork" or "all" (default).
    """
    return await anyio.to_thread.run_sync(_list_sessions, limit, project_contains, session_type)


@mcp.tool(annotations=READ_ONLY)
async def read_session(session_id: str, last_n: int = 30, include_tool_calls: bool = False,
                       max_chars: int = 4000, offset: int = 0, full_history: bool = True) -> dict:
    """Read the conversation of one Claude Code or Cowork session.

    A session the app shows as one conversation may be stored as several transcripts
    (Claude carries on in a new one after compacting a long conversation); they are
    read together, oldest first, and each message says which segment it came from.

    Args:
        session_id: id from list_sessions or search_sessions (any id in other_ids works too).
        last_n: how many messages to return (1-500), counting back from the newest.
        include_tool_calls: also return the tool calls Claude made (commands, file edits,
            browser actions) and their results, each shortened to about 1500 characters.
        max_chars: longest text returned per message (200-50000).
        offset: skip this many of the newest messages first, to page back through a
            long session (the reply's "more" field gives the next offset).
        full_history: include the earlier transcripts this session continues (default true).
    """
    return await anyio.to_thread.run_sync(_read_session, session_id, last_n, include_tool_calls, max_chars,
                                          offset, full_history)


@mcp.tool(annotations=READ_ONLY)
async def search_sessions(query: str, limit: int = 10, session_type: SessionType = "all",
                          search_in: SearchIn = "all", include_tool_calls: bool = False) -> list[dict]:
    """Find sessions by name, session id, project path or conversation text.

    Names match case-insensitively, by part of a word and despite small spelling
    differences ("Behavior" finds "Behaviour"). Name, id and path matches come first;
    then sessions whose conversation contains the text. Each result says what matched
    (matched_on) and, for conversation matches, shows the matching passage.

    Args:
        query: name, id, path fragment or text to look for.
        limit: how many sessions to return (1-50).
        session_type: "claude_code", "cowork" or "all" (default).
        search_in: "names" (names, ids, paths), "content" (conversation text) or "all".
        include_tool_calls: also search tool calls and their results.
    """
    return await anyio.to_thread.run_sync(_search_sessions, query, limit, session_type, search_in, include_tool_calls)


@mcp.tool(annotations=READ_ONLY)
async def session_sources() -> dict:
    """Where sessions are read from on this Mac, how many each source has, and its limits."""
    return await anyio.to_thread.run_sync(_session_sources)


# ------------------------------------------------------- remote control ---
#
# Prompts run as background jobs (jobs.py): every call returns at once with a job_id,
# Claude keeps working in a detached process, and ChatGPT checks back with the job tools.

def _not_writable(s: Session) -> RuntimeError:
    """Why a session can't take a prompt from here, with the exact steps to send it in the Claude app instead."""
    if s.session_type != "cowork":
        return RuntimeError("That Claude Code session has no transcript on this Mac, so it can't be resumed here.")
    name = redact(s.name) or "the session"
    when = _iso(s.updated)
    seen = f" (last active {when})" if when else ""
    unarchive = " It's archived: find it under Archived in Cowork and unarchive it first." if s.archived else ""
    if s.origin == "cowork_cloud":
        where = (f"\u201c{name}\u201d is a Cowork session that runs in the cloud, on Anthropic's servers (id "
                 f"{s.session_id}). Nothing documented lets another program send a prompt into a Cowork session: the "
                 "Claude apps are the only way in. (Claude Code's `claude -p --cloud <id>` is documented only for "
                 "Claude Code cloud sessions, not Cowork.)")
        steps = (f"To send it: open Claude on any device (the desktop app, claude.ai in a browser, or the mobile app), "
                 f"go to Cowork, open \u201c{name}\u201d{seen}, paste the prompt and send it.{unarchive} A cloud "
                 "session keeps working after the app is closed.")
    else:
        folder = f", folder {s.project}" if s.project else ""
        where = (f"\u201c{name}\u201d is a Cowork session that runs on this Mac, inside Claude Desktop's virtual "
                 f"machine (id {s.session_id}). Nothing documented lets another program send a prompt into it: Claude "
                 "Desktop is the only way in.")
        steps = (f"To send it: open Claude Desktop on this Mac, go to Cowork, open \u201c{name}\u201d{seen}{folder}, "
                 f"paste the prompt and send it.{unarchive} It runs only while Claude Desktop is open on this Mac.")
    return RuntimeError(f"No prompt was sent. {where} {steps} Retrying from here won't work; give the user these "
                        "steps. (docs/HOW_IT_WORKS.md, \"Why Cowork is read-only\".)")
ALLOWED_SESSIONS = [x.strip() for x in os.environ.get("CSM_ALLOWED_SESSIONS", "").split(",") if x.strip()]
PermissionMode = Literal["default", "manual", "auto", "acceptEdits", "plan", "dontAsk", "bypassPermissions"]
Effort = Literal["low", "medium", "high", "xhigh", "extra", "max"]
MODEL_ALIASES = jobs.MODEL_ALIASES
WhenOpen = Literal["wait", "fork", "release"]
JobFilter = Literal["active", "finished", "queued", "running", "waiting_for_approval", "completed", "failed",
                    "cancelled", "interrupted"]
_MODEL_RE = jobs.MODEL_RE


def _check_allowed(folder: Path) -> Path:
    folder = folder.expanduser().resolve()
    in_roots = any(folder == root or root in folder.parents for root in ALLOWED_ROOTS)
    if not in_roots and jobs.grant_for(str(folder)) is None:
        if not ALLOWED_ROOTS and not jobs.grants():
            raise PermissionError("No project folders are allowed yet. Set CSM_ALLOWED_ROOTS in settings.env, or "
                                  "approve a folder with `.venv/bin/python jobs.py grant <folder>` in Terminal.")
        raise PermissionError(f"{folder} is outside the folders Claude may be run in (CSM_ALLOWED_ROOTS, or a folder "
                              "approved on this Mac with `jobs.py grant`).")
    if not folder.is_dir():
        raise ValueError(f"{folder} isn't a folder.")
    return folder


def _pick_session(text: str) -> Session:
    """A session by id, other id, or display name (case-insensitive, partial, small typos)."""
    text = (text or "").strip()
    if not text:
        raise ValueError("Say which session: its id or its name.")
    if SESSION_ID_RE.match(text):
        try:
            return _resolve(text)
        except ValueError:
            pass
    scored = []
    for s in _all_sessions("all", filled=True):
        if s.next is not None:
            continue
        score, why = _meta_match(s, text)
        if score >= 75:
            scored.append((score, s))
    if not scored:
        raise LookupError(f"No session is named like {text!r}. Use search_sessions to find it, then pass its id.")
    best = max(sc for sc, _ in scored)
    top = sorted((s for sc, s in scored if sc == best), key=lambda s: -s.updated)
    if len(top) > 1:
        names = "; ".join(f"{s.name!r} (id {s.session_id}, {s.project or 'no folder'})" for s in top[:6])
        raise LookupError(f"{len(top)} sessions match {text!r} equally well: {names}. Send again with the id.")
    return top[0]


def _session_allowed(s: Session, ids: list[str]) -> None:
    if not ALLOWED_SESSIONS:
        return
    name = (s.name or "").casefold()
    if any(e in ids or e.casefold() == name for e in ALLOWED_SESSIONS):
        return
    raise PermissionError("That session isn't in CSM_ALLOWED_SESSIONS, so prompts can't be sent to it.")


def _job_reply(status: dict, duplicate: bool) -> dict:
    if duplicate:
        status["duplicate"] = True
        status["note"] = ("This prompt was already sent to the same place in the last "
                          f"{jobs.DUPLICATE_WINDOW // 60} minutes, so that job is returned instead of running it "
                          "twice. Pass allow_repeat=true to run it again on purpose.")
    return status


def _model_or_none(model: Optional[str]) -> Optional[str]:
    """A model id recorded in a session (used to resume it with the same model), or None."""
    return model if model and _MODEL_RE.match(model) else None


def _model_arg(model: Optional[str]) -> Optional[str]:
    """The model a caller asked for, as Claude Code's --model takes it: an alias (opus, fable, sonnet, haiku),
    a full id (claude-opus-5-5) or a name as the Claude apps show it ("Opus 5.5"). None when none was given;
    ValueError for anything else, rather than quietly running on another model."""
    return jobs.normalize_model(model)


_PR_RE = re.compile(r"(?:/pull/|\bPR\s*#?|\bpull request\s*#?)(\d+)", re.I)
_TICKET_RE = re.compile(r"\b[A-Z][A-Z0-9]{1,14}-\d{1,7}\b")


def _fork_name(title: Optional[str], prompt: str) -> str:
    """A name for a copy of a session: the original's name and what the prompt is about."""
    base = re.sub(r"\s+", " ", (title or "").strip()) or "Claude session"
    if len(base) > 60:   # an unnamed session's title is its first prompt
        base = base[:57].rstrip(" ,.;:") + "\u2026"
    if (m := _PR_RE.search(prompt)):
        hint = f"PR {m.group(1)}"
    elif (m := _TICKET_RE.search(prompt)):
        hint = m.group(0)
    else:
        words = re.sub(r"\s+", " ", re.sub(r"https?://\S+", "", prompt)).strip().split(" ")
        hint = " ".join(words[:6])[:48].rstrip(" ,.;:") or time.strftime("copy %d %b %H:%M")
    return _clip(f"{base} — {hint}", 120)


def _desktop_opt(open_in_desktop: Optional[bool]) -> str:
    if open_in_desktop is None:
        return "when_done" if jobs.OPEN_IN_DESKTOP == "when_done" else "no"
    return "when_done" if open_in_desktop else "no"


def _send_prompt(session: str, prompt: str, permission_mode: Optional[str], model: Optional[str],
                 when_open: Optional[str], request_id: Optional[str], allow_repeat: bool, name: Optional[str] = None,
                 open_in_desktop: Optional[bool] = None, effort: Optional[str] = None) -> dict:
    model = _model_arg(model)
    jobs.normalize_effort(effort)   # an unknown level is refused before anything else happens
    own = jobs.known_session((session or "").strip())
    s: Optional[Session] = None
    if own is not None:
        try:
            s = _resolve(own["result_session_id"] or own["session_id"])
        except ValueError:
            s = None
        if s is None:   # started here and not written yet: queue behind its first job
            project = str(_check_allowed(Path(own["project"])))
            st, dup = jobs.submit("send_prompt", own["session_id"], own["session_name"], project, prompt,
                                  permission_mode, model,
                                  {"when_open": when_open, "chain_ids": [own["session_id"]],
                                   "name": _clip(name, 120) if name and name.strip() else
                                   _fork_name(own["session_name"], prompt),
                                   "open_in_desktop": _desktop_opt(open_in_desktop)}, request_id, allow_repeat,
                                  effort=effort, session_model=own["model"])
            return _job_reply(st, dup)
    s = _head(s or _pick_session(session))
    if s.session_type != "claude_code" or s.path is None:
        raise _not_writable(s)
    info = _describe(s)
    ids = list(dict.fromkeys([x.session_id for x in _chain(s)] + list(s.aliases)))
    _session_allowed(s, ids)
    if not s.project:
        raise RuntimeError("That session has no project folder recorded, so Claude can't resume it.")
    project = str(_check_allowed(Path(s.project)))
    opts = {"when_open": when_open, "chain_ids": ids, "transcript": str(s.path), "head_created": s.created,
            # used only if the job runs in a copy: the copy's name, and adding it to Claude Desktop afterwards
            "name": _clip(name, 120) if name and name.strip() else _fork_name(info.get("title"), prompt),
            "open_in_desktop": _desktop_opt(open_in_desktop)}
    st, dup = jobs.submit("send_prompt", s.session_id, info.get("title"), project, prompt, permission_mode,
                          model, opts, request_id, allow_repeat, effort=effort,
                          session_model=_model_or_none(info.get("model")))
    return _job_reply(st, dup)


def _project_dir(project: str) -> Path:
    text = (project or "").strip()
    if not text:
        raise ValueError("Say which project folder.")
    p = Path(text).expanduser()
    if p.is_absolute():
        return _check_allowed(p)
    for root in [*ALLOWED_ROOTS, *(Path(g["folder"]) for g in jobs.grants())]:
        if root.name.casefold() == text.casefold() and root.is_dir():
            return _check_allowed(root)
        if (root / text).is_dir():
            return _check_allowed(root / text)
    known = sorted({s.project for s in _code_sessions(filled=True)
                    if s.project and Path(s.project).name.casefold() == text.casefold()})
    if len(known) == 1:
        return _check_allowed(Path(known[0]))
    if known:
        raise LookupError(f"Several project folders are called {text}: {', '.join(known)}. Give the full path.")
    raise LookupError(f"No project folder called {text!r} is known. Give its full path.")


def _start_session(project: str, prompt: str, name: Optional[str], permission_mode: Optional[str],
                   model: Optional[str], request_id: Optional[str], allow_repeat: bool,
                   open_in_desktop: Optional[bool] = None, effort: Optional[str] = None) -> dict:
    model = _model_arg(model)
    jobs.normalize_effort(effort)
    folder = _project_dir(project)
    name = _clip(name, 120) if name and name.strip() else None
    opts = {"open_in_desktop": _desktop_opt(open_in_desktop), **({"name": name} if name else {})}
    st, dup = jobs.submit("start_session", str(uuid.uuid4()), name or _clip(prompt, 60), str(folder), prompt,
                          permission_mode, model, opts, request_id, allow_repeat, effort=effort)
    return _job_reply(st, dup)


def _open_in_desktop(session: str, name: Optional[str]) -> dict:
    name = _clip(name, 120) if name and name.strip() else None
    made = jobs.made_session((session or "").strip())
    if made is not None:
        # a copy or a new session a job made: it may not be in the session index yet
        _check_allowed(Path(made["project"]))
        return jobs.open_in_desktop(made["result_session_id"], name)
    s = _head(_pick_session(session))
    if s.session_type != "claude_code" or s.path is None:
        raise RuntimeError("Only Claude Code sessions can be opened in Claude Desktop this way.")
    _session_allowed(s, list(dict.fromkeys([x.session_id for x in _chain(s)] + list(s.aliases))))
    if s.project:
        _check_allowed(Path(s.project))
    desktop_id = next((a for a in s.aliases if a.startswith("local_")), None)
    return jobs.open_in_desktop(s.session_id, name, desktop_id)


def _release_session(session: str) -> dict:
    made = jobs.made_session((session or "").strip())
    if made is not None:
        # a copy or a new session a job made: it may not be in the session index yet
        _check_allowed(Path(made["project"]))
        sid = made["result_session_id"]
        return jobs.release_session(sid, [sid, f"local_{sid}"])
    s = _head(_pick_session(session))
    if s.session_type != "claude_code" or s.path is None:
        raise RuntimeError("Only Claude Code sessions can be released; Cowork sessions are read-only here.")
    ids = list(dict.fromkeys([x.session_id for x in _chain(s)] + list(s.aliases)))   # as send_prompt waits on
    _session_allowed(s, ids)
    if not s.project:
        raise RuntimeError("That session has no project folder recorded, so the server can't check it's allowed.")
    _check_allowed(Path(s.project))
    return jobs.release_session(s.session_id, ids)


def _defaults_summary() -> dict:
    d = jobs.read_defaults()
    strip = ("updated_at", "updated_via")
    out: dict[str, Any] = {
        "all_projects": {k: v for k, v in d["all_projects"].items() if k not in strip},
        "projects": [{k: v for k, v in e.items() if k not in strip} for e in d["projects"]],
    }
    bypass = [g["folder"] for g in jobs.grants() if g.get("default_permission_mode") == "bypassPermissions"
              and not (g.get("expires_at") and g["expires_at"] <= time.time())]
    if bypass:
        out["bypass_by_default_in"] = bypass
    out["how"] = ("Set with set_defaults (or jobs.py defaults on this Mac). A call's own value wins; a resumed "
                  "session keeps its own model. Without any default: Manual mode and Claude Code's own model "
                  "and effort.")
    return out


def _set_defaults(project: Optional[str], permission_mode: Optional[str], model: Optional[str],
                  effort: Optional[str], clear: Optional[list[str]], when_open: Optional[str] = None) -> dict:
    folder = str(_project_dir(project)) if project and project.strip() else None
    values = {"permission_mode": permission_mode, "model": model, "effort": effort, "when_open": when_open}
    return jobs.set_defaults(folder, {k: v for k, v in values.items() if v is not None}, list(clear or []), "mcp")


def _remote_control_info() -> dict:
    if not ALLOW_WRITE:
        return {"enabled": False, "detail": "Read-only. Set CSM_ALLOW_WRITE=1 to let ChatGPT send prompts."}
    auth = jobs.cli_auth()
    info = {
        "enabled": True,
        "claude_command": jobs.claude_bin(),
        "claude_version": jobs.claude_version(),
        "command_line_signed_in": auth.get("logged_in"),
        "allowed_project_folders": [str(r) for r in ALLOWED_ROOTS],
        "approved_folders": [{"folder": g["folder"], "since": g.get("granted_at"),
                              "bypass_permissions_allowed": bool(g.get("bypass_permissions"))} for g in jobs.grants()],
        "bypass_permissions": "only in approved folders that allow it (jobs.py grant <folder> --bypass-permissions)",
        "open_copies_in_claude_desktop": jobs.OPEN_IN_DESKTOP == "when_done",
        "allowed_sessions": ALLOWED_SESSIONS or "any session inside the allowed folders",
        "permission_modes": jobs.ALLOWED_MODES,
        "default_permission_mode": jobs.read_defaults()["all_projects"].get("permission_mode") or jobs.DEFAULT_MODE,
        "defaults": _defaults_summary(),
        "permission_mode_aliases": jobs.MODE_ALIASES,
        "effort_levels": list(jobs.EFFORT_LEVELS),
        "model_aliases": list(MODEL_ALIASES),
        "max_jobs_at_once": jobs.MAX_CONCURRENT,
        "remote_approvals": jobs.REMOTE_APPROVALS,
        "notifications": {"slack": bool(jobs.SLACK_URL), "webhook": bool(jobs.WEBHOOK_URL),
                          "events": sorted(jobs.NOTIFY_EVENTS)},
        "cowork": "read-only (see docs/HOW_IT_WORKS.md)",
    }
    if auth.get("logged_in") is False:
        info["action_needed"] = ("The Claude command line isn't signed in, so jobs will fail. Run `claude auth login` "
                                 "(or `claude setup-token`) in Terminal once.")
    return info


if ALLOW_WRITE:

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False))
    async def send_prompt(prompt: str, session: Optional[str] = None,
                          delivery_mode: Literal["queue", "send_now", "interrupt"] = "queue",
                          job_id: Optional[str] = None, permission_mode: Optional[PermissionMode] = None,
                          model: Optional[str] = None, when_open: Optional[WhenOpen] = None,
                          request_id: Optional[str] = None, allow_repeat: bool = False,
                          name: Optional[str] = None, open_in_desktop: Optional[bool] = None,
                          effort: Optional[Effort] = None) -> dict:
        """Send a prompt to an existing Claude Code session. Returns at once with a job_id.

        delivery_mode says what happens if Claude is already working in the session:
          - queue (default): a new job that runs after the current one finishes.
          - send_now: the message goes into the job that is running, without stopping it. Claude
            reads it after the tool call it is running finishes and takes it into account in the
            same task (like Send Now in Claude Desktop). Same session, history and permission mode;
            no copy, no restart. If Claude finishes before that point, the message becomes the
            next turn of the same run.
          - interrupt: Claude's current step is stopped (work already done stays; nothing is
            undone; pending approval requests are withdrawn), then Claude gets the message, in
            the same session with its history.
        send_now and interrupt only reach jobs run by this server (target the job_id, or a
        session with a job running). They never fall back to another mode: if the message can't
        go in, it is rejected with the reason (state rejected, detail). They can't reach a
        session open in Claude Desktop or a terminal. They return a message_id: follow it with
        get_message_status (states: accepted, sent, interrupting, interrupted, delivered,
        acknowledged, rejected); 'delivered' means Claude Code put it in Claude's conversation.

        Claude resumes the session in its project folder with its full history and works in the
        background on the user's Mac; it keeps going if this chat disconnects. Follow it with
        get_job_status / get_job_progress, and read the answer with get_job_result.

        Prompts to a session run one after another: if it is busy with another job, this one is
        queued. While a Claude process holds the session (Claude Desktop or a terminal), even an
        idle one, it can't be written to safely: that process wouldn't see the new turn and its
        next turn would split the conversation. The job then waits (status queued) and starts by
        itself once the session is released; Claude Desktop releases idle sessions on its own,
        except sessions with Remote Control on. The reply's session_state says which case applies
        (state, blocking_process, executing, desktop_releases_it, expected_start, safe_handoff,
        required_action); tell the user the required_action when there is one. When Desktop holds
        it idle (state open_idle), release_session frees it now if the user wants. when_open='fork'
        works in a copy of the session instead (the original is untouched); use it only when the
        user asks for a copy.

        A copy gets its own name (name, or by default the original's name plus what the prompt is
        about, such as "Checkout review — PR 123"). When the job ends the copy is added
        to Claude Desktop under that name and shown there, so the user can read everything Claude
        did and carry on typing in it; claude_desktop in the job status says how that went.
        Claude Desktop can't show a session while another process works in it, so during the job
        follow it with get_job_progress (or watch_on_this_mac in Terminal).

        To be told when the job starts, needs approval, finishes, fails, is cancelled or is
        interrupted without checking repeatedly, subscribe to this server's job.* events (MCP
        Events) with the job_id as filter, where the chat supports events (Work chats, dots).

        Claude asks before risky actions (running commands, editing files) according to the
        user's Claude Code permission settings. Those requests appear as pending_approvals with
        status waiting_for_approval; ask the user, then call respond_to_approval.

        bypassPermissions (Claude never asks) works only in project folders the user approved for
        it on their Mac; use it only when the user asks for it. Every use is in the audit log.

        Cowork sessions are read-only.

        Args:
            prompt: what Claude should do.
            session: session id, or its display name as shown in Claude Desktop (partial and
                case-insensitive is fine if it identifies one session). Or a job_id.
            delivery_mode: queue (default), send_now or interrupt; see above.
            job_id: the running job to send to (instead of session), for send_now / interrupt, or
                for queue: run after that job in the same session.
            permission_mode: the same modes as Claude Code's mode picker. default, also called
                manual (asks before edits and most commands), auto (Claude Code's classifier runs
                what it judges lower-risk and blocks the rest; rarely asks), acceptEdits (file edits
                allowed, commands still ask), plan (explores and presents a plan, no changes),
                dontAsk (never asks; anything not pre-approved is refused), or bypassPermissions
                (never asks; only in folders approved for it). Leave it out to use the defaults
                (set_defaults): the project's, then the one for all projects, then Manual.
            model: optional; an alias (opus, fable, sonnet, haiku), a full id such as
                claude-opus-5-5, or a name as the apps show it ("Opus 5.5"). By default the
                session's own model (then the defaults). An unknown model is refused.
            effort: optional reasoning effort, as in Claude Code's effort menu: low, medium, high,
                xhigh (shown as Extra in the apps; extra is accepted) or max (uses limits much
                faster). By default the project's or all projects' default, else Claude Code's own
                setting. get_job_status's settings_from says where each setting came from.
            when_open: what to do when the session is open elsewhere. 'wait' (run in the session
                itself once it is free), 'fork' (run in a copy now), or 'release': when Claude Desktop
                holds it idle, free it automatically (as release_session does) and run in the
                session itself. release never stops a turn in progress, a pending permission prompt
                or question, a terminal's or another program's session, a chat with Remote Control
                on, or the chat selected in Desktop that was used in the last 5 minutes; then it
                waits as 'wait' does and tries again. Default: the project's or all projects'
                default (set_defaults), else 'wait'.
            name: name for the copy, if the job runs in one.
            open_in_desktop: add the copy to Claude Desktop when the job ends (default: true).
            request_id: optional key of your own; sending the same key again returns the same job.
            allow_repeat: identical prompts to the same session within 10 minutes are treated as
                retries and return the first job; set true to really run it again.
        """
        if delivery_mode in ("send_now", "interrupt"):
            return await anyio.to_thread.run_sync(_steer, session, job_id, prompt, delivery_mode, permission_mode,
                                                  {"model": model, "effort": effort, "name": name,
                                                   "open_in_desktop": open_in_desktop,
                                                   "when_open": when_open if when_open not in (None, "wait") else None},
                                                  request_id, allow_repeat)
        target = session
        if job_id or (session or "").strip().startswith("job_"):
            row = jobs.job_row((job_id or session or "").strip())
            target = row["result_session_id"] or row["session_id"]
        if not (target or "").strip():
            raise ValueError("Say which session (or job_id).")
        out = await anyio.to_thread.run_sync(_send_prompt, target, prompt, permission_mode, model, when_open,
                                             request_id, allow_repeat, name, open_in_desktop, effort)
        first = next((m for m in out.get("messages") or [] if m.get("delivery_mode") in ("queue", "start")), None)
        if first:
            out["message_id"], out["delivery_mode"] = first["message_id"], "queue"
        return out

    @mcp.tool(annotations=READ_ONLY)
    async def get_message_status(message_id: str) -> dict:
        """Whether a message sent with send_prompt has reached Claude.

        state: accepted (stored here), queued (a job's prompt, job not started), sent (written
        into the running Claude Code process), interrupting / interrupted (an interrupt is
        stopping Claude first), delivered (in Claude's conversation; Claude reads it before its
        next step), acknowledged (Claude has responded since; claude_replied is the start of
        that response), rejected (not delivered; detail says why). delivered_how says when it
        went in. Whether Claude followed it shows in its reply and the job's progress.
        """
        return await anyio.to_thread.run_sync(jobs.message_status, message_id)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False))
    async def start_session(project: str, prompt: str, name: Optional[str] = None,
                            permission_mode: Optional[PermissionMode] = None, model: Optional[str] = None,
                            request_id: Optional[str] = None, allow_repeat: bool = False,
                            open_in_desktop: Optional[bool] = None, effort: Optional[Effort] = None) -> dict:
        """Start a new Claude Code session in a project folder. Returns at once with a job_id.

        The new session's id is returned immediately (session_id); later prompts can be sent to
        it with send_prompt, by id or name, even while this first job is still running (they
        queue). Follow the job with get_job_status / get_job_progress / get_job_result. When the
        job ends the session is added to Claude Desktop under its name (unless open_in_desktop is
        false).

        Args:
            project: absolute path of the project folder, or the folder's name if it is unique
                (for example 'my-app'). Must be inside the allowed or approved folders.
            prompt: the first instruction.
            name: optional display name for the session.
            permission_mode: as in send_prompt: default/manual, auto, acceptEdits, plan, dontAsk, or
                bypassPermissions (only in folders approved for it).
            model: optional, as in send_prompt (opus, fable, sonnet, haiku, or a full model id).
                By default the project's or all projects' default (set_defaults), else Claude
                Code's own setting.
            effort: optional, as in send_prompt: low, medium, high, xhigh (Extra) or max. Defaults
                as for model.
            request_id: optional key of your own; sending the same key again returns the same job.
            allow_repeat: as in send_prompt.
            open_in_desktop: add the session to Claude Desktop when the job ends (default: true).
        """
        return await anyio.to_thread.run_sync(_start_session, project, prompt, name, permission_mode, model,
                                              request_id, allow_repeat, open_in_desktop, effort)

    @mcp.tool(annotations=WRITES)
    async def set_defaults(project: Optional[str] = None, permission_mode: Optional[PermissionMode] = None,
                           model: Optional[str] = None, effort: Optional[Effort] = None,
                           when_open: Optional[WhenOpen] = None,
                           clear: Optional[list[Literal["permission_mode", "model", "effort", "when_open"]]] = None
                           ) -> dict:
        """Set, once, the permission mode, model and effort that start_session and send_prompt use
        when a call doesn't give them, and send_prompt's when_open, for all projects or for one
        project folder.

        For each setting a job uses, in order: the call's own value; for send_prompt's model, the
        session's own model; the closest project folder's default; the default for all projects;
        then Manual mode and Claude Code's own model and effort. A call can always pass another
        value, including a safer mode. get_job_status's settings_from says where each came from.

        bypassPermissions can't be set here. Only the user can make it a folder's default, on the
        Mac, for a folder already approved for it (jobs.py grant <folder> --bypass-permissions
        --default-bypass). If a default would be bypassPermissions where it isn't allowed, the job
        runs in Manual mode. Every change is in the audit log.

        Call it with no settings (and optionally a project) to see the defaults without changing
        them.

        Args:
            project: an allowed project folder (absolute path or folder name); the default applies
                to it and its subfolders. Omit for the defaults for all projects.
            permission_mode: default/manual, auto, acceptEdits, plan or dontAsk.
            model: as in start_session (opus, fable, sonnet, haiku, a full id, or "Opus 5.5");
                "default" removes it.
            effort: low, medium, high, xhigh (Extra) or max.
            when_open: send_prompt's choice when the session is open elsewhere: wait, fork, or release
                (free an idle Claude Desktop chat automatically, with release_session's checks).
            clear: settings to remove from this scope's defaults: permission_mode, model, effort, when_open.
        """
        return await anyio.to_thread.run_sync(_set_defaults, project, permission_mode, model, effort, clear,
                                              when_open)

    @mcp.tool(annotations=WRITES)
    async def open_in_desktop(session: str, name: Optional[str] = None) -> dict:
        """Add a Claude Code session to Claude Desktop and show it there, so the user can read it
        and carry on in it. For sessions started or copied by a job this happens by itself when
        the job ends; use this for one that wasn't, or to rename it first.

        Refused while a job or any other Claude process is using the session: Claude Desktop
        won't take over a session in use, and two processes writing it would split it. Desktop
        switches its window to the session.

        Args:
            session: session id or display name.
            name: optional new display name (written the way Claude Code's /rename does).
        """
        return await anyio.to_thread.run_sync(_open_in_desktop, session, name)

    @mcp.tool(annotations=WRITES)
    async def release_session(session: str) -> dict:
        """Free a session that Claude Desktop has open but idle, so jobs waiting for it start now.

        A job waits while Claude Desktop holds its session (session_state open_idle). Desktop
        stops idle sessions by itself after 15 to 30 minutes, and never while Remote Control is
        on. This stops Desktop's idle Claude process for the session now, cleanly, as Desktop's
        own idle stop does: the conversation and the chat in Desktop's list are kept, and Desktop
        reloads it from disk when it's opened. A Remote Control link on it ends.

        Refused unless Claude Code reports the process idle with its last turn finished: never
        while Claude is working, or waiting for the user (a permission prompt or a question).
        Only Claude Desktop's processes, never a terminal's; only in allowed project folders.
        Every request is in the audit log. Don't open the session in Desktop while a job runs in it.

        Args:
            session: session id or display name (or a job's copy or new session).
        """
        return await anyio.to_thread.run_sync(_release_session, session)

    @mcp.tool(annotations=READ_ONLY)
    async def get_job_status(job_id: str) -> dict:
        """Status of a job: queued, running, waiting_for_approval, completed, failed, cancelled or interrupted.

        Includes the session, timestamps, elapsed time, the latest progress line, errors, any
        pending approval requests, and why a queued job is waiting. For a queued job,
        session_state is checked live: state (closed, open_idle, active, waiting_for_input,
        possibly_open, remote_job), the process holding the session, whether Claude is working in
        it, whether Claude Desktop will release it by itself and when, and any required_action
        for the user.
        """
        return await anyio.to_thread.run_sync(jobs.status, job_id)

    @mcp.tool(annotations=READ_ONLY)
    async def get_job_progress(job_id: str, since: int = 0, limit: int = 50) -> dict:
        """What Claude has done so far in a job: its messages, tool calls and their results, in order.

        Pass the next_since value from the previous call as since to get only what is new.
        """
        return await anyio.to_thread.run_sync(jobs.progress, job_id, since, limit)

    @mcp.tool(annotations=READ_ONLY)
    async def get_job_result(job_id: str, max_chars: int = 20000) -> dict:
        """Claude's final response for a job, with files changed, cost and errors.

        While the job is still running this returns what Claude has said so far.
        """
        return await anyio.to_thread.run_sync(jobs.result, job_id, max_chars)

    @mcp.tool(annotations=READ_ONLY)
    async def list_jobs(status: Optional[JobFilter] = None, session: Optional[str] = None,
                        limit: int = 20) -> list[dict]:
        """Jobs sent from here, newest first. Jobs are kept across server restarts.

        Args:
            status: 'active' (queued, running or waiting), 'finished', or one exact status.
            session: only jobs for this session id or name (partial name is fine).
            limit: how many to return (max 200).
        """
        return await anyio.to_thread.run_sync(jobs.list_jobs, status, session, limit)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False, openWorldHint=False))
    async def cancel_job(job_id: str) -> dict:
        """Cancel a queued job, or stop a running one. Changes Claude already made are not undone."""
        return await anyio.to_thread.run_sync(jobs.cancel, job_id)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False))
    async def respond_to_approval(approval_id: str, decision: Literal["allow", "deny"],
                                  note: Optional[str] = None) -> dict:
        """Answer Claude's request for permission in a job (see pending_approvals in get_job_status).

        Only call this after showing the user exactly what Claude wants to do and getting their
        explicit answer. 'allow' permits this one action only; it never changes the permission
        rules. 'deny' refuses it, and Claude carries on without it; note is passed to Claude.
        Unanswered requests are denied automatically after the server's approval timeout.
        """
        return await anyio.to_thread.run_sync(jobs.respond, approval_id, decision, note)

    @mcp.tool(annotations=READ_ONLY)
    async def project_permissions(project: Optional[str] = None) -> dict:
        """What remote jobs may do in a project folder, and why.

        For one folder: whether jobs may run there and what allows it (CSM_ALLOWED_ROOTS or an
        approval made on the Mac with jobs.py grant, and when that ends), the permission modes
        accepted there (bypassPermissions only where approved for it), the default permission mode,
        model and effort there and where each comes from (set_defaults), whether approvals are
        answered remotely, the files no job may read or edit with Claude's file
        tools, and the Claude Code permission rules (allow / ask / deny) in the user's and the
        project's settings files. Without project: every allowed or approved folder.

        Args:
            project: absolute path or a folder name; omit for all folders.
        """
        return await anyio.to_thread.run_sync(_project_permissions, project)

    @mcp.tool(annotations=READ_ONLY)
    async def server_status() -> dict:
        """This MCP server itself: the release it runs, when it started, earlier releases, files
        changed since the last deploy, the last deploy or rollback and how it went step by step,
        and the event subscriptions (MCP Events) with their delivery counts."""
        return await anyio.to_thread.run_sync(_server_status)

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False))
    async def deploy_server(note: Optional[str] = None, run_tests: bool = True) -> dict:
        """Deploy the server's current code (its project folder) as a new release. Returns at once.

        In the background: the code must compile and pass the test suite (about 5 minutes), and a
        trial server started from it must answer; only then the live server restarts into it, in
        place. Running Claude jobs keep going. If the new release doesn't come up healthy, the
        previous one is restored. This chat's connection may drop for a few seconds during the
        restart; call server_status afterwards to see the outcome (last_deploy). Use only when
        the user asks to deploy, typically after Claude changed the server's code.

        Args:
            note: what this release changes, kept with it.
            run_tests: false skips the test suite (not recommended).
        """
        args = (["--note", _clip(note, 300)] if note else []) + ([] if run_tests else ["--skip-tests"])
        out = await anyio.to_thread.run_sync(_spawn_deploy, "release", args)
        out["note"] = ("Deploying in the background: tests take about 5 minutes, then the server restarts. "
                       "Call server_status to follow it (last_deploy.steps).")
        return out

    @mcp.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=True, openWorldHint=False))
    async def rollback_server(release: Optional[str] = None) -> dict:
        """Go back to the previously deployed release of this server (or a given one), restarting
        it in place. Running Claude jobs keep going. Use when the user asks, for example after a
        deploy made something worse. Returns at once; server_status shows the outcome.

        Args:
            release: a release id from server_status (recent_releases); omit for the previous one.
        """
        out = await anyio.to_thread.run_sync(_spawn_deploy, "rollback", [release] if release else [])
        out["note"] = "Rolling back in the background. Call server_status in about a minute."
        return out


def _steer(session: Optional[str], job_id: Optional[str], prompt: str, mode: str, permission_mode: Optional[str],
           extras: dict, request_id: Optional[str], allow_repeat: bool) -> dict:
    used = [k for k, v in extras.items() if v not in (None, "")]
    if used:
        raise ValueError(f"{', '.join(used)} can't be used with delivery_mode={mode}: the message goes into the "
                         f"running job as it is (same session, model and permission mode, no copy).")
    target = (job_id or "").strip() or ((session or "").strip() if (session or "").strip().startswith("job_") else "")
    if target:
        row = jobs.job_row(target)
        _check_allowed(Path(row["project"]))
        if ALLOWED_SESSIONS and not any(e in (row["session_id"], row["result_session_id"]) or
                                        e.casefold() == (row["session_name"] or "").casefold() for e in ALLOWED_SESSIONS):
            raise PermissionError("That job's session isn't in CSM_ALLOWED_SESSIONS, so messages can't be sent to it.")
        return jobs.steer(prompt, mode, job_id=row["job_id"], permission_mode=permission_mode,
                          client_key=request_id, allow_repeat=allow_repeat)
    if not (session or "").strip():
        raise ValueError("Say which session or job_id.")
    own = jobs.known_session(session.strip())
    if own is not None:
        _check_allowed(Path(own["project"]))
        ids = [own["session_id"]] + ([own["result_session_id"]] if own["result_session_id"] else [])
    else:
        s = _head(_pick_session(session))
        if s.session_type != "claude_code" or s.path is None:
            raise _not_writable(s)
        ids = list(dict.fromkeys([x.session_id for x in _chain(s)] + list(s.aliases)))
        _session_allowed(s, ids)
        if s.project:
            _check_allowed(Path(s.project))
    return jobs.steer(prompt, mode, session_ids=ids, permission_mode=permission_mode, client_key=request_id,
                      allow_repeat=allow_repeat)


def _project_permissions(project: Optional[str]) -> dict:
    import glob
    if project and project.strip():
        p = Path(project.strip()).expanduser()
        if not p.is_absolute():
            roots = [*ALLOWED_ROOTS, *(Path(g["folder"]) for g in jobs.grants())]
            hits = set()
            for r in roots:
                if r.name == p.name and r.is_dir():
                    hits.add(r.resolve())
                for c in list(r.glob(f"*/{glob.escape(p.name)}"))[:20]:
                    if c.is_dir():
                        hits.add(c.resolve())
            if len(hits) != 1:
                raise LookupError(f"Give the absolute path: {len(hits)} folders named {p.name!r} were found.")
            p = hits.pop()
        return jobs.project_permissions(str(p), ALLOWED_ROOTS, jobs.ALLOWED_MODES)
    folders = [str(r) for r in ALLOWED_ROOTS] + [g["folder"] for g in jobs.grants()]
    out = []
    for f in dict.fromkeys(folders):
        d = jobs.project_permissions(f, ALLOWED_ROOTS, jobs.ALLOWED_MODES)
        out.append({k: d[k] for k in ("project", "access", "permission_modes_accepted", "bypass_permissions",
                                      "is_this_servers_folder")})
    return {"folders": out, "defaults": _defaults_summary(),
            "default_permission_mode": jobs.read_defaults()["all_projects"].get("permission_mode") or jobs.DEFAULT_MODE,
            "allowed_sessions": ALLOWED_SESSIONS or "any session inside these folders",
            "detail": "Call project_permissions with a project for its Claude Code rules and protected files."}


def _server_status() -> dict:
    import deploy
    d = deploy.status()
    d["this_process"] = {"pid": os.getpid(), "release": RELEASE or "working copy (not a deployed release)",
                         "code_dir": str(CODE_DIR)}
    d["events"] = events.summary()
    return d


def _spawn_deploy(action: str, args: list[str]) -> dict:
    import deploy
    rec = deploy.last_record()
    if rec and rec.get("state") == "running":
        try:
            os.kill(int(rec.get("pid") or 0), 0)
            raise RuntimeError(f"{rec['id']} ({rec['action']}) is still running. Wait for it, then try again.")
        except (ProcessLookupError, ValueError):
            pass
    return deploy.spawn(action, args)


_stopping = threading.Event()


def _job_scheduler() -> None:
    """Start queued jobs and notice runners that died, every few seconds."""
    while not _stopping.is_set():
        try:
            jobs.reconcile()
            jobs.dispatch()
            jobs.desktop_handoffs()
            jobs.close_stale_messages()
        except Exception as e:  # noqa: BLE001
            print(f"longleash: job scheduler: {type(e).__name__}: {e}", file=sys.stderr)
        _stopping.wait(3)


# ------------------------------------------------------------------ auth ---


REQUEST_LOG = jobs.DATA_DIR / "mcp-requests.log"


def _log_request(msg: Any) -> None:
    """One line per MCP request: the method and, for a few, what it was about. Never parameters or keys."""
    if not isinstance(msg, dict) or not isinstance(msg.get("method"), str):
        return
    m, params = msg["method"], msg.get("params") if isinstance(msg.get("params"), dict) else {}
    about = ""
    if m == "initialize":
        ci = params.get("clientInfo") or {}
        about = f"protocol {params.get('protocolVersion')}, client {ci.get('name')} {ci.get('version')}"
    elif m == "tools/call":
        about = str(params.get("name"))
    elif m.startswith("events/"):
        about = f"{params.get('name')} {json.dumps(params.get('arguments') or {}, sort_keys=True)[:200]}"
    try:
        if REQUEST_LOG.exists() and REQUEST_LOG.stat().st_size > 512_000:
            REQUEST_LOG.replace(REQUEST_LOG.with_suffix(".log.1"))
        fd = os.open(REQUEST_LOG, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')}  {m}  {about}\n")
    except OSError:
        pass


class TokenGate:
    """Rejects HTTP requests without the token, sent as a Bearer header or ?key=.

    Also answers the MCP Events methods (events/list, events/subscribe, events/unsubscribe),
    which the MCP SDK doesn't know, on the same authenticated endpoint as the tools."""

    def __init__(self, app: Any, token: str):
        self.app = app
        self.token = token
        self.principal = events.principal_for(token)

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = dict(scope.get("headers") or [])
            auth = headers.get(b"authorization", b"").decode()
            supplied = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
            if not supplied:
                supplied = (parse_qs(scope.get("query_string", b"").decode()).get("key") or [""])[0]
            if not secrets.compare_digest(supplied, self.token):
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"text/plain")]})
                await send({"type": "http.response.body", "body": b"unauthorized"})
                return
            if scope.get("method") == "POST":
                chunks, more = [], True
                while more:
                    message = await receive()
                    if message["type"] != "http.request":
                        return
                    chunks.append(message.get("body", b""))
                    more = message.get("more_body", False)
                body = b"".join(chunks)
                try:
                    msg = json.loads(body) if body[:1] == b"{" else None
                except ValueError:
                    msg = None
                _log_request(msg)
                if isinstance(msg, dict) and str(msg.get("method", "")).startswith("events/") and ALLOW_WRITE \
                        and events.ENABLED:
                    reply = await anyio.to_thread.run_sync(events.handle_jsonrpc, body, self.principal)
                    out = b"" if reply is None else json.dumps(reply).encode()
                    await send({"type": "http.response.start", "status": 202 if reply is None else 200,
                                "headers": [(b"content-type", b"application/json")]})
                    await send({"type": "http.response.body", "body": out})
                    return
                sent = False

                async def replay() -> dict:
                    nonlocal sent
                    if not sent:
                        sent = True
                        return {"type": "http.request", "body": body, "more_body": False}
                    return await receive()

                await self.app(scope, replay, send)
                return
        await self.app(scope, receive, send)


# ------------------------------------------------------------------ main ---


def _warm_up() -> None:
    """Index names in the background so the first search doesn't have to."""
    t = time.time()
    try:
        _list_sessions(30, None, "all")
        print(f"longleash: indexed sessions in {time.time() - t:.1f}s", file=sys.stderr)
    except Exception as e:
        print(f"longleash: indexing failed: {e}", file=sys.stderr)


def main() -> None:
    jobs.raise_file_limit()
    mode = "read + write" if ALLOW_WRITE else "read-only"
    sources = f"{PROJECTS_DIR}" + (f" + Cowork in {DESKTOP_DIR}" if COWORK_ENABLED else "")
    threading.Thread(target=_warm_up, daemon=True).start()
    if ALLOW_WRITE:
        jobs.AUTO_RELEASE_HERE = True   # when_open=release: this process, not the job runners, frees sessions
        threading.Thread(target=_job_scheduler, daemon=True, name="job-scheduler").start()
    if "--stdio" in sys.argv:
        print(f"longleash: stdio, {mode}, reading {sources}", file=sys.stderr)
        mcp.run()
        return
    if len(TOKEN) < 24:
        print("Set CSM_TOKEN to a long random secret first, for example:\n"
              f"  export CSM_TOKEN={secrets.token_urlsafe(32)}", file=sys.stderr)
        sys.exit(1)
    import uvicorn

    workers = []
    if ALLOW_WRITE and events.ENABLED:
        t = threading.Thread(target=events.run_forever, daemon=True)
        t.start()
        workers.append(t)
    release = RELEASE or "working copy"
    print(f"longleash: http://{HOST}:{PORT}/mcp, {mode}, release {release}, reading {sources}", file=sys.stderr)
    server = uvicorn.Server(uvicorn.Config(TokenGate(mcp.streamable_http_app(), TOKEN), host=HOST, port=PORT,
                                           log_level="warning", timeout_graceful_shutdown=10))
    restart = threading.Event()

    def on_hup(_signum: int, _frame: Any) -> None:
        # deploy.py asks for a restart this way: finish open requests, then become the deployed release
        restart.set()
        server.should_exit = True

    signal.signal(signal.SIGHUP, on_hup)
    _write_pid_file(release)
    server.run()
    if not restart.is_set():
        return
    _stopping.set()
    events.stop()
    for t in [*workers, *(t for t in threading.enumerate() if t.name == "job-scheduler")]:
        t.join(timeout=10)
    jobs.close_all()
    launcher = HERE / "launch.py"
    print(f"longleash: restarting ({'deployed release' if launcher.exists() else 'same code'})...",
          file=sys.stderr, flush=True)
    sys.stdout.flush()
    os.execve(sys.executable, [sys.executable, str(launcher if launcher.exists() else CODE_DIR / "server.py")],
              env_for_restart())


def _write_pid_file(release: str) -> None:
    """data/server.json: which process serves which release, for deploy.py and server_status."""
    try:
        jobs.DATA_DIR.mkdir(parents=True, exist_ok=True)
        tmp = jobs.DATA_DIR / "server.json.tmp"
        tmp.write_text(json.dumps({"pid": os.getpid(), "port": PORT, "release": release, "code_dir": str(CODE_DIR),
                                   "started_at": time.time()}))
        os.replace(tmp, jobs.DATA_DIR / "server.json")
    except OSError:
        pass


if __name__ == "__main__":
    main()
