"""MCP Events for job updates, the way ChatGPT supports them (webhook delivery).

ChatGPT subscribes through this server's MCP endpoint (events/subscribe) and gives a callback URL
and a signing secret. The server proves the callback with a signed challenge, then POSTs each
matching job event there, signed per Standard Webhooks. Events come from the job store's own
progress log, so they cover every job whatever process runs it, and they wait in a durable
outbox while the server is down. Reference: https://developers.openai.com/plugins/build/mcp-events
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import http.client
import ipaddress
import json
import os
import re
import secrets
import socket
import ssl
import sqlite3
import threading
import time
from typing import Any, Optional
from urllib.parse import urlsplit

import jobs
from common import clip, iso, redact, tls_context

ENABLED = os.environ.get("CSM_EVENTS", "1") != "0"
DEFAULT_TTL = 24 * 3600          # granted when ChatGPT doesn't ask for a lifetime
MAX_TTL = 7 * 24 * 3600          # longest lifetime granted; "no expiry" requests get this too
MIN_TTL = 300                    # shortest, so refreshes can't come in a storm
VERIFY_FOR = 24 * 3600           # a verified callback isn't challenged again for this long
TIMEOUT = 10                     # seconds per callback request
# seconds between delivery attempts; after the last one the event is abandoned
BACKOFF = tuple(float(x) for x in os.environ.get("CSM_EVENTS_BACKOFF", "10,30,60,180,300,600").split(","))
MAX_BODY = 262_144
# Only for the test suite, which receives events on this Mac over plain http.
ALLOW_PRIVATE = os.environ.get("CSM_EVENTS_ALLOW_PRIVATE_CALLBACKS", "0") == "1"

# JSON-RPC error codes of the MCP Events draft revision ChatGPT implements
INVALID_PARAMS, NOT_FOUND, FORBIDDEN, UNSUPPORTED, CALLBACK_ERROR = -32602, -32011, -32012, -32014, -32015

_FILTERS = {
    "type": "object",
    "properties": {
        "job_id": {"type": "string", "description": "Only this job (the job_id returned by send_prompt or start_session)."},
        "session_id": {"type": "string",
                       "description": "Only jobs in this Claude Code session, including copies made from it."},
        "project": {"type": "string", "description": "Only jobs whose project folder is this absolute path or inside it."},
    },
    "additionalProperties": False,
}
_PAYLOAD = {
    "type": "object",
    "properties": {
        "job_id": {"type": "string"},
        "status": {"type": "string", "description": "The job's status when the event happened."},
        "kind": {"type": "string", "description": "send_prompt or start_session."},
        "session_id": {"type": "string"},
        "session_name": {"type": "string"},
        "project": {"type": "string"},
        "ran_in_session": {"type": "string", "description": "Where Claude ran: the session itself or its copy."},
        "summary": {"type": "string", "description": "One line about what happened."},
        "approval": {
            "type": "object",
            "properties": {"approval_id": {"type": "string"}, "tool": {"type": "string"},
                           "request": {"type": "string"}, "reason": {"type": "string"}},
            "required": ["approval_id"],
            "additionalProperties": False,
        },
        "message": {
            "type": "object",
            "description": "For job.message_delivered / job.message_rejected: the message sent into the running job.",
            "properties": {"message_id": {"type": "string"}, "delivery_mode": {"type": "string"},
                           "state": {"type": "string"}, "delivered_how": {"type": "string"},
                           "detail": {"type": "string"}},
            "required": ["message_id"],
            "additionalProperties": False,
        },
        "result_preview": {"type": "string", "description": "Start of Claude's final answer; get_job_result has all of it."},
        "error": {"type": "string"},
        "elapsed_seconds": {"type": "number"},
    },
    "required": ["job_id", "status", "session_id", "project", "summary"],
    "additionalProperties": False,
}
EVENT_TYPES: dict[str, tuple[str, str]] = {
    # name: (progress-log kind, description)
    "job.started": ("started", "A background Claude Code job sent from here started running."),
    "job.approval_required": ("approval_request", "A job is paused until someone allows or denies an action Claude "
                                                  "asked to take (answer with respond_to_approval)."),
    "job.completed": ("completed", "A job finished; result_preview has the start of Claude's answer."),
    "job.failed": ("failed", "A job failed."),
    "job.cancelled": ("cancelled", "A job was cancelled."),
    "job.interrupted": ("interrupted", "A job's background process stopped before Claude finished (Mac restart, "
                                       "crash); nothing was re-run."),
    "job.message_delivered": ("message_delivered", "A message sent into a running job (send_prompt with delivery_mode "
                                                   "send_now or interrupt) is now in Claude's conversation."),
    "job.message_rejected": ("message_rejected", "A message sent into a running job could not be delivered; "
                                                 "message.detail says why."),
}
_BY_KIND = {kind: name for name, (kind, _) in EVENT_TYPES.items()}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS event_subscriptions (
    sub_id TEXT PRIMARY KEY,
    principal TEXT NOT NULL,
    name TEXT NOT NULL,
    arguments TEXT NOT NULL,
    url TEXT NOT NULL,
    secret TEXT NOT NULL,
    prev_secret TEXT,
    prev_secret_until REAL,
    created_at REAL NOT NULL,
    refreshed_at REAL NOT NULL,
    refresh_before REAL,
    delivered INTEGER NOT NULL DEFAULT 0,
    failed INTEGER NOT NULL DEFAULT 0,
    last_delivery_at REAL,
    last_error TEXT
);
CREATE TABLE IF NOT EXISTS event_verifications (
    principal TEXT NOT NULL,
    url TEXT NOT NULL,
    verified_at REAL NOT NULL,
    PRIMARY KEY (principal, url)
);
CREATE TABLE IF NOT EXISTS event_outbox (
    sub_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    name TEXT NOT NULL,
    job_id TEXT,
    body TEXT NOT NULL,
    created_at REAL NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_at REAL NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    last_status INTEGER,
    last_error TEXT,
    done_at REAL,
    PRIMARY KEY (sub_id, event_id)
);
CREATE INDEX IF NOT EXISTS event_outbox_due ON event_outbox (state, next_at);
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
"""
_ready: set[int] = set()


class RpcError(Exception):
    def __init__(self, code: int, message: str, data: Optional[dict] = None):
        super().__init__(message)
        self.code, self.message, self.data = code, message, data


def _db() -> sqlite3.Connection:
    con = jobs.db()
    if id(con) not in _ready:
        con.executescript(_SCHEMA)
        _ready.add(id(con))
    return con


def principal_for(token: str) -> str:
    """This server has one credential (the connector's key), so it has one principal."""
    return "key:" + hashlib.sha256(token.encode()).hexdigest()[:16]


def _canon(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


# ------------------------------------------------------------ definitions ---

def definitions() -> list[dict]:
    return [{"name": name, "description": desc, "delivery": ["webhook"], "inputSchema": _FILTERS,
             "payloadSchema": _PAYLOAD} for name, (_, desc) in EVENT_TYPES.items()]


def _check_arguments(args: Any) -> dict:
    if args is None:
        return {}
    if not isinstance(args, dict):
        raise RpcError(INVALID_PARAMS, "arguments must be an object")
    for k, v in args.items():
        if k not in _FILTERS["properties"]:
            raise RpcError(INVALID_PARAMS, f"Unknown argument {k!r}; allowed: job_id, session_id, project.")
        if not isinstance(v, str) or not v.strip() or len(v) > 1000:
            raise RpcError(INVALID_PARAMS, f"{k} must be a non-empty string.")
    if "project" in args and not os.path.isabs(args["project"]):
        raise RpcError(INVALID_PARAMS, "project must be an absolute path.")
    return {k: v.strip() for k, v in args.items()}


def _check_secret(secret: Any) -> str:
    if not isinstance(secret, str) or not secret.startswith("whsec_"):
        raise RpcError(INVALID_PARAMS, "delivery.secret must be a whsec_ secret.")
    try:
        raw = base64.b64decode(secret[6:], validate=True)
    except ValueError:
        raise RpcError(INVALID_PARAMS, "delivery.secret isn't valid base64.") from None
    if not 24 <= len(raw) <= 64:
        raise RpcError(INVALID_PARAMS, "delivery.secret must decode to 24-64 bytes.")
    return secret


def _check_url(url: Any) -> str:
    if not isinstance(url, str) or len(url) > 2048:
        raise RpcError(INVALID_PARAMS, "delivery.url must be a URL.")
    u = urlsplit(url)
    if u.scheme != "https" and not (ALLOW_PRIVATE and u.scheme == "http"):
        raise RpcError(INVALID_PARAMS, "delivery.url must use https.")
    if not u.hostname or u.username or u.password or u.fragment:
        raise RpcError(INVALID_PARAMS, "delivery.url must have a host and no credentials or fragment.")
    return url


# -------------------------------------------------------------- transport ---

class CallbackError(Exception):
    def __init__(self, reason: str, detail: str = ""):
        super().__init__(detail or reason)
        self.reason = reason


def _public_address(host: str, port: int) -> str:
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as e:
        raise CallbackError("connection_refused", f"can't resolve {host}: {e}") from None
    if not infos:
        raise CallbackError("connection_refused", f"no address for {host}")
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if not ALLOW_PRIVATE and not ip.is_global:
            raise CallbackError("blocked_address", f"{host} resolves to a non-public address")
    return infos[0][4][0]


class _PinnedHTTPS(http.client.HTTPSConnection):
    """HTTPS to an address checked beforehand, verifying the certificate for the original host name."""

    def __init__(self, host: str, ip: str, port: int, timeout: float):
        super().__init__(host, port, timeout=timeout, context=tls_context())
        self._ip = ip

    def connect(self) -> None:
        sock = socket.create_connection((self._ip, self.port), self.timeout)
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)


class _PinnedHTTP(http.client.HTTPConnection):
    def __init__(self, host: str, ip: str, port: int, timeout: float):
        super().__init__(host, port, timeout=timeout)
        self._ip = ip

    def connect(self) -> None:
        self.sock = socket.create_connection((self._ip, self.port), self.timeout)


def _sign(secrets_: list[str], msg_id: str, ts: int, body: bytes) -> str:
    sigs = []
    for s in secrets_:
        key = base64.b64decode(s[6:])
        mac = hmac.new(key, f"{msg_id}.{ts}.".encode() + body, hashlib.sha256).digest()
        sigs.append("v1," + base64.b64encode(mac).decode())
    return " ".join(sigs)


def _post(url: str, msg_id: str, body: bytes, secrets_: list[str], sub_id: str) -> tuple[int, bytes]:
    """One signed POST. Returns (status, first bytes of the response). Never follows redirects."""
    u = urlsplit(url)
    port = u.port or (443 if u.scheme == "https" else 80)
    ip = _public_address(u.hostname or "", port)
    conn_cls = _PinnedHTTPS if u.scheme == "https" else _PinnedHTTP
    conn = conn_cls(u.hostname or "", ip, port, TIMEOUT)
    ts = int(time.time())
    headers = {"Content-Type": "application/json", "User-Agent": "longleash",
               "webhook-id": msg_id, "webhook-timestamp": str(ts),
               "webhook-signature": _sign(secrets_, msg_id, ts, body), "X-MCP-Subscription-Id": sub_id}
    path = (u.path or "/") + (f"?{u.query}" if u.query else "")
    try:
        conn.request("POST", path, body=body, headers=headers)
        r = conn.getresponse()
        return r.status, r.read(65536)
    except socket.timeout:
        raise CallbackError("timeout") from None
    except ssl.SSLError as e:
        raise CallbackError("tls_error", str(e)) from None
    except OSError as e:
        raise CallbackError("connection_refused", str(e)) from None
    finally:
        conn.close()


def _verify(url: str, secret: str, sub_id: str) -> None:
    challenge = secrets.token_urlsafe(24)
    body = json.dumps({"type": "verification", "challenge": challenge}, separators=(",", ":")).encode()
    status, reply = _post(url, f"msg_verification_{secrets.token_hex(8)}", body, [secret], sub_id)
    if not 200 <= status < 300:
        raise CallbackError("http_4xx" if status < 500 else "http_5xx", f"HTTP {status}")
    try:
        echoed = json.loads(reply.decode() or "{}").get("challenge")
    except (ValueError, AttributeError):
        echoed = None
    if not isinstance(echoed, str) or not secrets.compare_digest(echoed, challenge):
        raise CallbackError("challenge_failed")


# ---------------------------------------------------------------- methods ---

def handle(method: str, params: Any, principal: str) -> dict:
    if not principal:
        raise RpcError(FORBIDDEN, "Not signed in.")
    params = params if isinstance(params, dict) else {}
    if method == "events/list":
        return {"events": definitions()}
    if method == "events/subscribe":
        return _subscribe(params, principal)
    if method == "events/unsubscribe":
        return _unsubscribe(params, principal)
    raise RpcError(-32601, f"Method not found: {method}")


def _sub_id(principal: str, url: str, name: str, args: dict) -> str:
    return "sub_" + hashlib.sha256(_canon([principal, url, name, args]).encode()).hexdigest()[:20]


def _subscribe(params: dict, principal: str) -> dict:
    name = params.get("name")
    if name not in EVENT_TYPES:
        raise RpcError(NOT_FOUND, f"Unknown event {name!r}.", {"kind": "event"})
    args = _check_arguments(params.get("arguments"))
    delivery = params.get("delivery") or {}
    if not isinstance(delivery, dict) or delivery.get("mode") != "webhook":
        raise RpcError(UNSUPPORTED, "Only webhook delivery is offered.", {"feature": "deliveryMode",
                                                                          "value": delivery.get("mode") if isinstance(delivery, dict) else None})
    url = _check_url(delivery.get("url"))
    secret = _check_secret(delivery.get("secret"))
    ttl_ms = params.get("ttlMs", "default")
    if ttl_ms == "default":
        ttl = DEFAULT_TTL
    elif ttl_ms is None:
        ttl = MAX_TTL   # no-expiry isn't granted; a finite lifetime is returned instead
    elif isinstance(ttl_ms, (int, float)) and ttl_ms > 0:
        ttl = min(max(ttl_ms / 1000, MIN_TTL), MAX_TTL)
    else:
        raise RpcError(INVALID_PARAMS, "ttlMs must be a positive number or null.")
    sid = _sub_id(principal, url, name, args)
    con = _db()
    now = time.time()
    seen = con.execute("SELECT verified_at FROM event_verifications WHERE principal=? AND url=?",
                       (principal, url)).fetchone()
    if seen is None or now - seen["verified_at"] > VERIFY_FOR:
        try:
            _verify(url, secret, sid)
        except CallbackError as e:
            jobs.audit(con, "event_subscribe_failed", None, None, event=name, arguments=args,
                       callback_host=urlsplit(url).hostname, reason=e.reason)
            raise RpcError(CALLBACK_ERROR, "The callback URL didn't pass verification.", {"reason": e.reason}) from None
        con.execute("INSERT INTO event_verifications (principal, url, verified_at) VALUES (?,?,?) "
                    "ON CONFLICT(principal, url) DO UPDATE SET verified_at=excluded.verified_at", (principal, url, now))
    old = con.execute("SELECT secret FROM event_subscriptions WHERE sub_id=?", (sid,)).fetchone()
    expires = now + ttl
    if old is None:
        con.execute("INSERT INTO event_subscriptions (sub_id, principal, name, arguments, url, secret, created_at, "
                    "refreshed_at, refresh_before) VALUES (?,?,?,?,?,?,?,?,?)",
                    (sid, principal, name, _canon(args), url, secret, now, now, expires))
    else:
        rotated = old["secret"] != secret
        con.execute("UPDATE event_subscriptions SET secret=?, prev_secret=?, prev_secret_until=?, refreshed_at=?, "
                    "refresh_before=? WHERE sub_id=?",
                    (secret, old["secret"] if rotated else None, now + 600 if rotated else None, now, expires, sid))
    jobs.audit(con, "event_subscribe" if old is None else "event_refresh", args.get("job_id"), args.get("session_id"),
               event=name, arguments=args, subscription=sid, callback_host=urlsplit(url).hostname,
               refresh_before=iso(expires))
    return {"id": sid, "refreshBefore": iso(expires), "cursor": None, "truncated": False}


def _unsubscribe(params: dict, principal: str) -> dict:
    name = params.get("name")
    delivery = params.get("delivery") or {}
    url = delivery.get("url") if isinstance(delivery, dict) else None
    try:
        args = _check_arguments(params.get("arguments"))
    except RpcError:
        return {}
    if not isinstance(name, str) or not isinstance(url, str):
        return {}
    sid = _sub_id(principal, url, name, args)
    con = _db()
    if con.execute("DELETE FROM event_subscriptions WHERE sub_id=?", (sid,)).rowcount:
        con.execute("UPDATE event_outbox SET state='dropped', done_at=? WHERE sub_id=? AND state='pending'",
                    (time.time(), sid))
        jobs.audit(con, "event_unsubscribe", args.get("job_id"), args.get("session_id"), event=name,
                   arguments=args, subscription=sid)
    return {}


def handle_jsonrpc(body: bytes, principal: str) -> Optional[dict]:
    """A JSON-RPC request for one of the events/ methods. None for a notification (no reply)."""
    try:
        msg = json.loads(body)
    except ValueError:
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}
    rid = msg.get("id")
    try:
        result = handle(msg.get("method", ""), msg.get("params"), principal)
    except RpcError as e:
        err: dict[str, Any] = {"code": e.code, "message": e.message}
        if e.data is not None:
            err["data"] = e.data
        return None if rid is None else {"jsonrpc": "2.0", "id": rid, "error": err}
    except Exception as e:  # noqa: BLE001
        return None if rid is None else {"jsonrpc": "2.0", "id": rid,
                                         "error": {"code": -32603, "message": f"{type(e).__name__}: {e}"}}
    return None if rid is None else {"jsonrpc": "2.0", "id": rid, "result": result}


# ------------------------------------------------------------- generation ---

def _kv(con: sqlite3.Connection, k: str, v: Optional[str] = None) -> Optional[str]:
    if v is None:
        r = con.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return r["v"] if r else None
    con.execute("INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))
    return v


def _matches(args: dict, job: sqlite3.Row) -> bool:
    if args.get("job_id") and args["job_id"] != job["job_id"]:
        return False
    if args.get("session_id") and args["session_id"] not in (job["session_id"], job["result_session_id"]):
        return False
    if args.get("project"):
        root, proj = args["project"].rstrip("/"), (job["project"] or "")
        if proj != root and not proj.startswith(root + "/"):
            return False
    return True


def _payload(con: sqlite3.Connection, job: sqlite3.Row, kind: str, text: str) -> dict:
    d: dict[str, Any] = {"job_id": job["job_id"], "status": job["status"], "kind": job["kind"],
                         "session_id": job["session_id"], "session_name": job["session_name"] or "",
                         "project": job["project"], "summary": clip(text or kind, 500)}
    if job["result_session_id"]:
        d["ran_in_session"] = job["result_session_id"]
    if job["started_at"]:
        d["elapsed_seconds"] = round((job["finished_at"] or time.time()) - job["started_at"], 1)
    if kind == "approval_request":
        m = re.search(r"approval id (apr_[0-9a-f]+)", text or "")
        a = con.execute("SELECT * FROM approvals WHERE approval_id=?", (m.group(1),)).fetchone() if m else None
        if a is not None:
            d["approval"] = {k: v for k, v in {"approval_id": a["approval_id"], "tool": a["tool_name"],
                                               "request": clip(a["request"] or "", 1000),
                                               "reason": a["reason"]}.items() if v}
        d["status"] = "waiting_for_approval"
    elif kind == "completed":
        d["status"] = "completed"
        if job["result_text"]:
            d["result_preview"] = clip(redact(job["result_text"]), 2000)
    elif kind in ("failed", "interrupted", "cancelled"):
        d["status"] = kind
        if job["error"]:
            d["error"] = clip(redact(job["error"]), 1000)
    elif kind == "started":
        d["status"] = "running" if job["status"] in jobs.ACTIVE else job["status"]
    elif kind in ("message_delivered", "message_rejected"):
        m = re.search(r"message id (msg_[0-9a-f]+)", text or "")
        row = con.execute("SELECT * FROM job_messages WHERE message_id=?", (m.group(1),)).fetchone() if m else None
        if row is not None:
            v = jobs._message_view(row)
            d["message"] = {k: str(v[k]) for k in ("message_id", "delivery_mode", "state", "delivered_how", "detail")
                            if v.get(k)}
            if kind == "message_delivered":   # "delivered" even if Claude already answered by the time this is sent
                d["message"]["state"] = "delivered" if row["state"] == "delivered" else row["state"]
    return d


def pump() -> int:
    """Turn new entries of the jobs' progress log into outbox entries for matching subscriptions."""
    con = _db()
    top = con.execute("SELECT COALESCE(MAX(rowid), 0) FROM events").fetchone()[0]
    last = _kv(con, "events_rowid")
    if last is None:
        _kv(con, "events_rowid", str(top))   # start from now; earlier history isn't replayed
        return 0
    last_id = int(last)
    if top <= last_id:
        return 0
    now = time.time()
    subs = con.execute("SELECT * FROM event_subscriptions WHERE refresh_before IS NULL OR refresh_before>?",
                       (now,)).fetchall()
    kinds = tuple(_BY_KIND)
    rows = con.execute(f"SELECT rowid AS rid, job_id, seq, at, kind, text FROM events WHERE rowid>? AND rowid<=? "
                       f"AND kind IN ({','.join('?' * len(kinds))}) ORDER BY rowid",
                       (last_id, top, *kinds)).fetchall()
    added = 0
    for r in rows:
        name = _BY_KIND[r["kind"]]
        targets = [s for s in subs if s["name"] == name]
        if not targets:
            continue
        job = con.execute("SELECT * FROM jobs WHERE job_id=?", (r["job_id"],)).fetchone()
        if job is None:
            continue
        targets = [s for s in targets if _matches(json.loads(s["arguments"]), job)]
        if not targets:
            continue
        event_id = f"evt_{r['job_id']}_{r['seq']}"
        body = json.dumps({"eventId": event_id, "name": name, "timestamp": iso(r["at"]),
                           "data": _payload(con, job, r["kind"], r["text"]), "cursor": None},
                          ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        if len(body.encode()) > MAX_BODY:
            continue
        for s in targets:
            added += con.execute("INSERT OR IGNORE INTO event_outbox (sub_id, event_id, name, job_id, body, created_at, "
                                 "next_at) VALUES (?,?,?,?,?,?,?)",
                                 (s["sub_id"], event_id, name, r["job_id"], body, now, now)).rowcount
    _kv(con, "events_rowid", str(top))
    return added


# --------------------------------------------------------------- delivery ---

def deliver_due(limit: int = 20) -> int:
    con = _db()
    now = time.time()
    rows = con.execute("SELECT o.sub_id, o.event_id, o.body, o.attempts, o.name, o.job_id, s.url, s.secret, "
                       "s.prev_secret, s.prev_secret_until, s.refresh_before FROM event_outbox o "
                       "JOIN event_subscriptions s ON s.sub_id=o.sub_id WHERE o.state='pending' AND o.next_at<=? "
                       "ORDER BY o.created_at LIMIT ?", (now, limit)).fetchall()
    sent = 0
    for o in rows:
        if o["refresh_before"] is not None and o["refresh_before"] <= now:
            con.execute("UPDATE event_outbox SET state='expired', done_at=? WHERE sub_id=? AND event_id=?",
                        (now, o["sub_id"], o["event_id"]))
            continue
        keys = [o["secret"]] + ([o["prev_secret"]] if o["prev_secret"] and (o["prev_secret_until"] or 0) > now else [])
        status, err = None, None
        try:
            status, _ = _post(o["url"], o["event_id"], o["body"].encode(), keys, o["sub_id"])
        except CallbackError as e:
            err = f"{e.reason}: {e}" if str(e) != e.reason else e.reason
        attempts = o["attempts"] + 1
        if status is not None and 200 <= status < 300:
            con.execute("UPDATE event_outbox SET state='delivered', attempts=?, last_status=?, last_error=NULL, done_at=? "
                        "WHERE sub_id=? AND event_id=?", (attempts, status, time.time(), o["sub_id"], o["event_id"]))
            con.execute("UPDATE event_subscriptions SET delivered=delivered+1, last_delivery_at=?, last_error=NULL "
                        "WHERE sub_id=?", (time.time(), o["sub_id"]))
            if o["job_id"]:
                jobs.add_event(con, o["job_id"], "notification", f"Event {o['name']} delivered to ChatGPT",
                               progress=False)
            sent += 1
            continue
        err = err or f"HTTP {status}"
        final = status in (410, 413) or attempts > len(BACKOFF)
        con.execute("UPDATE event_outbox SET state=?, attempts=?, last_status=?, last_error=?, next_at=?, done_at=? "
                    "WHERE sub_id=? AND event_id=?",
                    ("rejected" if status in (410, 413) else "abandoned" if final else "pending", attempts, status,
                     clip(err, 300), now + (BACKOFF[attempts - 1] if not final else 0), now if final else None,
                     o["sub_id"], o["event_id"]))
        con.execute("UPDATE event_subscriptions SET failed=failed+?, last_error=? WHERE sub_id=?",
                    (1 if final else 0, clip(err, 300), o["sub_id"]))
        if final and o["job_id"]:
            jobs.add_event(con, o["job_id"], "notification", f"Event {o['name']} not delivered: {clip(err, 200)}",
                           progress=False)
    return sent


def housekeeping() -> None:
    con = _db()
    now = time.time()
    con.execute("DELETE FROM event_outbox WHERE state<>'pending' AND done_at<?", (now - 7 * 86400,))
    con.execute("DELETE FROM event_subscriptions WHERE refresh_before IS NOT NULL AND refresh_before<?", (now - 86400,))
    con.execute("DELETE FROM event_verifications WHERE verified_at<?", (now - VERIFY_FOR,))


def summary(job_id: Optional[str] = None) -> dict:
    """Subscriptions and recent deliveries, for status tools. No URLs or secrets."""
    con = _db()
    now = time.time()
    subs = []
    for s in con.execute("SELECT * FROM event_subscriptions ORDER BY created_at").fetchall():
        args = json.loads(s["arguments"])
        if job_id and args.get("job_id") not in (None, job_id):
            continue
        subs.append({k: v for k, v in {
            "subscription": s["sub_id"], "event": s["name"], "filters": args or None,
            "callback_host": urlsplit(s["url"]).hostname, "since": iso(s["created_at"]),
            "expires": iso(s["refresh_before"]) if s["refresh_before"] else None,
            "active": s["refresh_before"] is None or s["refresh_before"] > now,
            "delivered": s["delivered"], "abandoned": s["failed"],
            "last_delivery": iso(s["last_delivery_at"]) if s["last_delivery_at"] else None,
            "last_error": s["last_error"]}.items() if v is not None})
    pending = con.execute("SELECT COUNT(*) FROM event_outbox WHERE state='pending'").fetchone()[0]
    return {"enabled": ENABLED, "events": list(EVENT_TYPES), "subscriptions": subs, "pending_deliveries": pending,
            "failed_subscriptions": failed_subscriptions(con, job_id)}


def failed_subscriptions(con: sqlite3.Connection, job_id: Optional[str] = None, limit: int = 5) -> list[dict]:
    """The last few subscribe attempts that were refused, newest first: when, which event and filters, the callback's
    host and the reason. Read from the audit table, which never holds the callback URL or the secret."""
    out = []
    for r in con.execute("SELECT at, detail FROM audit WHERE action='event_subscribe_failed' "
                         "ORDER BY id DESC LIMIT 50").fetchall():
        try:
            d = json.loads(r["detail"] or "{}")
        except ValueError:
            continue
        args = d.get("arguments") or {}
        if job_id and args.get("job_id") not in (None, job_id):
            continue
        out.append({k: v for k, v in {"at": iso(r["at"]), "event": d.get("event"), "filters": args or None,
                                      "callback_host": d.get("callback_host"), "reason": d.get("reason")}.items()
                    if v is not None})
        if len(out) >= limit:
            break
    return out


_stop = threading.Event()


def run_forever() -> None:
    """The delivery loop the server runs in a background thread."""
    n = 0
    while not _stop.is_set():
        try:
            pump()
            deliver_due()
            n += 1
            if n % 600 == 0:
                housekeeping()
        except Exception as e:  # noqa: BLE001
            print(f"longleash: events: {type(e).__name__}: {e}", flush=True)
        _stop.wait(1.0)


def stop() -> None:
    _stop.set()
