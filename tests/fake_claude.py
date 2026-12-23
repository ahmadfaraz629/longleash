#!/usr/bin/env python3
"""Test double for the Claude Code CLI's stream-json mode (used only by the job tests).

Behaves like Claude Code 2.1 as observed with the real CLI:
  - with --replay-user-messages, each user message is echoed back (isReplay, same uuid) when it
    enters the conversation;
  - a message sent while Claude is working joins the conversation after the running tool call
    (STEPS:N prompts make N one-second tool calls); with no tool call left, it starts the next turn;
  - an interrupt control request ends the turn with an error_during_execution result, and the
    process keeps reading input, so the next message runs as a new turn.
Prompt keywords: SLEEP:N (N seconds of thinking, no tools), STEPS:N, APPROVE:<cmd>, FAIL, CRASH,
SECRET, WORD:<x> (the final answer repeats x).
"""
import json
import os
import queue
import re
import sys
import threading
import time
import uuid
from pathlib import Path

args = sys.argv[1:]
if args[:1] == ["--version"]:
    print("9.9.9 (Claude Code)")
    sys.exit(0)
if args[:2] == ["auth", "status"]:
    print(json.dumps({"loggedIn": True, "authMethod": "test"}))
    sys.exit(0)


def opt(name):
    return args[args.index(name) + 1] if name in args else None


sid = opt("--session-id") or opt("--resume")
if "--fork-session" in args:
    sid = str(uuid.uuid4())
mode = opt("--permission-mode")
replay = "--replay-user-messages" in args
cwd = os.getcwd()
slug = re.sub(r"[^A-Za-z0-9]", "-", cwd)
tdir = Path(os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude"))) / "projects" / slug
tdir.mkdir(parents=True, exist_ok=True)
transcript = tdir / f"{sid}.jsonl"
cfg = Path(os.environ.get("CLAUDE_CONFIG_DIR", str(Path.home() / ".claude")))
(cfg / "fake-args").mkdir(parents=True, exist_ok=True)
with (cfg / "fake-args" / f"{sid}.json").open("a") as f:
    f.write(json.dumps(args) + "\n")
reg = cfg / "sessions" / f"{os.getpid()}.json"
reg.parent.mkdir(parents=True, exist_ok=True)


def status(st, waiting_for=None):
    """Claude Code's own process registry, as the real CLI keeps it."""
    d = {"pid": os.getpid(), "sessionId": sid, "cwd": cwd, "startedAt": int(START * 1000), "kind": "interactive",
         "entrypoint": "sdk-cli", "status": st, "updatedAt": int(time.time() * 1000)}
    if waiting_for:
        d["waitingFor"] = waiting_for
    reg.write_text(json.dumps(d))


START = time.time()
status("idle")
import atexit  # noqa: E402
atexit.register(lambda: reg.unlink(missing_ok=True))
out_lock = threading.Lock()


def out(obj):
    with out_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()


def log(role, text):
    # like Claude Code: a prompt records the permission mode, except one that starts with a slash command
    pm = {"permissionMode": mode or "default"} if role == "user" and not str(text).lstrip().startswith("/") else {}
    with transcript.open("a") as f:
        f.write(json.dumps({"type": role, "cwd": cwd, "sessionId": sid, "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **pm,
                            "message": {"role": role, "model": "claude-test-1", **({"stop_reason": "end_turn"} if role == "assistant" else {}), "content": text if role == "user" else [{"type": "text", "text": text}]}}) + "\n")
    if role == "user" and opt("--name") and transcript.stat().st_size < 2000:
        with transcript.open("a") as f:
            f.write(json.dumps({"type": "custom-title", "customTitle": opt("--name"), "sessionId": sid}) + "\n")


def joined(m):
    """A user message enters the conversation: echo it, as --replay-user-messages does."""
    if replay:
        out({"type": "user", "message": {"role": "user", "content": m["message"]["content"]}, "session_id": sid,
             "parent_tool_use_id": None, "uuid": m.get("uuid") or str(uuid.uuid4()), "isReplay": True})


inbox = queue.Queue()
interrupted = threading.Event()
responses = {}


def reader():
    for line in sys.stdin:
        try:
            m = json.loads(line)
        except ValueError:
            continue
        if m.get("type") == "control_request" and (m.get("request") or {}).get("subtype") == "interrupt":
            interrupted.set()
            out({"type": "control_response", "response": {"subtype": "success", "request_id": m["request_id"]}})
        elif m.get("type") == "control_request":
            out({"type": "control_response", "response": {"subtype": "success", "request_id": m["request_id"], "response": {}}})
        elif m.get("type") == "control_response":
            responses[m["response"]["request_id"]] = m["response"].get("response") or {}
        else:
            inbox.put(m)
    inbox.put(None)


def take_waiting():
    """Messages that arrived during the turn, taken in at a tool boundary (like Claude Code's queued commands)."""
    got = []
    while True:
        try:
            m = inbox.get_nowait()
        except queue.Empty:
            return got
        if m is None:
            inbox.put(None)
            return got
        joined(m)
        with transcript.open("a") as f:
            f.write(json.dumps({"type": "attachment", "sessionId": sid, "attachment": {
                "type": "queued_command", "prompt": m["message"]["content"], "source_uuid": m.get("uuid"),
                "commandMode": "prompt"}}) + "\n")
        got.append(m["message"]["content"])


threading.Thread(target=reader, daemon=True).start()
out({"type": "system", "subtype": "init", "session_id": sid, "model": "claude-test-1", "permissionMode": mode,
     "cwd": cwd, "claude_code_version": "9.9.9"})

while True:
    m = inbox.get()
    if m is None:
        break
    interrupted.clear()
    prompt = m["message"]["content"]
    joined(m)
    status("busy")
    log("user", prompt)
    t0 = time.time()
    extra = []
    text, is_error, subtype = f"Echo: {prompt}", False, "success"
    if "CRASH" in prompt:
        sys.stderr.write("fake claude crashed on purpose\n")
        os._exit(3)
    if "FAIL" in prompt:
        text, is_error = "Something went wrong on purpose", True
    m_sleep = re.search(r"SLEEP:(\d+)", prompt)
    if m_sleep:
        for i in range(int(m_sleep.group(1))):
            if interrupted.is_set():
                break
            out({"type": "assistant", "message": {"content": [{"type": "text", "text": f"working, step {i + 1}"}]}, "session_id": sid})
            time.sleep(1)
    m_steps = re.search(r"STEPS:(\d+)", prompt)
    if m_steps:
        for i in range(int(m_steps.group(1))):
            if interrupted.is_set():
                break
            tid = f"tu_s{i}_{uuid.uuid4().hex[:6]}"
            out({"type": "assistant", "message": {"content": [{"type": "tool_use", "id": tid, "name": "Bash",
                                                                "input": {"command": f"make step{i + 1}"}}]}, "session_id": sid})
            time.sleep(1)
            out({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": tid, "content": f"step {i + 1} ok"}]}, "session_id": sid})
            if interrupted.is_set():
                break
            new = take_waiting()
            if new:
                extra += new
                out({"type": "assistant", "message": {"content": [{"type": "text", "text": "Noted: " + " / ".join(new)}]}, "session_id": sid})
    m_appr = re.search(r"APPROVE:(.+)$", prompt)
    if m_appr and not interrupted.is_set():
        cmd = m_appr.group(1).strip()
        rid = "perm_" + uuid.uuid4().hex[:8]
        out({"type": "control_request", "request_id": rid, "request": {
            "subtype": "can_use_tool", "tool_name": "Bash", "input": {"command": cmd, "description": "test command"},
            "permission_suggestions": []}})
        status("waiting", "permission prompt")
        while rid not in responses and not interrupted.is_set():
            time.sleep(0.1)
        status("busy")
        resp = responses.get(rid, {})
        if resp.get("behavior") == "allow":
            out({"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "tu1", "name": "Bash", "input": resp.get("updatedInput")}]}, "session_id": sid})
            out({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "tu1", "content": f"ran: {cmd}\nline two"}]}, "session_id": sid})
            out({"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "tu2", "name": "Write", "input": {"file_path": f"{cwd}/notes.txt", "content": "x"}}]}, "session_id": sid})
            text = f"Done after approval: ran {cmd}"
        elif resp:
            text = f"Denied: {resp.get('message')}"
            out({"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": rid, "is_error": True,
                                                          "content": resp.get("message")}]}, "session_id": sid})
            new = take_waiting()
            if new:
                extra += new
    if interrupted.is_set():
        out({"type": "user", "message": {"role": "user", "content": [{"type": "text", "text": "[Request interrupted by user for tool use]"}]}, "session_id": sid})
        log("assistant", "(interrupted)")
        status("idle")
        out({"type": "result", "subtype": "error_during_execution", "is_error": True, "result": "", "session_id": sid,
             "num_turns": 1, "duration_ms": int((time.time() - t0) * 1000)})
        continue
    for w in re.findall(r"WORD:(\w+)", " ".join([prompt, *extra])):
        text += f" [{w}]"
    if "SECRET" in prompt:
        text += " key=sk-ant-api03-" + "A1b2C3d4" * 6
    out({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}, "session_id": sid})
    log("assistant", text)
    # like the real CLI: a running total for the whole session, $0.0012 per user turn
    turns = sum(1 for ln in transcript.read_text().splitlines() if json.loads(ln).get("type") == "user")
    status("idle")
    out({"type": "result", "subtype": subtype, "is_error": is_error, "result": text, "session_id": sid, "num_turns": 1,
         "total_cost_usd": round(0.0012 * turns, 6), "duration_ms": int((time.time() - t0) * 1000)})
reg.unlink(missing_ok=True)
sys.exit(0)
