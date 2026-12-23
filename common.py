"""Settings loading and secret masking shared by the server and the background job runner."""

from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

CODE_DIR = Path(__file__).resolve().parent                  # this code: the project folder or a deployed release
HERE = Path(os.environ.get("CSM_HOME") or CODE_DIR).resolve()   # the project folder: settings, key, data, releases
RELEASE = os.environ.get("CSM_RELEASE", "")                     # the deployed release this code came from, if any


FROM_SETTINGS_FILE: dict[str, str] = {}   # what load_settings_file put in the environment


def load_settings_file(path: Path = HERE / "settings.env") -> None:
    """Read KEY=VALUE lines from settings.env. Variables already set in the environment win."""
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key, value = key.strip().removeprefix("export ").strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        if key and key not in os.environ:
            os.environ[key] = FROM_SETTINGS_FILE[key] = value


def env_for_restart() -> dict[str, str]:
    """This process's environment without what came from settings.env, so a restarted server reads the file
    again instead of keeping the old values."""
    return {k: v for k, v in os.environ.items() if FROM_SETTINGS_FILE.get(k) != v}


load_settings_file()

REDACT = os.environ.get("CSM_REDACT", "1") != "0"
OAUTH_TOKEN_FILE = HERE / ".claude-oauth-token"


def tls_context():
    """Certificate checks for outgoing HTTPS. The python.org installer's Python has no root certificates until its
    'Install Certificates' step is run, so use certifi's Mozilla bundle when it's installed."""
    import ssl
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except (ImportError, OSError):
        return ssl.create_default_context()


def read_secret_file(path: Path) -> str:
    try:
        return path.read_text().strip()
    except OSError:
        return ""


def clip(text: Any, n: int) -> str:
    text = " ".join(str(text).split())
    return text if len(text) <= n else text[: n - 1] + "…"


def iso(ts: Optional[float]) -> Optional[str]:
    if not ts:
        return None
    try:
        return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds")
    except (OverflowError, OSError, ValueError):
        return None


# --------------------------------------------------------------- redaction ---


def _known_secrets() -> list[str]:
    vals = {
        os.environ.get("CSM_TOKEN", ""),
        read_secret_file(HERE / ".token"),
        read_secret_file(OAUTH_TOKEN_FILE),
        os.environ.get("CLAUDE_CODE_OAUTH_TOKEN", ""),
        os.environ.get("CSM_WEBHOOK_SECRET", ""),
        os.environ.get("CSM_SLACK_WEBHOOK_URL", ""),
    }
    return sorted((v for v in vals if len(v) >= 12), key=len, reverse=True)


KNOWN_SECRETS = _known_secrets()
SECRET_RES = [
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S),
     "[redacted private key]"),
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{12,}"), r"\1 [redacted]"),
    (re.compile(r"(?i)([?&](?:key|token|access_token|api_key|apikey|auth|signature|sig|secret|password|session_key)=)"
                r"[^&\s\"'<>]+"), r"\1[redacted]"),
    (re.compile(r"\b(?:sk-ant-|sk-proj-|sk-|rk_live_|sk_live_|pk_live_|sk_test_)[A-Za-z0-9_-]{16,}"), "[redacted key]"),
    (re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}|\bgithub_pat_[A-Za-z0-9_]{20,}"), "[redacted token]"),
    (re.compile(r"\bxox[abposr]-[A-Za-z0-9-]{10,}"), "[redacted token]"),
    (re.compile(r"https://hooks\.slack\.com/[A-Za-z0-9/_-]+"), "[redacted webhook]"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[redacted key]"),
    (re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"), "[redacted key]"),
    (re.compile(r"(?i)(\bpass(?:word|wd|phrase)[\"']?\s*[:=]\s*[\"']?)(?!\[redacted)([^\s\"',;]{4,})"),
     r"\1[redacted]"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"), "[redacted jwt]"),
    # NAME_TOKEN=..., "password": "...", api_key: ... when the value looks machine-generated
    (re.compile(r"(?i)(\b[A-Za-z0-9_]*(?:api[_-]?key|secret|passw(?:or)?d|token|credential)[A-Za-z0-9_]*"
                r"[\"']?\s*[:=]\s*[\"']?)(?=[A-Za-z0-9_\-./+=]*\d)(?=[A-Za-z0-9_\-./+=]*[A-Za-z])"
                r"[A-Za-z0-9_\-./+=]{12,}"), r"\1[redacted]"),
]


def redact(text: Any) -> Any:
    """Mask credentials and tokens in text that leaves this server."""
    if not REDACT or not isinstance(text, str) or not text:
        return text
    for s in KNOWN_SECRETS:
        text = text.replace(s, "[redacted]")
    for rx, rep in SECRET_RES:
        text = rx.sub(rep, text)
    return text
