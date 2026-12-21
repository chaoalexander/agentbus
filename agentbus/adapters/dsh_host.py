"""DSH Desktop Host sender -- OPTIONAL, best-effort.

Injects a prompt into a DSH desktop session (live or cold) via the same local
HTTP RPC the desktop UI uses.  INTERNAL API: random loopback port per launch,
locally-derived HMAC cookie, schema may change on any app update.

Therefore this module NEVER raises into the caller's happy path.  Every failure
returns a structured SendResult carrying `fallback_text` the caller MUST surface
(notification + print the prompt for a human to paste).  Default DSH mode stays
`pull`; this is an accelerator, never the backbone.

stdlib only.  Python 3.9+.
"""
from __future__ import annotations

import base64, hashlib, hmac, json, os, re, subprocess, time
import urllib.error, urllib.request
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Any, Callable

DSH_HOME     = Path(os.environ.get("DSH_HOME", str(Path.home() / ".dsh")))
CACHE_PATH   = Path(os.environ.get("AGENTBUS_STATE",
                    str(Path.home() / ".agentbus"))) / "dsh_host.json"
APP_PATTERN  = os.environ.get("AGENTBUS_DSH_APP_PATTERN", "DeepSeek Harness")
HTTP_TIMEOUT = float(os.environ.get("AGENTBUS_DSH_HTTP_TIMEOUT", "5"))


def _b64u(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


@dataclass
class SendResult:
    ok: bool
    kind: str            # ok|not_running|no_port|no_key|auth|api|refused
    detail: str = ""
    session_id: str = ""
    fallback_text: str = ""
    diagnostics: dict = field(default_factory=dict)

    def to_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, indent=2)


class HostError(Exception):
    def __init__(self, kind: str, detail: str):
        super().__init__(f"{kind}: {detail}")
        self.kind, self.detail = kind, detail


# ------------------------------------------------------------ discovery

def _run(cmd: list[str], timeout: float = 8) -> str:
    try:
        return subprocess.run(cmd, capture_output=True, text=True,
                              timeout=timeout).stdout
    except Exception:
        return ""


def host_pids(pattern: str = APP_PATTERN) -> list[int]:
    return [int(x) for x in _run(["pgrep", "-f", pattern]).split()
            if x.strip().isdigit()]


def listen_ports(pids: list[int]) -> list[int]:
    """Loopback TCP LISTEN ports of these pids (macOS lsof)."""
    if not pids:
        return []
    out = _run(["lsof", "-nP", "-a", "-p", ",".join(map(str, pids)),
                "-iTCP", "-sTCP:LISTEN"])
    ports: list[int] = []
    for line in out.splitlines()[1:]:
        m = re.search(r"(?:127\.0\.0\.1|\[::1\]|\*):(\d+)\s+\(LISTEN\)", line)
        if m:
            p = int(m.group(1))
            if p not in ports:
                ports.append(p)
    # inspector(9230)/pocket(3081) are stable; host port is not -> try them last
    return sorted(ports, key=lambda p: (p in (9230, 3081), p))


# ------------------------------------------------------------ credentials

def _try_hex(tok: str) -> bytes | None:
    try:
        return bytes.fromhex(tok) if len(tok) == 64 else None
    except Exception:
        return None


def _try_b64(tok: str) -> bytes | None:
    for alt in (tok, tok.replace("-", "+").replace("_", "/")):
        try:
            raw = base64.b64decode(alt + "=" * (-len(alt) % 4), validate=False)
            if len(raw) == 32:
                return raw
        except Exception:
            continue
    return None


def load_secret_candidates(path: Path | None = None) -> list[bytes]:
    """Extract 32-byte secrets from .credentials.yaml WITHOUT PyYAML.

    Accepts hex / base64 / base64url; browser-session entries sort first.
    """
    path = path or (DSH_HOME / ".credentials.yaml")
    if not path.exists():
        raise HostError("no_key", f"missing {path}")
    scored: list[tuple[int, bytes]] = []
    section = ""
    for line in path.read_text(errors="replace").splitlines():
        if re.match(r"^\S", line) and ":" in line:
            section = line.split(":")[0].strip()
        m = re.search(r"([A-Za-z0-9+/=_\-]{32,})", line)
        if not m:
            continue
        tok = m.group(1)
        prio = 0 if "browser" in (section + line).lower() else 1
        for dec in (_try_hex, _try_b64):
            raw = dec(tok)
            if raw and len(raw) == 32:
                scored.append((prio, raw))
                break
    seen, out = set(), []
    for _, raw in sorted(scored, key=lambda t: t[0]):
        if raw not in seen:
            seen.add(raw); out.append(raw)
    if not out:
        raise HostError("no_key", f"no 32-byte secret in {path}")
    return out


# ------------------------------------------------------------ cookie

def cookie_name(authority: str) -> str:
    return "dsh-auth-" + _b64u(hashlib.sha256(authority.encode()).digest())


def cookie_value(authority: str, secret: bytes, payload: dict) -> str:
    body = _b64u(json.dumps(payload, separators=(",", ":"),
                            sort_keys=True).encode())
    sig = _b64u(hmac.new(secret, body.encode(), hashlib.sha256).digest())
    return f"v1.{body}.{sig}"


def default_payloads(authority: str) -> list[dict]:
    """Candidate authority-bound payloads.

    Real recipe first (derived from the app's host-authentication-token cookie
    format and verified against the live Host): version/deviceKind/nonce/
    authority/issuedAt(ms)/expiresAt(ms).  The legacy guesses stay as fallback.
    """
    now_ms = int(time.time() * 1000)
    real = {
        "version": 1,
        "deviceKind": "browser",
        "nonce": _b64u(os.urandom(16)),
        "authority": authority,
        "issuedAt": now_ms,
        "expiresAt": now_ms + 7 * 24 * 3600 * 1000,
    }
    now = int(time.time())
    return [
        real,
        {"authority": authority, "iat": now, "exp": now + 3600},
        {"authority": authority, "issuedAt": now, "expiresAt": now + 3600},
        {"aud": authority, "iat": now, "exp": now + 3600},
        {"authority": authority},
    ]


# ------------------------------------------------------------ transport

def rpc(port: int, method: str, args: dict,
        cookie: tuple[str, str] | None,
        timeout: float = HTTP_TIMEOUT) -> tuple[int, Any]:
    body = json.dumps({
        "type": "client-request",
        "rpcId": f"agentbus-{int(time.time()*1000)}",
        "method": method,
        "payload": {"args": args},
    }).encode()
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/{method}", data=body,
        headers={"Content-Type": "application/json"}, method="POST")
    if cookie:
        req.add_header("Cookie", f"{cookie[0]}={cookie[1]}")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode(errors="replace")
            try:
                return r.status, json.loads(raw)
            except Exception:
                return r.status, raw
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")[:400]
    except Exception as e:
        return 0, str(e)


# ------------------------------------------------------------ connection

@dataclass
class Conn:
    port: int
    cookie: tuple[str, str] = field(repr=False)
    payload_idx: int
    secret_idx: int

    def save(self) -> None:
        CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        CACHE_PATH.write_text(json.dumps(asdict(self)))
        CACHE_PATH.chmod(0o600)

    @staticmethod
    def load() -> "Conn | None":
        try:
            return Conn(**json.loads(CACHE_PATH.read_text()))
        except Exception:
            return None


def _result_ok(resp: Any) -> bool:
    return (
        isinstance(resp, dict)
        and resp.get("type") == "server-response"
        and isinstance(resp.get("result"), dict)
        and resp["result"].get("ok") is True
    )


def _result_value(resp: Any) -> dict:
    if isinstance(resp, dict):
        result = resp.get("result")
        if isinstance(result, dict) and isinstance(result.get("value"), dict):
            return result["value"]
    return {}


def _result_error(resp: Any) -> str:
    if isinstance(resp, dict) and isinstance(resp.get("result"), dict):
        err = resp["result"].get("error")
        if isinstance(err, dict):
            return f"{err.get('code') or 'error'}: {err.get('message') or ''}".strip()
        if resp["result"].get("ok") is False:
            return "result ok=false"
    return str(resp)[:200]


def _looks_like_host(code: int, resp: Any) -> bool:
    """HTTP 200 + server-response envelope identifies the host port.

    The inspector/pocket ports answer 404.  Do NOT sniff body keywords because
    session schemas may evolve.  (session/list itself requires args._request;
    an envelope with ok=false still proves this port is the host API.)
    """
    return code == 200 and isinstance(resp, dict) and resp.get("type") == "server-response"


def connect(force: bool = False,
            log: Callable[[str], None] = lambda _: None) -> Conn:
    list_args = {"_request": {}}
    if not force:
        c = Conn.load()
        if c:
            code, resp = rpc(c.port, "session/list", list_args, c.cookie)
            if code == 200 and _result_ok(resp):
                log(f"cache hit port={c.port}")
                return c
            log(f"cache stale ({code}); rediscovering")

    pids = host_pids()
    if not pids:
        raise HostError("not_running", f"no process matching {APP_PATTERN!r}")
    ports = listen_ports(pids)
    if not ports:
        raise HostError("no_port", f"pids={pids} expose no loopback LISTEN")
    secrets = load_secret_candidates()

    for port in ports:
        authority = f"127.0.0.1:{port}"
        name = cookie_name(authority)
        skip_port = False
        for si, sec in enumerate(secrets):
            if skip_port:
                break
            for pi, payload in enumerate(default_payloads(authority)):
                ck = (name, cookie_value(authority, sec, payload))
                code, resp = rpc(port, "session/list", list_args, ck)
                log(f"probe port={port} secret#{si} payload#{pi} -> {code}")
                if _looks_like_host(code, resp):
                    c = Conn(port, ck, pi, si); c.save(); return c
                if code in (401, 403):
                    continue
                if code in (0, 404):
                    skip_port = True
                    break          # not the host port at all
    raise HostError("auth", "no port/secret/payload combination authenticated")


# ------------------------------------------------------------ public API

def send_prompt(session_id: str, text: str,
                log: Callable[[str], None] = lambda _: None) -> SendResult:
    fallback = (f"[agentbus] DSH desktop delivery failed; paste this manually into session {session_id}:\n{text}")
    try:
        c = connect(log=log)
    except HostError as e:
        return SendResult(False, e.kind, e.detail, session_id, fallback)

    args = {"request": {
        "requestId": f"agentbus-{int(time.time()*1000)}",
        "sessionId": session_id,
        "mode": "queue",
        "content": [{"type": "text", "text": text}],
    }}

    def _accepted(code: int, resp: Any) -> bool:
        return (
            code == 200
            and _result_ok(resp)
            and _result_value(resp).get("accepted") is True
        )

    code, resp = rpc(c.port, "session/prompt", args, c.cookie)
    if _accepted(code, resp):
        return SendResult(True, "ok", "accepted", session_id,
                          diagnostics={"port": c.port})
    if code in (401, 403):
        try:
            c2 = connect(force=True, log=log)
            code, resp = rpc(c2.port, "session/prompt", args, c2.cookie)
            if _accepted(code, resp):
                return SendResult(True, "ok", "accepted after re-auth",
                                  session_id, diagnostics={"port": c2.port})
        except HostError as e:
            return SendResult(False, e.kind, e.detail, session_id, fallback)
    kind = "auth" if code in (401, 403) else ("api" if code else "not_running")
    return SendResult(False, kind, f"http={code} {_result_error(resp)}",
                      session_id, fallback, {"port": c.port})


def list_sessions(log: Callable[[str], None] = lambda _: None) -> SendResult:
    """For matching a target session by cwd.  session/search is disabled
    server-side; always use session/list."""
    try:
        c = connect(log=log)
    except HostError as e:
        return SendResult(False, e.kind, e.detail)
    code, resp = rpc(c.port, "session/list", {"_request": {}}, c.cookie)
    ok = code == 200 and _result_ok(resp)
    items: list[dict] = []
    value = _result_value(resp)
    if isinstance(value.get("items"), list):
        items = [x for x in value["items"] if isinstance(x, dict)]
    detail = json.dumps(resp, ensure_ascii=False)[:8000] if ok else f"http={code} {_result_error(resp)}"
    kind = "ok" if ok else ("auth" if code in (401, 403) else "api")
    return SendResult(ok, kind, detail,
                      diagnostics={"port": c.port, "items": items})


def model_catalog(log: Callable[[str], None] = lambda _: None) -> SendResult:
    """Read the Host's routable model catalog + per-model reasoning efforts (read-only)."""
    res = _call_rpc("models/catalog", {}, log)
    if not res.ok:
        return res
    value = res.diagnostics.get("value")
    return SendResult(
        True, "ok", "ok",
        diagnostics={"port": res.diagnostics.get("port"), "value": value if isinstance(value, dict) else {}},
    )


def _call_rpc(
    method: str, args: dict, log: Callable[[str], None] = lambda _: None
) -> SendResult:
    try:
        c = connect(log=log)
    except HostError as e:
        return SendResult(False, e.kind, e.detail)
    code, resp = rpc(c.port, method, args, c.cookie)
    if code in (401, 403):
        try:
            c2 = connect(force=True, log=log)
            code, resp = rpc(c2.port, method, args, c2.cookie)
            c = c2
        except HostError as e:
            return SendResult(False, e.kind, e.detail)
    if code == 200 and _result_ok(resp):
        value = _result_value(resp)
        return SendResult(True, "ok", "ok", diagnostics={"port": c.port, "value": value})
    kind = "auth" if code in (401, 403) else ("api" if code else "not_running")
    return SendResult(False, kind, f"http={code} {_result_error(resp)}", diagnostics={"port": c.port})


def create_session(cwd: str, log: Callable[[str], None] = lambda _: None) -> SendResult:
    """Create one dedicated desktop session bound to cwd (used by host mode)."""
    res = _call_rpc("session/create", {"request": {"cwd": cwd}}, log)
    if not res.ok:
        return res
    value = res.diagnostics.get("value") or {}
    sid = value.get("sessionId") if isinstance(value, dict) else None
    if not isinstance(sid, str) or not sid.strip():
        return SendResult(False, "api", "session/create returned no sessionId")
    return SendResult(True, "ok", "created", sid.strip(), diagnostics={"port": res.diagnostics.get("port")})


def rename_session(
    session_id: str, title: str, log: Callable[[str], None] = lambda _: None
) -> SendResult:
    res = _call_rpc("session/rename", {"request": {"sessionId": session_id, "title": title}}, log)
    if res.ok:
        return SendResult(True, "ok", "renamed", session_id, diagnostics={"port": res.diagnostics.get("port")})
    return SendResult(False, res.kind, res.detail, session_id, diagnostics=res.diagnostics)


def archive_session(
    session_id: str,
    *,
    stop_activity: bool = False,
    log: Callable[[str], None] = lambda _: None,
) -> SendResult:
    args = {"request": {"sessionId": session_id, "stopActivity": bool(stop_activity)}}
    res = _call_rpc("workspace/archiveSession", args, log)
    if res.ok:
        return SendResult(True, "ok", "archived", session_id, diagnostics={"port": res.diagnostics.get("port")})
    return SendResult(False, res.kind, res.detail, session_id, diagnostics=res.diagnostics)


def select_model(
    session_id: str,
    provider: str,
    model: str,
    reasoning_effort: str | None = None,
    log: Callable[[str], None] = lambda _: None,
) -> SendResult:
    """Set the Session-local provider/model/reasoning effort before prompting."""
    req: dict[str, Any] = {"sessionId": session_id, "provider": provider, "model": model}
    if reasoning_effort:
        req["reasoningEffort"] = reasoning_effort
    res = _call_rpc("session/selectModel", {"request": req}, log)
    if res.ok:
        value = res.diagnostics.get("value") or {}
        return SendResult(
            True, "ok", "selected", session_id,
            diagnostics={"port": res.diagnostics.get("port"), "selected": value.get("selected") if isinstance(value, dict) else None},
        )
    return SendResult(False, res.kind, res.detail, session_id, diagnostics=res.diagnostics)


def capture_baseline(
    session_id: str, log: Callable[[str], None] = lambda _: None
) -> dict[str, Any] | None:
    """Snapshot the passive session/state cursor BEFORE a host wake prompt is sent."""
    res = _call_rpc("session/state", {"request": {"sessionId": session_id}}, log)
    if not res.ok:
        return None
    value = res.diagnostics.get("value") or {}
    cursor = value.get("cursor") if isinstance(value, dict) else None
    if not isinstance(cursor, int) or isinstance(cursor, bool):
        return None
    queue = value.get("queue")
    return {
        "session_id": session_id,
        "cursor": cursor,
        "running": bool(value.get("running")),
        "active": bool(value.get("active")),
        "queue_len": len(queue) if isinstance(queue, list) else 0,
        "captured_at": int(time.time()),
    }


def check_turn_started(
    session_id: str,
    baseline: dict[str, Any] | None,
    log: Callable[[str], None] = lambda _: None,
) -> dict[str, Any]:
    """
    Host wake consumption evidence: a NEW `turn/start` durable log record after
    the pre-dispatch session/state cursor. `session/prompt` returning accepted
    is NOT consumption (provider failures can happen right after acceptance).
    """
    base: dict[str, Any] = {
        "strong": False,
        "weak": False,
        "strength": None,
        "evidence": "host_no_evidence",
        "baseline_cursor": None,
        "cursor_now": None,
        "running": None,
        "turn_start_seq": None,
    }
    baseline_cursor = None
    if isinstance(baseline, dict) and isinstance(baseline.get("cursor"), int) and not isinstance(baseline.get("cursor"), bool):
        baseline_cursor = int(baseline["cursor"])
    base["baseline_cursor"] = baseline_cursor
    if baseline_cursor is None:
        base["evidence"] = "host_baseline_missing"
        return base

    state_res = _call_rpc("session/state", {"request": {"sessionId": session_id}}, log)
    if not state_res.ok:
        base["evidence"] = "host_state_failed"
        base["detail"] = state_res.detail
        return base
    value = state_res.diagnostics.get("value") or {}
    cursor_now = value.get("cursor") if isinstance(value, dict) else None
    if not isinstance(cursor_now, int) or isinstance(cursor_now, bool):
        base["evidence"] = "host_state_failed"
        base["detail"] = "session/state returned no integer cursor"
        return base
    base["cursor_now"] = cursor_now
    base["running"] = bool(value.get("running"))
    if cursor_now <= baseline_cursor:
        base["evidence"] = "host_no_turn"
        return base

    # Walk durable session events backwards from the current cursor looking for a
    # turn/start committed AFTER the baseline cursor (equivalent to session/follow
    # durable frames; session/events is the cold-safe unary reader).
    before_seq: int | None = None
    for _page in range(20):
        req: dict[str, Any] = {
            "address": {"kind": "session", "sessionId": session_id},
            "throughSeq": cursor_now,
            "maxMessages": 200,
        }
        if before_seq is not None:
            req["beforeSeq"] = before_seq
        ev_res = _call_rpc("session/events", {"request": req}, log)
        if not ev_res.ok:
            base["evidence"] = "host_events_failed"
            base["detail"] = ev_res.detail
            return base
        ev_value = ev_res.diagnostics.get("value") or {}
        records = ev_value.get("records") if isinstance(ev_value, dict) else None
        if not isinstance(records, list):
            break
        turn_seqs: list[int] = []
        min_seq: int | None = None
        for rec in records:
            if not isinstance(rec, dict) or rec.get("type") != "event":
                continue
            event = rec.get("event")
            if not isinstance(event, dict):
                continue
            seq = event.get("seq")
            if isinstance(seq, int) and not isinstance(seq, bool):
                min_seq = seq if min_seq is None else min(min_seq, seq)
            if (
                event.get("type") == "turn/start"
                and isinstance(seq, int)
                and not isinstance(seq, bool)
                and seq > baseline_cursor
            ):
                turn_seqs.append(seq)
        if turn_seqs:
            base["strong"] = True
            base["strength"] = "strong"
            base["evidence"] = "host_turn_started"
            base["turn_start_seq"] = max(turn_seqs)
            return base
        has_more = bool(ev_value.get("hasMore")) if isinstance(ev_value, dict) else False
        if not has_more or min_seq is None or min_seq <= baseline_cursor:
            break
        before_seq = min_seq
    base["evidence"] = "host_no_turn_start"
    return base


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="DSH host adapter self-test")
    ap.add_argument("--probe", action="store_true")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--send", nargs=2, metavar=("SESSION_ID", "TEXT"))
    a = ap.parse_args()
    v = lambda s: print("  " + s)
    if a.probe:
        pids = host_pids()
        print("pids:", pids, "ports:", listen_ports(pids))
        try:
            print("secrets found:", len(load_secret_candidates()))
        except HostError as e:
            print("secrets:", e)
        try:
            print("conn:", connect(force=True, log=v))
        except HostError as e:
            print("connect failed:", e)
    elif a.list:
        print(list_sessions(log=v).to_json())
    elif a.send:
        print(send_prompt(a.send[0], a.send[1], log=v).to_json())
    else:
        ap.print_help()
