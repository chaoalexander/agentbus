from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Iterator


def dsh_home() -> Path:
    raw = os.environ.get("DSH_HOME")
    return Path(raw).expanduser() if raw else Path.home() / ".dsh"


def _session_dirs(session_id: str, home: Path | None) -> list[Path]:
    base = (home if home is not None else dsh_home()) / "sessions"
    if not session_id or not base.is_dir():
        return []
    try:
        entries = list(base.iterdir())
    except OSError:
        return []
    dirs: list[Path] = []
    for entry in entries:
        if not entry.is_dir():
            continue
        cand = entry / session_id
        if cand.is_dir():
            dirs.append(cand)
    return sorted(dirs)


def _log_lines(log_path: Path) -> Iterator[str]:
    name = log_path.name
    if name.endswith(".zstd") or name.endswith(".zst"):
        exe = shutil.which("zstd")
        if not exe:
            raise RuntimeError(f"cannot inspect compressed session log {log_path}: zstd binary not found")
        res = subprocess.run(
            [exe, "-dc", str(log_path)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"failed to decompress {log_path}: {(res.stderr or res.stdout).strip()[:200]}"
            )
        text = res.stdout
    else:
        text = log_path.read_text(encoding="utf-8", errors="replace")
    yield from text.splitlines()


def find_agent_preset_event(session_id: str, *, home: Path | None = None) -> dict | None:
    """
    Inspect local DSH session logs under $DSH_HOME/sessions/*/<session_id>/ for an
    `agent-preset/selected` event.

    - Opening a session without sending a message records nothing -> returns None.
    - Sending a message from the GUI or Host API appends `agent-preset/selected`;
      from then on the one-shot headless runner permanently refuses that session
      (the one-way session ownership gate).
    Raises RuntimeError when a session directory exists but its logs cannot be
    read, so callers fail closed.
    """
    for sdir in _session_dirs(session_id, home):
        try:
            logs = sorted(
                p
                for p in sdir.iterdir()
                if p.is_file() and p.name.startswith("session") and "jsonl" in p.name
            )
        except OSError as exc:
            raise RuntimeError(f"cannot list session dir {sdir}: {exc}") from exc
        for log in logs:
            for line in _log_lines(log):
                s = line.strip()
                if not s.startswith("{"):
                    continue
                try:
                    obj = json.loads(s)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, dict) and obj.get("type") == "agent-preset/selected":
                    data = obj.get("data") if isinstance(obj.get("data"), dict) else {}
                    return {
                        "type": "agent-preset/selected",
                        "seq": obj.get("seq"),
                        "time": obj.get("time"),
                        "agentPreset": data.get("agentPreset"),
                        "log": str(log),
                    }
    return None
