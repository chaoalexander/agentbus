from __future__ import annotations

import os
import re
from pathlib import Path

DEFAULT_HOME = Path.home() / ".agentbus"
REAPER_LABEL = "com.agentbus.reap"
REAPER_PLIST_PATH = Path.home() / "Library" / "LaunchAgents" / f"{REAPER_LABEL}.plist"
REAPER_INTERVAL_S = 30

DEFAULT_CODEX_CANDIDATES = (
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex",
)
DEFAULT_DSH_CANDIDATES = (
    "/usr/local/bin/dsh",
    "/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh",
)

DEFAULT_PROJECT_CONFIG = {
    "dsh_profile": "headless",
    "dsh_allowed_profiles": ["headless"],
    "dsh_permission_mode": "workspace-write",
    "dsh_approval_policy": "ask",
    "lease_s": 1800,
    "queue_timeout_s": 3600,
    "verify_timeout_s": 600,
    "planner_grace_s": 600,
    "max_auto_retries": 1,
    "codex_bin": None,
    "dsh_bin": None,
}

_DURATION_RE = re.compile(r"^\s*(\d+)\s*([smhSMH]?)\s*$")


def agentbus_home() -> Path:
    raw = os.environ.get("AGENTBUS_HOME")
    return Path(raw).expanduser().resolve() if raw else DEFAULT_HOME


def ensure_private_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    return path


def registry_db_path() -> Path:
    return ensure_private_dir(agentbus_home()) / "registry.sqlite"


def project_dir(project_id: str) -> Path:
    return ensure_private_dir(agentbus_home() / "projects" / project_id)


def project_db_path(project_id: str) -> Path:
    return project_dir(project_id) / "bus.sqlite"


def project_logs_dir(project_id: str) -> Path:
    return ensure_private_dir(project_dir(project_id) / "logs")


def project_prompts_dir(project_id: str) -> Path:
    return ensure_private_dir(project_dir(project_id) / "prompts")


def project_reap_lock_path(project_id: str) -> Path:
    return project_dir(project_id) / "reap.lock"


def parse_duration(value: str | int) -> int:
    if isinstance(value, int):
        if value <= 0:
            raise ValueError(f"duration must be positive, got {value}")
        return value
    m = _DURATION_RE.match(value)
    if not m:
        raise ValueError(f"invalid duration {value!r}; expected e.g. 90, 30m, 2h")
    amount = int(m.group(1))
    unit = m.group(2).lower()
    multiplier = {"": 1, "s": 1, "m": 60, "h": 3600}[unit]
    seconds = amount * multiplier
    if seconds <= 0:
        raise ValueError(f"duration must be positive, got {value!r}")
    return seconds


def write_private_file(path: Path, content: str) -> Path:
    ensure_private_dir(path.parent)
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    os.replace(tmp, path)
    return path
