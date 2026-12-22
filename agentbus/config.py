from __future__ import annotations

import os
import re
from pathlib import Path

DEFAULT_HOME = Path.home() / ".agentbus"
REAPER_LABEL = "com.agentbus.reap"
REAPER_PLIST_PATH = Path.home() / "Library" / "LaunchAgents" / f"{REAPER_LABEL}.plist"
REAPER_INTERVAL_S = 30

DEFAULT_DSH_PROVIDER = "opencode-go"
DEFAULT_DSH_MODEL_ID = "deepseek-v4.1-flash"
DEFAULT_DSH_MODEL = f"{DEFAULT_DSH_PROVIDER}/{DEFAULT_DSH_MODEL_ID}"
DEFAULT_DSH_REASONING_EFFORT = "high"
REASONING_EFFORT_CHOICES = ("off", "minimal", "low", "medium", "high", "xhigh", "max")
_MODEL_PART_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def split_dsh_model(spec: str) -> tuple[str, str]:
    """Parse 'provider/model' (bare model uses the default provider) and validate safe tokens."""
    text = (spec or "").strip()
    if "/" in text:
        provider, model = text.split("/", 1)
    else:
        provider, model = DEFAULT_DSH_PROVIDER, text
    provider, model = provider.strip(), model.strip()
    if not provider or not model or not _MODEL_PART_RE.match(provider) or not _MODEL_PART_RE.match(model):
        raise ValueError(
            f"invalid DSH model {spec!r}; expected provider/model (e.g. {DEFAULT_DSH_MODEL})"
        )
    return provider, model

def run_work_dir(proj_root: Path, run_row) -> Path:
    """Resolve a run's task working directory (falls back to the project root)."""
    try:
        raw = run_row["work_dir"]
    except (KeyError, IndexError, TypeError):
        raw = None
    if raw:
        return Path(str(raw))
    return Path(proj_root)


DEFAULT_PROJECT_CONFIG = {
    "dsh_profile": "headless",
    "dsh_allowed_profiles": ["headless"],
    "dsh_permission_mode": "workspace-write",
    "dsh_approval_policy": "ask",
    "dsh_model": DEFAULT_DSH_MODEL,
    "dsh_reasoning_effort": DEFAULT_DSH_REASONING_EFFORT,
    "lease_s": 1800,
    "queue_timeout_s": 3600,
    "verify_timeout_s": 600,
    "planner_grace_s": 600,
    "max_auto_retries": 1,
    "codex_bin": None,
    "dsh_bin": None,
    "dshx_bin": None,
    "work_dir": None,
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
