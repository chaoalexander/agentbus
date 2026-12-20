from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import DEFAULT_PROJECT_CONFIG, registry_db_path
from .gitinfo import resolve_git_location

_PROJECT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")

_REGISTRY_SCHEMA = """
CREATE TABLE IF NOT EXISTS projects (
  project_id     TEXT PRIMARY KEY,
  git_common_dir TEXT NOT NULL UNIQUE,
  root_path      TEXT NOT NULL,
  config_json    TEXT NOT NULL DEFAULT '{}',
  created_at     INTEGER NOT NULL,
  updated_at     INTEGER NOT NULL
);
"""


class ProjectError(RuntimeError):
    """Raised when project registration or fail-closed resolution fails."""


@dataclass(frozen=True)
class ProjectRecord:
    project_id: str
    git_common_dir: Path
    root_path: Path
    config: dict[str, Any]
    created_at: int
    updated_at: int


def _connect_registry() -> sqlite3.Connection:
    path = registry_db_path()
    last_err: Exception | None = None
    for attempt in range(20):
        conn = sqlite3.connect(str(path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(_REGISTRY_SCHEMA)
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
            return conn
        except sqlite3.OperationalError as exc:
            conn.close()
            last_err = exc
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
    raise ProjectError(f"failed to open registry database at {path}: {last_err}")


def normalize_project_id(raw: str) -> str:
    slug = raw.strip().lower()
    slug = re.sub(r"[^a-z0-9_-]+", "-", slug).strip("-_")
    if not slug:
        raise ProjectError(f"cannot derive valid project id from {raw!r}")
    slug = slug[:32].rstrip("-_")
    if not _PROJECT_ID_RE.match(slug):
        raise ProjectError(f"invalid project id {slug!r}; must match {_PROJECT_ID_RE.pattern}")
    return slug


def _row_to_project(row: sqlite3.Row) -> ProjectRecord:
    raw_cfg = json.loads(row["config_json"] or "{}")
    merged = dict(DEFAULT_PROJECT_CONFIG)
    merged.update(raw_cfg)
    return ProjectRecord(
        project_id=row["project_id"],
        git_common_dir=Path(row["git_common_dir"]),
        root_path=Path(row["root_path"]),
        config=merged,
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def register_project(
    cwd: Path,
    project_id: str | None = None,
    config_overrides: dict[str, Any] | None = None,
) -> tuple[ProjectRecord, bool]:
    """Register the git repository containing cwd. Returns (record, created)."""
    loc = resolve_git_location(cwd)
    if loc is None:
        raise ProjectError(
            f"{cwd} is not inside a git repository; agentbus identifies projects by git-common-dir (fail-closed)"
        )
    common_str = str(loc.git_common_dir)
    root_str = str(loc.main_root)
    now = int(time.time())

    conn = _connect_registry()
    try:
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute(
            "SELECT * FROM projects WHERE git_common_dir = ?", (common_str,)
        ).fetchone()
        if existing is not None:
            if project_id is not None:
                wanted = normalize_project_id(project_id)
                if wanted != existing["project_id"]:
                    conn.execute("ROLLBACK")
                    raise ProjectError(
                        f"repository {common_str} is already registered as '{existing['project_id']}' "
                        f"(cannot re-register as '{wanted}')"
                    )
            cfg = json.loads(existing["config_json"] or "{}")
            if config_overrides:
                cfg.update(config_overrides)
                conn.execute(
                    "UPDATE projects SET root_path = ?, config_json = ?, updated_at = ? WHERE project_id = ?",
                    (root_str, json.dumps(cfg, sort_keys=True), now, existing["project_id"]),
                )
            row = conn.execute(
                "SELECT * FROM projects WHERE project_id = ?", (existing["project_id"],)
            ).fetchone()
            conn.execute("COMMIT")
            return _row_to_project(row), False

        slug = normalize_project_id(project_id if project_id is not None else loc.main_root.name)
        clash = conn.execute(
            "SELECT * FROM projects WHERE project_id = ?", (slug,)
        ).fetchone()
        if clash is not None:
            conn.execute("ROLLBACK")
            raise ProjectError(
                f"project id '{slug}' is already bound to {clash['git_common_dir']}; "
                "pass an explicit alias to `agentbus init <alias>`"
            )

        cfg = dict(DEFAULT_PROJECT_CONFIG)
        if config_overrides:
            cfg.update(config_overrides)
        conn.execute(
            "INSERT INTO projects (project_id, git_common_dir, root_path, config_json, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (slug, common_str, root_str, json.dumps(cfg, sort_keys=True), now, now),
        )
        row = conn.execute("SELECT * FROM projects WHERE project_id = ?", (slug,)).fetchone()
        conn.execute("COMMIT")
        return _row_to_project(row), True
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def get_project(project_id: str) -> ProjectRecord | None:
    conn = _connect_registry()
    try:
        row = conn.execute(
            "SELECT * FROM projects WHERE project_id = ?", (project_id,)
        ).fetchone()
        return _row_to_project(row) if row is not None else None
    finally:
        conn.close()


def list_projects() -> list[ProjectRecord]:
    conn = _connect_registry()
    try:
        rows = conn.execute("SELECT * FROM projects ORDER BY project_id ASC").fetchall()
        return [_row_to_project(r) for r in rows]
    finally:
        conn.close()


def resolve_project(cwd: Path, explicit_project: str | None = None) -> ProjectRecord:
    """Resolve current project strictly (fail-closed on any ambiguity or unregistered dir)."""
    chosen = explicit_project or os.environ.get("AGENTBUS_PROJECT")
    if chosen:
        proj = get_project(chosen.strip())
        if proj is None:
            raise ProjectError(
                f"project '{chosen}' is not registered in {registry_db_path()} (fail-closed)"
            )
        return proj

    loc = resolve_git_location(cwd)
    if loc is None:
        raise ProjectError(
            f"{cwd} is not inside a git repository and neither --project nor AGENTBUS_PROJECT is set (fail-closed)"
        )
    common_str = str(loc.git_common_dir)
    conn = _connect_registry()
    try:
        row = conn.execute(
            "SELECT * FROM projects WHERE git_common_dir = ?", (common_str,)
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        raise ProjectError(
            f"git repository {loc.main_root} ({common_str}) is not registered; run `agentbus init` first (fail-closed)"
        )
    return _row_to_project(row)
