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
            # The registry is a low-contention lookup database; WAL is not needed here and
            # is actively harmful for sandboxed sessions (e.g. a DSH workspace-write worker
            # that can read ~/.agentbus but not write it): a WAL database cannot be opened
            # while SQLite must still create the -shm/-wal index files, so every read fails
            # with "unable to open database file". DELETE (rollback journal) needs no
            # directory writes for reads; the busy_timeout + retry loop above covers the
            # rare init-time write races, and connecting normalizes legacy WAL registries.
            conn.execute("PRAGMA journal_mode=DELETE")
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


PROJECT_MARKER_NAME = "agentbus.json"


def project_marker_path(git_common_dir: Path) -> Path:
    return Path(git_common_dir) / PROJECT_MARKER_NAME


def read_project_marker(git_common_dir: Path) -> dict[str, Any] | None:
    path = project_marker_path(git_common_dir)
    if not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ProjectError(f"invalid project marker {path}: {exc} (fail-closed)") from exc
    if not isinstance(raw, dict) or not isinstance(raw.get("project_id"), str) or not raw["project_id"].strip():
        raise ProjectError(f"invalid project marker {path}: missing project_id (fail-closed)")
    return raw


def _write_project_marker(proj: ProjectRecord) -> None:
    path = project_marker_path(proj.git_common_dir)
    data = {
        "version": 1,
        "project_id": proj.project_id,
        "root_path": str(proj.root_path),
        "config": proj.config,
        "created_at": proj.created_at,
        "updated_at": proj.updated_at,
    }
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, ensure_ascii=False, sort_keys=True, indent=2)
            fh.write("\n")
        os.replace(tmp, path)
    except OSError as exc:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise ProjectError(f"failed to write project marker {path}: {exc}") from exc


def _project_from_marker(git_common_dir: Path, marker: dict[str, Any]) -> ProjectRecord:
    raw_cfg = marker.get("config") if isinstance(marker.get("config"), dict) else {}
    merged = dict(DEFAULT_PROJECT_CONFIG)
    merged.update(raw_cfg)
    now = int(time.time())
    return ProjectRecord(
        project_id=str(marker["project_id"]).strip(),
        git_common_dir=Path(git_common_dir),
        root_path=Path(str(marker.get("root_path") or Path(git_common_dir).parent)),
        config=merged,
        created_at=int(marker.get("created_at") or now),
        updated_at=int(marker.get("updated_at") or now),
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
            proj = _row_to_project(row)
            _write_project_marker(proj)
            return proj, False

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
        proj = _row_to_project(row)
        _write_project_marker(proj)
        return proj, True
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
    """Resolve project from cwd + <git-common-dir>/agentbus.json marker (no global registry read)."""
    loc = resolve_git_location(cwd)
    marker = read_project_marker(loc.git_common_dir) if loc is not None else None
    chosen_raw = explicit_project or os.environ.get("AGENTBUS_PROJECT")
    if chosen_raw:
        chosen = chosen_raw.strip()
        if marker is not None and marker["project_id"] == chosen:
            assert loc is not None
            return _project_from_marker(loc.git_common_dir, marker)
        proj = get_project(chosen)
        if proj is None:
            raise ProjectError(
                f"project '{chosen}' is not registered in {registry_db_path()} (fail-closed)"
            )
        return proj

    if loc is None:
        raise ProjectError(
            f"{cwd} is not inside a git repository and neither --project nor AGENTBUS_PROJECT is set (fail-closed)"
        )
    if marker is None:
        raise ProjectError(
            f"git repository {loc.main_root} ({loc.git_common_dir}) is not initialized "
            "(missing .git/agentbus.json marker); run `agentbus init` first (fail-closed)"
        )
    return _project_from_marker(loc.git_common_dir, marker)
