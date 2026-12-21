from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class GitLocation:
    git_common_dir: Path
    toplevel: Path
    main_root: Path


@dataclass(frozen=True)
class GitSnapshot:
    head_sha: str | None
    dirty_count: int
    status_short: str
    porcelain: str = ""


def _run_git(cwd: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(cwd),
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )


def resolve_git_location(cwd: Path) -> GitLocation | None:
    """Resolve git-common-dir and toplevel from cwd. Returns None outside a git repo."""
    common = _run_git(cwd, ["rev-parse", "--git-common-dir"])
    if common.returncode != 0:
        return None
    raw_common = common.stdout.strip()
    if not raw_common:
        return None
    common_path = Path(raw_common)
    if not common_path.is_absolute():
        common_path = (cwd / common_path).resolve()
    else:
        common_path = common_path.resolve()

    top = _run_git(cwd, ["rev-parse", "--show-toplevel"])
    toplevel = Path(top.stdout.strip()).resolve() if top.returncode == 0 and top.stdout.strip() else cwd.resolve()

    if common_path.name == ".git":
        main_root = common_path.parent
    else:
        main_root = toplevel
    return GitLocation(git_common_dir=common_path, toplevel=toplevel, main_root=main_root)


def snapshot_git(cwd: Path) -> GitSnapshot:
    """Capture HEAD SHA + full `status --porcelain` snapshot for evidence and retry safety."""
    head = _run_git(cwd, ["rev-parse", "--short=12", "HEAD"])
    head_sha = head.stdout.strip() if head.returncode == 0 and head.stdout.strip() else None

    st = _run_git(cwd, ["status", "--porcelain"])
    if st.returncode != 0:
        return GitSnapshot(head_sha=head_sha, dirty_count=0, status_short="", porcelain="")
    lines = [ln for ln in st.stdout.splitlines() if ln.strip()]
    short = "\n".join(lines[:20])
    if len(lines) > 20:
        short += f"\n... (+{len(lines) - 20} more)"
    return GitSnapshot(
        head_sha=head_sha,
        dirty_count=len(lines),
        status_short=short,
        porcelain=st.stdout,
    )
