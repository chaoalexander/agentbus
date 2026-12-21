from __future__ import annotations

import os
import re
from pathlib import Path

BEGIN_MARK = "<!-- agentbus:begin -->"
END_MARK = "<!-- agentbus:end -->"
_BLOCK_RE = re.compile(re.escape(BEGIN_MARK) + r".*?" + re.escape(END_MARK), re.DOTALL)

BLOCK = "\n".join(
    [
        BEGIN_MARK,
        "## agentbus",
        "- Dispatch: `agentbus dispatch --to <agent> --prompt-file task.md` (caller is auto-detected via `CODEX_THREAD_ID`; no explicit caller flag).",
        "- On `[ACTION_REQUIRED]`, finish by RUNNING one `next_action` command (`agentbus accept` / `reject` / `dispatch`); prose-only replies do not clear `WAITING_PLANNER`.",
        "- Worker: run the exact `agentbus done --token <TOKEN> ...` from the prompt/claim contract; never guess the active attempt.",
        "- DSH options: `agentbus dsh-options --json` lists models/efforts and working directories; spawn prefers `dshx` then headless.",
        "- Never run `agentbus ls --watch` from an agent (it blocks your turn); humans only.",
        END_MARK,
    ]
)


def agent_rules_path(repo_root: Path) -> Path:
    return Path(repo_root) / "AGENTS.md"


def has_agent_rules(repo_root: Path) -> bool:
    path = agent_rules_path(repo_root)
    if not path.is_file():
        return False
    try:
        return _BLOCK_RE.search(path.read_text(encoding="utf-8")) is not None
    except OSError:
        return False


def install_agent_rules(repo_root: Path) -> dict[str, object]:
    """Idempotently install/update the marked block in <repo>/AGENTS.md."""
    path = agent_rules_path(repo_root)
    existed = path.exists()
    old = path.read_text(encoding="utf-8") if existed else ""
    matches = list(_BLOCK_RE.finditer(old))
    if matches:
        seen = 0

        def _replace(_match: re.Match[str]) -> str:
            nonlocal seen
            seen += 1
            return BLOCK if seen == 1 else ""

        new = _BLOCK_RE.sub(_replace, old)
        if not new.endswith("\n"):
            new += "\n"
    else:
        if BEGIN_MARK in old or END_MARK in old:
            raise ValueError(f"malformed existing agentbus block in {path} (fail-closed)")
        prefix = old.rstrip() + "\n\n" if old.strip() else ""
        new = prefix + BLOCK + "\n"
    if existed and new == old:
        return {"path": str(path), "status": "unchanged", "lines": len(BLOCK.splitlines())}
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    mode = path.stat().st_mode & 0o777 if existed else 0o644
    try:
        fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(new)
            os.chmod(str(tmp), mode)
        except Exception:
            raise
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
    return {
        "path": str(path),
        "status": "updated" if existed else "created",
        "lines": len(BLOCK.splitlines()),
    }
