from __future__ import annotations

import os
import shutil
from pathlib import Path

# System-wide (never user-specific) fallbacks for CLIs that are commonly shipped
# inside desktop app bundles without being symlinked onto PATH on macOS.
KNOWN_BINARY_FALLBACKS: dict[str, tuple[str, ...]] = {
    "codex": ("/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex",),
    "dsh": ("/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh",),
}


def is_executable_file(path: str | Path) -> bool:
    p = Path(path).expanduser()
    return p.is_file() and os.access(p, os.X_OK)


def _explicit_candidate(raw: str) -> str:
    raw = raw.strip()
    if os.sep not in raw and not raw.startswith("~"):
        found = shutil.which(raw)
        if found:
            return found
    return str(Path(raw).expanduser())


def iter_binary_candidates(
    bin_spec: str,
    *,
    env_var: str | None = None,
    project_override: str | None = None,
    base_dir: Path | None = None,
) -> tuple[list[str], bool]:
    """
    Runtime path discovery for an adapter binary.

    Precedence:
      1. environment override (fail closed on that binary, never silently switch)
      2. project config override (fail closed)
      3. path-like adapter `bin` from agents.toml (absolute or relative to config dir)
      4. PATH lookup of the bare command name
      5. known system app-bundle fallbacks

    Returns (ordered_candidates, explicit_only). When explicit_only is True only
    the supplied candidates may be considered.
    """
    explicit = os.environ.get(env_var) if env_var else None
    if explicit:
        return [_explicit_candidate(explicit)], True
    if project_override:
        return [_explicit_candidate(project_override)], True

    spec = (bin_spec or "").strip()
    if not spec:
        return [], False
    if os.sep in spec or spec.startswith("~"):
        p = Path(spec).expanduser()
        if not p.is_absolute() and base_dir is not None:
            p = Path(base_dir) / p
        return [str(p)], True

    candidates: list[str] = []
    which = shutil.which(spec)
    if which:
        candidates.append(which)
    for raw in KNOWN_BINARY_FALLBACKS.get(spec, ()):
        if raw not in candidates:
            candidates.append(raw)
    return candidates, False


def resolve_binary(
    bin_spec: str,
    *,
    env_var: str | None = None,
    project_override: str | None = None,
    base_dir: Path | None = None,
) -> tuple[str | None, list[str]]:
    """Return (first_executable_candidate_or_None, diagnostic_notes)."""
    candidates, _explicit = iter_binary_candidates(
        bin_spec,
        env_var=env_var,
        project_override=project_override,
        base_dir=base_dir,
    )
    notes: list[str] = []
    for cand in candidates:
        if is_executable_file(cand):
            return cand, notes
        notes.append(f"{cand}: not executable")
    return None, notes
