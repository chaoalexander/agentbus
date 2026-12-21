from __future__ import annotations

import os
import re
import string
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

from .config import agentbus_home

_AGENT_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")

SUPPORTED_AGENT_MODES = ("pull", "spawn", "host")
SUPPORTED_SPAWN_KINDS = ("dsh-headless",)
SUPPORTED_SEND_KINDS = ("codex-queue", "dsh-host")

_SPAWN_FIELDS = frozenset(
    {"profile", "permission_mode", "approval_policy", "project_root", "git_common_dir", "session_id"}
)
_SEND_FIELDS = frozenset(
    {"session_id", "message", "cwd", "project_id", "run_id", "attempt_id", "dedupe_key", "status"}
)
_CWD_FIELDS = frozenset({"cwd"})

# Built-in declarative adapter definitions, used when no agents.toml exists.
# Every entry is per-agent:
#   mode  = how this agent is normally driven: "pull" (default) or "spawn"
#   spawn = optional headless worker launcher capability (missing => spawn degrades to pull)
#   send  = optional message delivery capability (missing => wakes degrade to notification + paste text)
BUILTIN_AGENTS_TOML = """\
version = 1

[agents.codex]
mode = "pull"

[agents.codex.send]
kind = "codex-queue"
bin = "codex"
args = ["queue", "--thread", "{session_id}", "--message", "{message}", "--resume"]
cwd_args = ["-C", "{cwd}"]
probe_args = ["queue", "--help"]
probe_require = ["--thread", "--resume"]

[agents.dsh]
mode = "pull"

[agents.dsh.spawn]
kind = "dsh-headless"
bin = "dsh"
args = [
  "--profile", "{profile}",
  "--json",
  "--permission-mode", "{permission_mode}",
  "--approval-policy", "{approval_policy}",
  "--add-dir", "{project_root}",
  "-",
]

[agents.dsh.send]
kind = "dsh-host"
"""


class AgentsConfigError(RuntimeError):
    """Raised when agents.toml is missing when explicitly requested or invalid."""


@dataclass(frozen=True)
class SpawnAdapter:
    kind: str
    bin: str
    args: tuple[str, ...]


@dataclass(frozen=True)
class SendAdapter:
    kind: str
    bin: str
    args: tuple[str, ...]
    cwd_args: tuple[str, ...] = ()
    probe_args: tuple[str, ...] = ()
    probe_require: tuple[str, ...] = ()


@dataclass(frozen=True)
class AgentSpec:
    agent_id: str
    mode: str
    spawn: SpawnAdapter | None
    send: SendAdapter | None

    def summary(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "spawn": self.spawn.kind if self.spawn else None,
            "send": self.send.kind if self.send else None,
        }


@dataclass(frozen=True)
class AgentsConfig:
    source: str
    base_dir: Path | None
    agents: dict[str, AgentSpec]

    def get(self, agent_id: str) -> AgentSpec | None:
        return self.agents.get(agent_id)

    def supported_targets(self) -> list[str]:
        return ["pull", *sorted(self.agents)]


def agents_config_path() -> Path:
    raw = os.environ.get("AGENTBUS_AGENTS_TOML")
    if raw:
        return Path(raw).expanduser()
    return agentbus_home() / "agents.toml"


def _expect_str(value: Any, where: str, source: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise AgentsConfigError(f"{source}: {where} must be a non-empty string")
    return value.strip()


def _expect_str_list(value: Any, where: str, source: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise AgentsConfigError(f"{source}: {where} must be a list of strings")
    return tuple(value)


def _check_placeholders(template: Sequence[str], allowed: frozenset[str], where: str, source: str) -> None:
    formatter = string.Formatter()
    for item in template:
        try:
            parsed = list(formatter.parse(item))
        except ValueError as exc:
            raise AgentsConfigError(f"{source}: invalid template {item!r} in {where}: {exc}") from exc
        for _literal, field, spec, conversion in parsed:
            if field is None:
                continue
            root = field.split(".", 1)[0].split("[", 1)[0]
            if root not in allowed:
                raise AgentsConfigError(
                    f"{source}: unknown placeholder '{{{field}}}' in {where}; allowed: {', '.join(sorted(allowed))}"
                )
            if spec or conversion:
                raise AgentsConfigError(
                    f"{source}: format specs/conversions are not supported in {where}: {item!r}"
                )


def _reject_unknown_keys(table: dict[str, Any], allowed: set[str], where: str, source: str) -> None:
    unknown = sorted(set(table) - allowed)
    if unknown:
        raise AgentsConfigError(f"{source}: unknown key(s) in {where}: {', '.join(unknown)}")


def _parse_spawn(table: Any, where: str, source: str) -> SpawnAdapter:
    if not isinstance(table, dict):
        raise AgentsConfigError(f"{source}: {where} must be a table")
    _reject_unknown_keys(table, {"kind", "bin", "args"}, where, source)
    kind = _expect_str(table.get("kind"), f"{where}.kind", source)
    if kind not in SUPPORTED_SPAWN_KINDS:
        raise AgentsConfigError(
            f"{source}: {where}.kind {kind!r} is not supported; supported: {', '.join(SUPPORTED_SPAWN_KINDS)}"
        )
    bin_spec = _expect_str(table.get("bin"), f"{where}.bin", source)
    args = _expect_str_list(table.get("args"), f"{where}.args", source)
    _check_placeholders(args, _SPAWN_FIELDS, f"{where}.args", source)
    return SpawnAdapter(kind=kind, bin=bin_spec, args=args)


def _parse_send(table: Any, where: str, source: str) -> SendAdapter:
    if not isinstance(table, dict):
        raise AgentsConfigError(f"{source}: {where} must be a table")
    _reject_unknown_keys(table, {"kind", "bin", "args", "cwd_args", "probe_args", "probe_require"}, where, source)
    kind = _expect_str(table.get("kind"), f"{where}.kind", source)
    if kind not in SUPPORTED_SEND_KINDS:
        raise AgentsConfigError(
            f"{source}: {where}.kind {kind!r} is not supported; supported: {', '.join(SUPPORTED_SEND_KINDS)}"
        )
    if kind == "codex-queue":
        bin_spec = _expect_str(table.get("bin"), f"{where}.bin", source)
        args = _expect_str_list(table.get("args"), f"{where}.args", source)
    else:
        raw_bin = table.get("bin", "")
        if not isinstance(raw_bin, str):
            raise AgentsConfigError(f"{source}: {where}.bin must be a string")
        bin_spec = raw_bin.strip()
        args = _expect_str_list(table.get("args", []), f"{where}.args", source)
    cwd_args = _expect_str_list(table.get("cwd_args", []), f"{where}.cwd_args", source)
    probe_args = _expect_str_list(table.get("probe_args", []), f"{where}.probe_args", source)
    probe_require = _expect_str_list(table.get("probe_require", []), f"{where}.probe_require", source)
    _check_placeholders(args, _SEND_FIELDS, f"{where}.args", source)
    _check_placeholders(cwd_args, _CWD_FIELDS, f"{where}.cwd_args", source)
    return SendAdapter(
        kind=kind,
        bin=bin_spec,
        args=args,
        cwd_args=cwd_args,
        probe_args=probe_args,
        probe_require=probe_require,
    )


def parse_agents_toml(text: str, *, source: str, base_dir: Path | None = None) -> AgentsConfig:
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise AgentsConfigError(f"{source}: invalid TOML: {exc}") from exc
    if not isinstance(raw, dict):
        raise AgentsConfigError(f"{source}: top-level TOML must be a table")
    _reject_unknown_keys(raw, {"version", "agents"}, "top-level", source)
    version = raw.get("version", 1)
    if version != 1:
        raise AgentsConfigError(f"{source}: unsupported agents config version {version!r} (expected 1)")
    agents_raw = raw.get("agents", {})
    if not isinstance(agents_raw, dict):
        raise AgentsConfigError(f"{source}: [agents] must be a table")

    agents: dict[str, AgentSpec] = {}
    for agent_id, entry in agents_raw.items():
        where = f"agents.{agent_id}"
        if not _AGENT_ID_RE.match(agent_id):
            raise AgentsConfigError(f"{source}: invalid agent id {agent_id!r} (use lowercase letters, digits, _ or -)")
        if agent_id == "pull":
            raise AgentsConfigError(f"{source}: agent id 'pull' is reserved for manual pull mode")
        if not isinstance(entry, dict):
            raise AgentsConfigError(f"{source}: {where} must be a table")
        _reject_unknown_keys(entry, {"mode", "spawn", "send"}, where, source)
        mode = entry.get("mode", "pull")
        if not isinstance(mode, str) or mode.strip().lower() not in SUPPORTED_AGENT_MODES:
            raise AgentsConfigError(
                f"{source}: {where}.mode {mode!r} is not supported; supported: {', '.join(SUPPORTED_AGENT_MODES)}"
            )
        spawn = _parse_spawn(entry["spawn"], f"{where}.spawn", source) if "spawn" in entry else None
        send = _parse_send(entry["send"], f"{where}.send", source) if "send" in entry else None
        agents[agent_id] = AgentSpec(agent_id=agent_id, mode=mode.strip().lower(), spawn=spawn, send=send)
    return AgentsConfig(source=source, base_dir=base_dir, agents=agents)


def load_agents_config() -> AgentsConfig:
    env_raw = os.environ.get("AGENTBUS_AGENTS_TOML")
    path = agents_config_path()
    if env_raw:
        if not path.is_file():
            raise AgentsConfigError(f"AGENTBUS_AGENTS_TOML points to a missing file: {path}")
    elif not path.is_file():
        return parse_agents_toml(BUILTIN_AGENTS_TOML, source="builtin", base_dir=None)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise AgentsConfigError(f"failed to read agents config {path}: {exc}") from exc
    return parse_agents_toml(text, source=str(path), base_dir=path.parent)


class _StrictMap(dict[str, str]):
    def __missing__(self, key: str) -> str:
        raise AgentsConfigError(f"missing template value for placeholder '{{{key}}}'")


def render_argv(template: Sequence[str], values: dict[str, Any]) -> list[str]:
    mapping = _StrictMap({k: ("" if v is None else str(v)) for k, v in values.items()})
    return [item.format_map(mapping) for item in template]
