from __future__ import annotations

import argparse
import os
import time
from pathlib import Path
from typing import Any

from ..adapters import dsh_exec, dsh_host
from ..config import (
    DEFAULT_DSH_MODEL,
    DEFAULT_DSH_REASONING_EFFORT,
    REASONING_EFFORT_CHOICES,
    split_dsh_model,
)
from ..explain import _print_json
from ..registry import resolve_project


def _normalize_models(value: dict[str, Any]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    groups = value.get("groups")
    if not isinstance(groups, list):
        return out
    for group in groups:
        if not isinstance(group, dict):
            continue
        provider = str(group.get("id") or "").strip()
        provider_name = group.get("name") if isinstance(group.get("name"), str) else provider
        models = group.get("models")
        if not provider or not isinstance(models, list):
            continue
        for model in models:
            if not isinstance(model, dict):
                continue
            model_id = str(model.get("id") or "").strip()
            if not model_id:
                continue
            reasoning = model.get("reasoning") if isinstance(model.get("reasoning"), dict) else {}
            efforts_raw = reasoning.get("efforts") if isinstance(reasoning.get("efforts"), list) else []
            reasoning_efforts: list[dict[str, Any]] = []
            for effort in efforts_raw:
                if not isinstance(effort, dict):
                    continue
                eff_id = str(effort.get("id") or "").strip()
                if not eff_id:
                    continue
                item: dict[str, Any] = {"id": eff_id}
                if isinstance(effort.get("name"), str):
                    item["name"] = effort["name"]
                if isinstance(effort.get("description"), str):
                    item["description"] = effort["description"]
                reasoning_efforts.append(item)
            entry: dict[str, Any] = {
                "id": f"{provider}/{model_id}",
                "provider": provider,
                "provider_name": provider_name,
                "model": model_id,
                "name": model.get("name") if isinstance(model.get("name"), str) else model_id,
                "efforts": [item["id"] for item in reasoning_efforts],
                "reasoning_efforts": reasoning_efforts,
                "default_effort": reasoning.get("defaultEffort"),
            }
            if isinstance(model.get("description"), str):
                entry["description"] = model["description"]
            if isinstance(model.get("badge"), dict):
                entry["badge"] = model["badge"]
            out.append(entry)
    return out


def _cmd_dsh_options(args: argparse.Namespace) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    raw_model = str(proj.config.get("dsh_model") or DEFAULT_DSH_MODEL)
    try:
        provider, model_id = split_dsh_model(raw_model)
        default_model = f"{provider}/{model_id}"
    except ValueError:
        default_model = raw_model
    default_effort = str(
        proj.config.get("dsh_reasoning_effort") or DEFAULT_DSH_REASONING_EFFORT
    ).strip().lower()
    warnings: list[str] = []

    catalog_res = dsh_host.model_catalog()
    models: list[dict[str, Any]] = []
    catalog_default: Any = None
    routable: list[str] = []
    catalog_error: str | None = None
    if catalog_res.ok:
        value = (catalog_res.diagnostics or {}).get("value")
        value = value if isinstance(value, dict) else {}
        catalog_default = value.get("default")
        raw_routable = value.get("routableProviders")
        if isinstance(raw_routable, list):
            routable = [str(x) for x in raw_routable]
        models = _normalize_models(value)
    else:
        catalog_error = f"{catalog_res.kind}: {catalog_res.detail}"[:300]
        warnings.append(
            f"DSH Host model catalog unavailable ({catalog_error}); configured defaults still apply"
        )

    workspaces_raw, ws_err = dsh_exec.list_dsh_workspaces()
    if ws_err:
        warnings.append(ws_err)
    default_cwd = str(proj.root_path.resolve())
    default_cwd_norm = os.path.realpath(default_cwd)
    workspaces: list[dict[str, Any]] = []
    for ws in workspaces_raw:
        entry = dict(ws)
        norm = os.path.realpath(os.path.expanduser(str(entry.get("path") or "")))
        entry["default"] = norm == default_cwd_norm
        workspaces.append(entry)
    cwd_choices = [default_cwd]
    seen = {default_cwd_norm}
    for entry in workspaces:
        raw = str(entry.get("path") or "")
        norm = os.path.realpath(os.path.expanduser(raw)) if raw else ""
        if raw and norm not in seen:
            cwd_choices.append(raw)
            seen.add(norm)

    transport = dsh_exec.choose_spawn_transport(default_effort, proj.config.get("dshx_bin"))
    dshx = transport.get("dshx") if isinstance(transport.get("dshx"), dict) else {}
    payload: dict[str, Any] = {
        "ok": True,
        "generated_at": int(time.time()),
        "project_id": proj.project_id,
        "target": "dsh",
        "default_model": default_model,
        "default_reasoning_effort": default_effort,
        "reasoning_effort_choices": list(REASONING_EFFORT_CHOICES),
        "default_cwd": default_cwd,
        "cwd_choices": cwd_choices,
        "workspaces": workspaces,
        "host_available": bool(catalog_res.ok),
        "catalog_default": catalog_default,
        "routable_providers": routable,
        "models": models,
        "spawn_transport": transport["transport"],
        "spawn_transport_reason": transport["reason"],
        "spawn_transport_detail": transport.get("detail"),
        "dshx": {
            key: dshx.get(key)
            for key in ("available", "bin", "reason", "detail", "supported_efforts", "bridge_port")
            if key in dshx
        },
    }
    if catalog_error:
        payload["catalog_error"] = catalog_error
    if warnings:
        payload["warnings"] = warnings
    if args.json:
        _print_json(payload)
        return 0

    print(f"DSH default model: {default_model}")
    print(
        f"default reasoning effort: {default_effort} "
        f"(choices: {', '.join(REASONING_EFFORT_CHOICES)})"
    )
    print(f"default working directory: {default_cwd}")
    print(f"spawn transport: {transport['transport']} ({transport['reason']})")
    if models:
        print(f"models ({len(models)}):")
        for m in models:
            efforts = ",".join(m["efforts"]) if m["efforts"] else "-"
            print(f"  {m['id']:<42} {m['name']}  efforts={efforts}")
    else:
        print("models: unavailable (Host not reachable); configured default still applies")
    print("working directories to choose with --cwd:")
    print(f"  * {default_cwd}  (project root, default)")
    for ws in workspaces:
        marker = "*" if ws.get("default") else " "
        print(f"  {marker} {ws.get('path')}  ({ws.get('title') or '-'})")
    for warning in warnings:
        print(f"warning: {warning}")
    return 0


def register(sub) -> None:
    p = sub.add_parser(
        "dsh-options",
        help="Show DSH models/reasoning efforts and selectable working directories for dispatch.",
    )
    p.add_argument("--json", action="store_true", help="Output JSON.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_dsh_options)
