from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = REPO_ROOT / "configs" / "pipeline_config.yaml"
DEFAULT_CONTRACTS_PATH = REPO_ROOT / "configs" / "quality_contracts.yaml"


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def load_pipeline_config(path: Path | None = None) -> dict[str, Any]:
    cfg_path = path or DEFAULT_CONFIG_PATH
    cfg = load_yaml(cfg_path)
    base = REPO_ROOT
    resolved_paths = {}
    for key, rel in cfg.get("paths", {}).items():
        p = Path(rel)
        resolved_paths[key] = str(p if p.is_absolute() else (base / p))
    cfg["resolved_paths"] = resolved_paths
    return cfg


def load_quality_contracts(path: Path | None = None) -> dict[str, Any]:
    return load_yaml(path or DEFAULT_CONTRACTS_PATH)
