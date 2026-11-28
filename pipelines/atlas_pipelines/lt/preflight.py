"""Read-only LT-E0 checklist, called by make demo-lt-e0; no model execution.

Why: inspect unresolved preparation without touching active backfills or installing
dependencies. Real registry/config only; no data generation, network or subprocesses.
This is a checklist, not authorization to fetch data or run a scenario model.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
from pathlib import Path

import yaml

from atlas_pipelines.core.config import REPO_ROOT

DECISIONS = ("scope_confirmed", "compute_budget_confirmed",
             "acceptance_threshold_confirmed", "launch_sequence_confirmed")
EVIDENCE = ("environment_verified", "workflow_input_audit_complete",
            "real_network_fixture_saved", "compute_benchmark_recorded")


def inspect_plan(cfg: dict, root: Path) -> dict:
    """Check a preparation proposal; missing evidence is not successful preparation."""
    errors = []
    root = root.resolve()
    registry_id = cfg.get("market_registry", "")
    if not re.fullmatch(r"[a-z0-9_]+", registry_id):
        raise ValueError("invalid market_registry id")
    registry = yaml.safe_load((root / "config/markets" / f"{registry_id}.yaml").read_text(encoding="utf-8"))
    zones = cfg.get("zones", [])
    if not zones or len(zones) != len(set(zones)) or not set(zones) <= set(registry["zones"]):
        errors.append("zones must be distinct entries in the selected market registry")
    work = (root / cfg.get("work_dir", ".")).resolve()
    # Protect existing workloads even if a proposal accidentally points to their data/envs.
    protected = [root / p for p in ("lake", "pipelines/.venv", "pipelines/.venv-pypsa", "dashboard/.venv")]
    if work == root or not work.is_relative_to(root) or any(
        work.is_relative_to(p.resolve()) or p.resolve().is_relative_to(work) for p in protected
    ):
        errors.append("work_dir must stay inside the repo and separate from lake/environments")
    split = cfg.get("hindcast_split", {})
    groups = [set(split.get(k, [])) for k in ("train", "selection", "test")]
    if any(not g or any(type(y) is not int for y in g) for g in groups):
        errors.append("hindcast split needs integer years in train, selection and test")
    elif any(groups[i] & groups[j] for i, j in ((0, 1), (0, 2), (1, 2))):
        errors.append("hindcast train/selection/test years overlap")
    elif not max(groups[0]) < min(groups[1]) <= max(groups[1]) < min(groups[2]):
        errors.append("hindcast split must be chronological")
    if cfg.get("weather_summary") != "sensitivity_range":
        errors.append("selected weather cases support sensitivity_range only at E0")
    model = cfg.get("model", {})
    if not re.fullmatch(r"[0-9a-f]{40}", str(model.get("commit", ""))):
        errors.append("model needs a full upstream commit pin")
    if cfg.get("version") != 1:
        errors.append("unsupported preparation version")
    pending = [k for k in DECISIONS if cfg.get("decisions", {}).get(k) is not True]
    pending += [k for k in EVIDENCE if cfg.get("evidence", {}).get(k) is not True]
    if model.get("installed") is not True:
        pending.append("model_not_installed")
    return {"ready": not errors and not pending, "errors": errors, "pending": pending,
            "zones": zones, "work_dir": str(work), "model_pin": model.get("commit")}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=REPO_ROOT / "config/lt/preparation.yaml")
    parser.add_argument("--require-ready", action="store_true", help="exit 2 if preparation remains incomplete")
    args = parser.parse_args()
    try:
        report = inspect_plan(yaml.safe_load(args.config.read_text(encoding="utf-8")), REPO_ROOT)
    except (OSError, ValueError, TypeError, KeyError, yaml.YAMLError) as exc:
        print(json.dumps({"ready": False, "errors": [str(exc)]}))
        return 2
    report["host"] = {"platform": platform.system(), "python": platform.python_version(),
                      "logical_cpus": os.cpu_count(),
                      "tools_on_path": {name: shutil.which(name) is not None
                                        for name in ("docker", "wsl", "pixi", "conda")}}
    try:
        report["host"]["repo_disk_free_bytes"] = shutil.disk_usage(REPO_ROOT).free
    except OSError as exc:
        report["host"]["disk_probe_error"] = type(exc).__name__
    report["note"] = "Tool presence does not verify a working runtime. No downloads or solves were run."
    print(json.dumps(report, indent=2))
    return 2 if report["errors"] or (args.require_ready and not report["ready"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
