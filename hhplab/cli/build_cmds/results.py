"""Historical Python result and finding-sidecar adapters for evidence replay."""

from __future__ import annotations

import contextlib
import importlib
import io
import json
from pathlib import Path

import numpy as np

from hhplab.results.findings import write_finding_sidecar_from_result

WORKFLOW_MODULE_PREFIX = "hhplab.results.workflows"


def _script_label(module_name: str) -> str:
    return f"scripts/{module_name}.py"


def _json_safe(value: object) -> object:
    """Recursively coerce numpy scalars/arrays into plain JSON-serializable values.

    Workflow `run()` results are built from pandas/numpy computations, which
    routinely carry numpy scalar types (e.g. int64 from `Series.unique()`)
    that the stdlib `json` module cannot serialize. This is applied once at
    the CLI boundary so no workflow module has to remember to cast values.
    """
    if isinstance(value, dict):
        return {key: _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, np.ndarray):
        return _json_safe(value.tolist())
    return value


def _load_summary_from_stdout(stdout_lines: list[str]) -> dict[str, object] | None:
    for line in stdout_lines:
        prefix = "summary -> "
        if not line.startswith(prefix):
            continue
        path = Path(line.removeprefix(prefix).strip())
        if not path.exists():
            continue
        with path.open(encoding="utf-8") as handle:
            payload = json.load(handle)
        if isinstance(payload, dict):
            return payload
    return None


def _run_workflow_module(module_name: str) -> dict[str, object]:
    module = importlib.import_module(f"{WORKFLOW_MODULE_PREFIX}.{module_name}")
    run = getattr(module, "run", None)
    main = getattr(module, "main", None)
    callable_entrypoint = run if callable(run) else main
    if callable_entrypoint is None:
        raise AttributeError(
            f"Result workflow module {module.__name__} has no run() or main() function. "
            "Add run() or main() to the historical module."
        )
    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout):
        result = callable_entrypoint()

    stdout_lines = stdout.getvalue().splitlines()
    if result is None:
        result = _load_summary_from_stdout(stdout_lines)

    payload: dict[str, object] = {
        "script": _script_label(module_name),
        "module": module.__name__,
        "stdout": stdout_lines,
    }
    if result is not None:
        payload["result"] = _json_safe(result)
    return payload


def _attach_finding_sidecar(
    step: dict[str, object],
    *,
    workflow_id: str,
    module_name: str,
) -> None:
    result = step.get("result")
    if not isinstance(result, dict) or "finding_sidecar" in step:
        return
    finding_path = write_finding_sidecar_from_result(
        workflow_id=workflow_id,
        module_name=module_name,
        result=result,
    )
    if finding_path is not None:
        step["finding_sidecar"] = str(finding_path)
