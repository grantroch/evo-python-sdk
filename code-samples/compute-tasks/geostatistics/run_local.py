"""Run evo-compute task parameters with a local core-compute-tasks checkout, in-process.

``run_locally`` is a drop-in replacement for ``evo.compute.tasks.run`` that executes the task code from
your local core-compute-tasks checkout instead of submitting it to the deployed Compute service. This lets
you run tasks that aren't deployed yet, or debug task code with breakpoints. Child tasks (such as
``combined-estimation-worker``) run inline in the same process. Data is still read from and written to the
Evo hub you log in to.

Setup (PowerShell; adjust the paths to your checkouts)::

    $CCT = "C:\\Source\\core-compute-tasks"
    $SDK = "C:\\Source\\evo-python-sdk"
    $VENV = "$env:TEMP\\geostats-sdk-venv"

    # 1. Create an environment with the geostatistics tasks installed.
    Push-Location "$CCT\\compute-tasks\\geostatistics"
    $env:UV_PROJECT_ENVIRONMENT = $VENV
    uv sync --frozen
    Pop-Location

    # 2. Add the evo-python-sdk packages (uv sync removes them, so repeat this after every sync).
    uv pip install --python "$VENV\\Scripts\\python.exe" ipykernel `
        -e "$SDK\\packages\\evo-sdk-common[notebooks]" -e "$SDK\\packages\\evo-objects" `
        -e "$SDK\\packages\\evo-blockmodels" -e "$SDK\\packages\\evo-files" -e "$SDK\\packages\\evo-compute"

Then select ``$VENV\\Scripts\\python.exe`` as the notebook kernel and use it like ``run()``::

    from run_local import run_locally

    result = await run_locally(manager, params)  # same as `await run(manager, params, preview=True)`
    results = await run_locally(manager, [params_a, params_b])  # list in, list out

Differences from ``run()``:

- Tasks in a list run one after another, not in parallel, and workers share one Python process, so large
  jobs are slower than when deployed.
- No progress widget is shown; task progress goes to the log.
- Changes to core-compute-tasks or evo-python-sdk code take effect after restarting the kernel. If task
  dependencies change, repeat both setup steps.
- Intermediate data accumulates in ``%TEMP%\\evo\\temp_compute_data``; delete it occasionally.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from compute.inspect_entry_point import load_entry_point
from compute.local_evo_services import run_local_compute_task

import evo.compute.tasks  # noqa: F401  # registers the SDK task runners
from evo.common import IContext
from evo.compute.tasks.common import resolve_outputs
from evo.compute.tasks.common.runner import TaskRegistry

__all__ = ["run_locally"]


async def run_locally(
    context: IContext,
    params: Any,
    *,
    preview: bool = True,
    hub_aliases: Iterable[str] = (),
) -> Any:
    """Run ``params`` with the local task code and return the SDK's typed result.

    Like ``run()``, a list of parameters returns a list of results.
    """
    if isinstance(params, (list, tuple)):
        return [await run_locally(context, p, preview=preview, hub_aliases=hub_aliases) for p in params]

    runner_cls = TaskRegistry().get_runner_for_params(params)
    entry_point, version = load_entry_point(runner_cls.topic, runner_cls.task)
    resolved = await resolve_outputs(context, params)

    raw_result = await run_local_compute_task(
        org_id=context.get_org_id(),
        function=entry_point,
        parameters=resolved.model_dump(mode="json", by_alias=True, exclude_none=True),
        api_connector=context.get_connector(),
        version=version or "0.0.0",
        hub_aliases=hub_aliases,
        api_preview=["opt-in"] if preview else None,
    )

    result_model = runner_cls.result_model_type.model_validate(raw_result)
    return await runner_cls(context, params)._get_result(result_model)
