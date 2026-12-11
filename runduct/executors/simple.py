# pyright: standard
"""Type 1 pipeline executor: simple (control flow only).

Propagates exit codes without managing inter-step dataflow. Runs steps
sequentially in lexicographical order by default, or schedules them
concurrently as a DAG when `pipeline.yaml` is present.
"""

import time
from collections.abc import Mapping
from pathlib import Path

from runduct.models import (
    JSON,
    Event,
    PipelineKind,
    PipelineSpec,
    RunResult,
    RunStatus,
    StepStatus,
)
from runduct.runtime import EventSink, run_step, schedule
from runduct.state import setup_run


def run_simple(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    json_stream: bool = False,
    step: str | None = None,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.SIMPLE:
        raise ValueError(f"run_simple requires a simple pipeline, got: {spec.kind}")

    target = spec.step_map.get(step) if step is not None else None
    if step is not None and target is None:
        raise ValueError(f"Unknown step {step!r} in pipeline {spec.id!r}")

    layout = setup_run(spec, state_root=state_root)

    t0 = time.monotonic()

    with EventSink(layout, json_stream=json_stream) as sink:
        started_fields: dict[str, JSON] = {
            "pipeline_id": spec.id,
            "kind": str(spec.kind),
            "run_dir": str(layout.run_dir),
        }
        if step is not None:
            started_fields["step"] = step
        if override_env:
            started_fields["env_keys"] = [*sorted(override_env)]
        sink.emit(Event.RUN_STARTED, **started_fields)

        if target is not None:
            steps = (run_step(target, spec, layout, sink, override_env=override_env),)
        else:
            steps = schedule(
                spec,
                lambda s: run_step(s, spec, layout, sink, override_env=override_env),
                layout,
                sink,
            )
        duration = time.monotonic() - t0
        status = (
            RunStatus.SUCCEEDED
            if all(r.status is StepStatus.SUCCEEDED for r in steps)
            else RunStatus.FAILED
        )
        sink.emit(
            Event.RUN_FINISHED,
            pipeline_id=spec.id,
            status=str(status),
            duration=round(duration, 4),
        )

    return RunResult(
        run_id=layout.run_id,
        pipeline_id=spec.id,
        status=status,
        run_dir=layout.run_dir,
        duration=duration,
        steps=steps,
    )
