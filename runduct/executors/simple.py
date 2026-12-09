# pyright: standard
"""Type 1 pipeline executor: simple (control flow only).

Propagates exit codes without managing inter-step dataflow. Runs steps
sequentially in lexicographical order by default, or schedules them
concurrently as a DAG when `pipeline.yaml` is present.
"""

import time
from pathlib import Path

from runduct.models import (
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
) -> RunResult:
    if spec.kind is not PipelineKind.SIMPLE:
        raise ValueError(f"run_simple requires a simple pipeline, got: {spec.kind}")

    layout = setup_run(spec, state_root=state_root)

    t0 = time.monotonic()

    with EventSink(layout, json_stream=json_stream) as sink:
        sink.emit(
            Event.RUN_STARTED,
            pipeline_id=spec.id,
            kind=str(spec.kind),
            run_dir=str(layout.run_dir),
        )
        steps = schedule(
            spec,
            lambda step: run_step(step, spec, layout, sink),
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
