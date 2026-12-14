# pyright: standard
"""Type 1 pipeline executor: simple (control flow only).

Propagates exit codes without managing inter-step dataflow. Runs steps
sequentially in lexicographical order by default, or schedules them
concurrently as a DAG when `pipeline.yaml` is present.
"""

from collections.abc import Mapping
from pathlib import Path

from runduct.models import PipelineKind, PipelineSpec, RunResult, StepResult
from runduct.runtime import (
    EventSink,
    execute_run,
    resolve_target_step,
    run_step,
    schedule,
)
from runduct.state import remove_dir, setup_run


def run_simple(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    cache_root: Path | None = None,
    json_stream: bool = False,
    step: str | None = None,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.SIMPLE:
        raise ValueError(f"run_simple requires a simple pipeline, got: {spec.kind}")

    target = resolve_target_step(spec, step)
    layout = setup_run(spec, state_root=state_root, cache_root=cache_root)

    def body(sink: EventSink) -> tuple[StepResult, ...]:
        if target is not None:
            return (run_step(target, spec, layout, sink, override_env=override_env),)
        return schedule(
            spec,
            lambda s: run_step(s, spec, layout, sink, override_env=override_env),
            layout,
            sink,
        )

    try:
        return execute_run(
            spec,
            layout,
            body,
            json_stream=json_stream,
            step=step,
            override_env=override_env,
        )
    finally:
        remove_dir(layout.work_dir)
