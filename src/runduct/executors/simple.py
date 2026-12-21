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
    RunCtrl,
    execute_run,
    resolve_target_step,
    run_step,
    schedule,
)
from runduct.state import open_run, remove_dir


def run_simple(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    cache_root: Path | None = None,
    json_stream: bool = False,
    capture: bool = True,
    step: str | None = None,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.SIMPLE:
        raise ValueError(f"run_simple requires a simple pipeline, got: {spec.kind}")

    target = resolve_target_step(spec, step)

    with open_run(spec, state_root=state_root, cache_root=cache_root) as layout:
        layout.clean_prior_work()

        def body(sink: EventSink, ctrl: RunCtrl) -> tuple[StepResult, ...]:
            if target is not None:
                return (
                    run_step(
                        target,
                        spec,
                        layout,
                        sink,
                        ctrl=ctrl,
                        capture=capture,
                        override_env=override_env,
                    ),
                )
            return schedule(
                spec,
                lambda s: run_step(
                    s,
                    spec,
                    layout,
                    sink,
                    ctrl=ctrl,
                    capture=capture,
                    override_env=override_env,
                ),
                layout,
                sink,
                ctrl=ctrl,
            )

        try:
            return execute_run(
                spec,
                layout,
                body,
                json_stream=json_stream,
                capture=capture,
                step=step,
                override_env=override_env,
            )
        finally:
            remove_dir(layout.work_dir)
