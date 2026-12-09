# pyright: standard
"""Type 2 pipeline executor: dag (Store-and-Forward artifact dataflow).

Contract:
- Each step output gets an isolated directory exposed via `RUNDUCT_OUT_<NAME>`
  (plus `RUNDUCT_OUT` for `default`).
- Downstream steps read upstream artifact directories via `RUNDUCT_IN_<NAME>`
  (plus `RUNDUCT_IN` for `default`).
- Supports `--resume <run_id|latest>` by symlinking previously succeeded
  artifacts in topological order (zero-copy).
"""

import graphlib
import shutil
import time
from pathlib import Path

from runduct.models import (
    Event,
    PipelineKind,
    PipelineSpec,
    RunResult,
    RunStatus,
    StepResult,
    StepSpec,
    StepStatus,
)
from runduct.runtime import OK_STATUSES, EventSink, run_step, schedule
from runduct.state import (
    RunLayout,
    load_statuses,
    resolve_run,
    setup_run,
)


def _clean_dir(path: Path) -> None:
    if path.is_symlink():
        path.unlink()
    elif path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)


def _generate_artifact_env(step: StepSpec, layout: RunLayout) -> frozendict[str, str]:
    env: dict[str, str] = {}
    for port, ref in step.inputs.items():
        path = str(layout.artifact_dir(ref.step, ref.output))
        env[f"RUNDUCT_IN_{port.replace('-', '_').upper()}"] = path
        if port == "default":
            env["RUNDUCT_IN"] = path
    for out in step.outputs:
        path = str(layout.artifact_dir(step.name, out))
        env[f"RUNDUCT_OUT_{out.replace('-', '_').upper()}"] = path
        if out == "default":
            env["RUNDUCT_OUT"] = path
    return frozendict(env)  # pyright: ignore[reportCallIssue]


def _resolve_reusable(spec: PipelineSpec, prev_run_dir: Path) -> frozenset[str]:
    step_to_status = load_statuses(prev_run_dir)
    step_map = spec.step_map
    reusable: set[str] = set()

    for name in graphlib.TopologicalSorter(
        {s.name: s.needs for s in spec.steps}
    ).static_order():
        step = step_map[name]
        if (
            step_to_status.get(name) in OK_STATUSES
            and all(dep in reusable for dep in step.needs)
            and all(
                (prev_run_dir / "artifacts" / name / out).is_dir()
                for out in step.outputs
            )
        ):
            reusable.add(name)

    return frozenset(reusable)


def run_dag(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    json_stream: bool = False,
    resume_from: str | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.DAG:
        raise ValueError(f"run_dag requires a dag pipeline, got: {spec.kind}")

    prev_run_dir = (
        resolve_run(spec.id, resume_from, state_root=state_root)
        if resume_from is not None
        else None
    )
    reusable = (
        _resolve_reusable(spec, prev_run_dir)
        if prev_run_dir is not None
        else frozenset()
    )

    layout = setup_run(spec, state_root=state_root)
    layout.artifacts_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.monotonic()

    with EventSink(layout, json_stream=json_stream) as sink:
        def run(step: StepSpec) -> StepResult:
            if prev_run_dir is not None and step.name in reusable:
                for out in step.outputs:
                    src = (prev_run_dir / "artifacts" / step.name / out).resolve()
                    dst = layout.artifact_dir(step.name, out)
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    dst.symlink_to(src, target_is_directory=True)
                sink.emit(Event.STEP_CACHED, step=step.name, from_run=prev_run_dir.name)
                return StepResult(
                    name=step.name,
                    status=StepStatus.CACHED,
                    exit_code=0,
                    attempts=0,
                    duration=0.0,
                    stdout_file=layout.stdout_file(step.name),
                    stderr_file=layout.stderr_file(step.name),
                )

            out_dirs = tuple(layout.artifact_dir(step.name, out) for out in step.outputs)

            def clean_outputs(_: int) -> None:
                for d in out_dirs:
                    _clean_dir(d)

            return run_step(
                step,
                spec,
                layout,
                sink,
                extra_env=_generate_artifact_env(step, layout),
                before_attempt=clean_outputs,
            )

        sink.emit(
            Event.RUN_STARTED,
            pipeline_id=spec.id,
            kind=str(spec.kind),
            run_dir=str(layout.run_dir),
            resume_from=prev_run_dir.name if prev_run_dir is not None else None,
        )
        steps = schedule(spec, run, layout, sink)
        duration = time.monotonic() - t0
        status = (
            RunStatus.SUCCEEDED
            if all(r.status in OK_STATUSES for r in steps)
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
