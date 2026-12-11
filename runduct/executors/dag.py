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
from collections import defaultdict
from collections.abc import Mapping
from pathlib import Path

from runduct.models import (
    JSON,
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


def _build_artifact_env(step: StepSpec, layout: RunLayout) -> dict[str, str]:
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
    return env


def _resolve_reusable(
    spec: PipelineSpec,
    prev_run_dir: Path,
    step_to_status: Mapping[str, StepStatus],
) -> frozenset[str]:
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


def _find_descendants(spec: PipelineSpec, root_step: str) -> frozenset[str]:
    downstream: defaultdict[str, list[str]] = defaultdict(list)
    for s in spec.steps:
        for dep in s.needs:
            downstream[dep].append(s.name)

    visited: set[str] = set()
    stack = [*downstream.get(root_step, ())]
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        stack.extend(downstream.get(cur, ()))
    return frozenset(visited)


def _link_cached_step(
    step: StepSpec,
    prev_run_dir: Path,
    layout: RunLayout,
    sink: EventSink,
) -> StepResult:
    for out in step.outputs:
        src = (prev_run_dir / "artifacts" / step.name / out).resolve()
        if src.is_dir():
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


def run_dag(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    json_stream: bool = False,
    resume_from: str | None = None,
    step: str | None = None,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.DAG:
        raise ValueError(f"run_dag requires a dag pipeline, got: {spec.kind}")

    target = spec.step_map.get(step) if step is not None else None
    if step is not None and target is None:
        raise ValueError(f"Unknown step {step!r} in pipeline {spec.id!r}")

    if target is not None and target.inputs and resume_from is None:
        refs = ", ".join(f"{k}<-{v}" for k, v in target.inputs.items())
        raise ValueError(
            f"Step {target.name!r} requires upstream inputs ({refs}); "
            "pass --resume <run_id|latest>"
        )

    prev_run_dir = (
        resolve_run(spec.id, resume_from, state_root=state_root)
        if resume_from is not None
        else None
    )
    prev_statuses = load_statuses(prev_run_dir) if prev_run_dir is not None else {}
    reusable = (
        _resolve_reusable(spec, prev_run_dir, prev_statuses)
        if prev_run_dir is not None
        else frozenset()
    )

    if target is not None and target.inputs and prev_run_dir is not None:
        missing = [
            f"{port}<-{ref}"
            for port, ref in target.inputs.items()
            if prev_statuses.get(ref.step) not in OK_STATUSES
            or not (prev_run_dir / "artifacts" / ref.step / ref.output).is_dir()
        ]
        if missing:
            raise ValueError(
                f"Cannot run step {target.name!r} from run {prev_run_dir.name!r}: "
                f"missing upstream artifacts ({', '.join(missing)})"
            )

    layout = setup_run(spec, state_root=state_root)
    layout.artifacts_dir.mkdir(parents=True, exist_ok=True)

    t0 = time.monotonic()

    with EventSink(layout, json_stream=json_stream) as sink:
        def execute(s: StepSpec) -> StepResult:
            out_dirs = tuple(layout.artifact_dir(s.name, out) for out in s.outputs)

            def clean_outputs(_: int) -> None:
                for d in out_dirs:
                    _clean_dir(d)

            return run_step(
                s,
                spec,
                layout,
                sink,
                override_env=override_env,
                extra_env=_build_artifact_env(s, layout),
                before_attempt=clean_outputs,
            )

        started_fields: dict[str, JSON] = {
            "pipeline_id": spec.id,
            "kind": str(spec.kind),
            "run_dir": str(layout.run_dir),
            "resume_from": prev_run_dir.name if prev_run_dir is not None else None,
        }
        if step is not None:
            started_fields["step"] = step
        if override_env:
            started_fields["env_keys"] = [*sorted(override_env)]
        sink.emit(Event.RUN_STARTED, **started_fields)

        if target is not None:
            preserved = (
                (reusable | {ref.step for ref in target.inputs.values()})
                - ({target.name} | _find_descendants(spec, target.name))
                if prev_run_dir is not None
                else frozenset()
            )
            steps = (
                *(
                    _link_cached_step(s, prev_run_dir, layout, sink)
                    for s in spec.steps
                    if prev_run_dir is not None and s.name in preserved
                ),
                execute(target),
            )
        else:
            def run(s: StepSpec) -> StepResult:
                if prev_run_dir is not None and s.name in reusable:
                    return _link_cached_step(s, prev_run_dir, layout, sink)
                return execute(s)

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
