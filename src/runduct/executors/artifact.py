# pyright: standard
"""Type 2 pipeline executor: artifact (Store-and-Forward artifact dataflow).

Contract:
- Each step output gets an isolated directory exposed via `RUNDUCT_OUT_<NAME>`
  (plus `RUNDUCT_OUT` for `default`).
- Downstream steps read upstream artifact directories via `RUNDUCT_IN_<NAME>`
  (plus `RUNDUCT_IN` for `default`).
- Supports `--resume <run_id|latest>` by symlinking previously succeeded
  artifacts in topological order (zero-copy).
"""

import graphlib
from collections import defaultdict
from collections.abc import Mapping
from pathlib import Path

from runduct.models import (
    Event,
    PipelineKind,
    PipelineSpec,
    RunResult,
    StepResult,
    StepSpec,
    StepStatus,
)
from runduct.runtime import (
    OK_STATUSES,
    EventSink,
    RunCtrl,
    execute_run,
    resolve_target_step,
    run_step,
    schedule,
)
from runduct.state import (
    RunLayout,
    load_step_statuses,
    open_run,
    reset_dir,
    resolve_run,
)


def _build_artifact_env(step: StepSpec, layout: RunLayout) -> Mapping[str, str]:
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
    step_map, reusable = spec.step_map, set[str]()

    for name in graphlib.TopologicalSorter(
        {s.name: s.needs for s in spec.steps}
    ).static_order():
        step = step_map[name]
        if (
            step_to_status.get(name) in OK_STATUSES
            and all(dep in reusable for dep in step.needs)
            and all(
                RunLayout.artifact_path(prev_run_dir, name, out).is_dir()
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

    visited, stack = (
        set[str](),
        [*children] if (children := downstream.get(root_step)) is not None else [],
    )
    while stack:
        cur = stack.pop()
        if cur in visited:
            continue
        visited.add(cur)
        if (children := downstream.get(cur)) is not None:
            stack.extend(children)
    return frozenset(visited)


def _link_cached_step(
    step: StepSpec,
    prev_run_dir: Path,
    layout: RunLayout,
    sink: EventSink,
) -> StepResult:
    for out in step.outputs:
        if (
            src := RunLayout.artifact_path(prev_run_dir, step.name, out).resolve()
        ).is_dir():
            dst = layout.artifact_dir(step.name, out)
            dst.parent.mkdir(parents=True, exist_ok=True)
            dst.symlink_to(
                src.relative_to(dst.parent.resolve(), walk_up=True),
                target_is_directory=True,
            )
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


def run_artifact(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    cache_root: Path | None = None,
    json_stream: bool = False,
    capture: bool = True,
    resume_from: str | None = None,
    step: str | None = None,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.ARTIFACT:
        raise ValueError(
            f"run_artifact requires an artifact pipeline, got: {spec.kind}"
        )

    target = resolve_target_step(spec, step)

    if target is not None and target.inputs and resume_from is None:
        raise ValueError(
            f"Step {target.name!r} requires upstream inputs "
            f"({', '.join(f'{k}<-{v}' for k, v in target.inputs.items())}); "
            "pass --resume <run_id|latest>"
        )

    prev_run_dir = (
        resolve_run(spec.id, resume_from, state_root=state_root)
        if resume_from is not None
        else None
    )
    prev_statuses = load_step_statuses(prev_run_dir) if prev_run_dir is not None else {}
    reusable = (
        _resolve_reusable(spec, prev_run_dir, prev_statuses)
        if prev_run_dir is not None
        else frozenset()
    )

    if (
        target is not None
        and target.inputs
        and prev_run_dir is not None
        and (
            missing := [
                f"{port}<-{ref}"
                for port, ref in target.inputs.items()
                if prev_statuses.get(ref.step) not in OK_STATUSES
                or not RunLayout.artifact_path(
                    prev_run_dir, ref.step, ref.output
                ).is_dir()
            ]
        )
    ):
        raise ValueError(
            f"Cannot run step {target.name!r} from run {prev_run_dir.name!r}: "
            f"missing upstream artifacts ({', '.join(missing)})"
        )
    del prev_statuses

    with open_run(spec, state_root=state_root, cache_root=cache_root) as layout:
        layout.clean_prior_work()
        layout.artifacts_dir.mkdir(parents=True, exist_ok=True)

        def body(sink: EventSink, ctrl: RunCtrl) -> tuple[StepResult, ...]:
            def execute(s: StepSpec) -> StepResult:
                out_dirs = tuple(layout.artifact_dir(s.name, out) for out in s.outputs)

                def reset_outputs(_: int) -> None:
                    for d in out_dirs:
                        reset_dir(d)

                return run_step(
                    s,
                    spec,
                    layout,
                    sink,
                    ctrl=ctrl,
                    capture=capture,
                    override_env=override_env,
                    extra_env=_build_artifact_env(s, layout),
                    before_attempt=reset_outputs,
                )

            if target is not None:
                preserved = (
                    (reusable | {ref.step for ref in target.inputs.values()})
                    - ({target.name} | _find_descendants(spec, target.name))
                    if prev_run_dir is not None
                    else frozenset()
                )
                return (
                    *(
                        _link_cached_step(s, prev_run_dir, layout, sink)
                        for s in spec.steps
                        if prev_run_dir is not None and s.name in preserved
                    ),
                    execute(target),
                )

            def run(s: StepSpec) -> StepResult:
                if prev_run_dir is not None and s.name in reusable:
                    return _link_cached_step(s, prev_run_dir, layout, sink)
                return execute(s)

            return schedule(spec, run, layout, sink, ctrl=ctrl)

        return execute_run(
            spec,
            layout,
            body,
            json_stream=json_stream,
            capture=capture,
            step=step,
            resume_from=prev_run_dir.name if prev_run_dir is not None else None,
            override_env=override_env,
        )
