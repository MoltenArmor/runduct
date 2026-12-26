# pyright: standard
"""Type 3 pipeline executor: stream (Cut-Through streaming pipes).

Contract:
- All steps launch simultaneously with overlapping lifecycles; data flows
  directly through kernel pipe buffers.
- `default -> default` edges connect upstream stdout to downstream stdin via
  anonymous `os.pipe()`.
- Named port edges use `os.mkfifo()` exposed via `RUNDUCT_PIPE_OUT_<NAME>` and
  `RUNDUCT_PIPE_IN_<NAME>`.
- With `fail_fast` enabled, any step failure or timeout terminates surviving
  peers to prevent pipe/FIFO deadlocks.
"""

import os
import subprocess
import time
from collections.abc import Iterable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor, as_completed, wait
from contextlib import ExitStack
from pathlib import Path

from runduct.models import (
    Event,
    PipelineKind,
    PipelineSpec,
    PortRef,
    RunResult,
    StepResult,
    StepSpec,
    StepStatus,
)
from runduct.runtime import (
    EventSink,
    RunCtrl,
    build_step_env,
    execute_run,
    finish_step,
    killpg_many,
    open_notify_pipe,
    wait_proc,
)
from runduct.state import RunLayout, open_run, reset_dir


def _build_pipe_env(
    step: StepSpec,
    ref_to_fifo: Mapping[PortRef, Path],
) -> Mapping[str, str]:
    env: dict[str, str] = {}
    for port, ref in step.inputs.items():
        if (fifo := ref_to_fifo.get(ref)) is None:
            continue
        env[f"RUNDUCT_PIPE_IN_{port.replace('-', '_').upper()}"] = str(fifo)
        if port == "default":
            env["RUNDUCT_PIPE_IN"] = str(fifo)
    for out in step.outputs:
        if (fifo := ref_to_fifo.get(PortRef(step.name, out))) is None:
            continue
        env[f"RUNDUCT_PIPE_OUT_{out.replace('-', '_').upper()}"] = str(fifo)
        if out == "default":
            env["RUNDUCT_PIPE_OUT"] = str(fifo)
    return env


def _setup_channels(
    spec: PipelineSpec,
    layout: RunLayout,
) -> tuple[Mapping[str, int], Mapping[str, int], Mapping[PortRef, Path]]:
    step_to_stdin, step_to_stdout, ref_to_fifo = (
        dict[str, int](),
        dict[str, int](),
        dict[PortRef, Path](),
    )

    for step in spec.steps:
        for port, ref in step.inputs.items():
            if port == "default" and ref.output == "default":
                step_to_stdin[step.name], step_to_stdout[ref.step] = os.pipe()
            else:
                layout.pipes_dir.mkdir(parents=True, exist_ok=True)
                fifo = layout.pipe_file(ref.step, ref.output)
                os.mkfifo(fifo)
                ref_to_fifo[ref] = fifo

    return step_to_stdin, step_to_stdout, ref_to_fifo


def _kill_peers(
    step_to_proc: Mapping[str, subprocess.Popen[bytes]],
    *,
    exclude: Iterable[str] = (),
) -> None:
    excluded = frozenset(exclude)
    killpg_many(proc for name, proc in step_to_proc.items() if name not in excluded)


def run_stream(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    cache_root: Path | None = None,
    json_stream: bool = False,
    capture: bool = True,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.STREAM:
        raise ValueError(f"run_stream requires a stream pipeline, got: {spec.kind}")

    with open_run(spec, state_root=state_root, cache_root=cache_root) as layout:
        layout.clean_prior_work()
        step_to_stdin, step_to_stdout, ref_to_fifo = _setup_channels(spec, layout)

        def body(sink: EventSink, _ctrl: RunCtrl) -> tuple[StepResult, ...]:
            t0, step_to_proc, step_to_notify = (
                time.monotonic(),
                dict[str, subprocess.Popen[bytes]](),
                dict[str, ExitStack](),
            )

            try:
                try:
                    with ExitStack() as stack:
                        for fd in (*step_to_stdin.values(), *step_to_stdout.values()):
                            stack.callback(os.close, fd)

                        for step in spec.steps:
                            work_dir = layout.step_work_dir(step.name)
                            reset_dir(work_dir)
                            layout.step_cache_dir(step.name).mkdir(
                                parents=True, exist_ok=True
                            )
                            notify = ExitStack()
                            notify.enter_context(
                                open_notify_pipe(step.name, layout, sink)
                            )
                            step_to_notify[step.name] = notify
                            del notify
                            sink.emit(Event.STEP_STARTED, step=step.name, attempt=1)
                            step_to_proc[step.name] = subprocess.Popen(
                                [str(step.entry)],
                                cwd=work_dir,
                                env=build_step_env(
                                    step,
                                    spec,
                                    layout,
                                    override_env=override_env,
                                    extra_env=_build_pipe_env(step, ref_to_fifo),
                                ),
                                stdin=(
                                    r_fd
                                    if (r_fd := step_to_stdin.get(step.name))
                                    is not None
                                    else subprocess.DEVNULL
                                ),
                                stdout=(
                                    w_fd
                                    if (w_fd := step_to_stdout.get(step.name))
                                    is not None
                                    else (
                                        stack.enter_context(
                                            open(layout.stdout_file(step.name), "wb")
                                        )
                                        if capture
                                        else None
                                    )
                                ),
                                stderr=(
                                    stack.enter_context(
                                        open(layout.stderr_file(step.name), "wb")
                                    )
                                    if capture
                                    else None
                                ),
                                start_new_session=True,
                            )
                except BaseException:
                    _kill_peers(step_to_proc)
                    raise

                def wait_one(
                    step: StepSpec, proc: subprocess.Popen[bytes]
                ) -> StepResult:
                    try:
                        status, rc = wait_proc(proc, step.timeout)
                    finally:
                        step_to_notify[step.name].close()
                    return finish_step(
                        step, status, rc, 1, time.monotonic() - t0, layout, sink
                    )

                step_to_result, aborted = dict[str, StepResult](), False

                with ThreadPoolExecutor(max_workers=len(spec.steps)) as tpe:
                    future_to_step: dict[Future[StepResult], str] = {
                        tpe.submit(wait_one, step, step_to_proc[step.name]): step.name
                        for step in spec.steps
                    }
                    try:
                        for fut in as_completed(future_to_step):
                            name = future_to_step[fut]
                            step_to_result[name] = result = fut.result()
                            if (
                                result.status is not StepStatus.SUCCEEDED
                                and spec.fail_fast
                                and not aborted
                            ):
                                aborted = True
                                _kill_peers(step_to_proc, exclude=(name,))
                    except KeyboardInterrupt:
                        killpg_many(
                            step_to_proc[s.name] for s in spec.steps if not s.inputs
                        )
                        _, pending = wait(
                            (
                                fut
                                for fut, name in future_to_step.items()
                                if name not in step_to_result
                            ),
                            timeout=3.0,
                        )
                        if pending:
                            _kill_peers(step_to_proc)
                        for fut, name in future_to_step.items():
                            if name not in step_to_result:
                                step_to_result[name] = fut.result()

                return tuple(step_to_result[s.name] for s in spec.steps)
            finally:
                for s in step_to_notify.values():
                    s.close()

        return execute_run(
            spec,
            layout,
            body,
            json_stream=json_stream,
            capture=capture,
            override_env=override_env,
        )
