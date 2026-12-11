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
import signal
import subprocess
import threading
import time
from collections.abc import Iterable, Mapping
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from contextlib import ExitStack
from pathlib import Path
from typing import IO, Any

from runduct.models import (
    JSON,
    ArtifactRef,
    Event,
    PipelineKind,
    PipelineSpec,
    RunResult,
    RunStatus,
    StepResult,
    StepSpec,
    StepStatus,
)
from runduct.runtime import EventSink, generate_step_env, killpg
from runduct.state import RunLayout, setup_run


class _StopStream(BaseException):
    """Raised on main-thread SIGINT/SIGTERM to wake waiting and stop peers."""


def _generate_pipe_env(
    step: StepSpec,
    ref_to_fifo: dict[ArtifactRef, Path],
) -> dict[str, str]:
    env: dict[str, str] = {}
    for port, ref in step.inputs.items():
        if (fifo := ref_to_fifo.get(ref)) is None:
            continue
        env[f"RUNDUCT_PIPE_IN_{port.replace('-', '_').upper()}"] = str(fifo)
        if port == "default":
            env["RUNDUCT_PIPE_IN"] = str(fifo)
    for out in step.outputs:
        if (fifo := ref_to_fifo.get(ArtifactRef(step.name, out))) is None:
            continue
        env[f"RUNDUCT_PIPE_OUT_{out.replace('-', '_').upper()}"] = str(fifo)
        if out == "default":
            env["RUNDUCT_PIPE_OUT"] = str(fifo)
    return env


def _setup_channels(
    spec: PipelineSpec,
    layout: RunLayout,
) -> tuple[dict[str, int], dict[str, int], dict[ArtifactRef, Path]]:
    step_to_stdin: dict[str, int] = {}
    step_to_stdout: dict[str, int] = {}
    ref_to_fifo: dict[ArtifactRef, Path] = {}

    for step in spec.steps:
        for port, ref in step.inputs.items():
            if port == "default" and ref.output == "default":
                r_fd, w_fd = os.pipe()
                step_to_stdin[step.name] = r_fd
                step_to_stdout[ref.step] = w_fd
            else:
                layout.pipes_dir.mkdir(parents=True, exist_ok=True)
                fifo = layout.pipe_file(ref.step, ref.output)
                os.mkfifo(fifo)
                ref_to_fifo[ref] = fifo

    return step_to_stdin, step_to_stdout, ref_to_fifo


def _kill_peers(
    step_to_proc: dict[str, subprocess.Popen[bytes]],
    *,
    exclude: Iterable[str] = (),
) -> None:
    excluded = frozenset(exclude)
    live = [
        proc
        for name, proc in step_to_proc.items()
        if name not in excluded and proc.poll() is None
    ]
    for proc in live:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass
    for proc in live:
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            proc.wait()


def run_stream(
    spec: PipelineSpec,
    *,
    state_root: Path | None = None,
    json_stream: bool = False,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    if spec.kind is not PipelineKind.STREAM:
        raise ValueError(f"run_stream requires a stream pipeline, got: {spec.kind}")

    layout = setup_run(spec, state_root=state_root)
    step_to_stdin, step_to_stdout, ref_to_fifo = _setup_channels(spec, layout)

    t0 = time.monotonic()
    step_to_proc: dict[str, subprocess.Popen[bytes]] = {}

    with EventSink(layout, json_stream=json_stream) as sink:
        started_fields: dict[str, JSON] = {
            "pipeline_id": spec.id,
            "kind": str(spec.kind),
            "run_dir": str(layout.run_dir),
        }
        if override_env:
            started_fields["env_keys"] = [*sorted(override_env)]
        sink.emit(Event.RUN_STARTED, **started_fields)

        try:
            with ExitStack() as stack:
                for fd in (*step_to_stdin.values(), *step_to_stdout.values()):
                    stack.callback(os.close, fd)

                for step in spec.steps:
                    stdin_target: int = step_to_stdin.get(step.name, subprocess.DEVNULL)
                    stdout_target: int | IO[bytes] = (
                        w_fd
                        if (w_fd := step_to_stdout.get(step.name)) is not None
                        else stack.enter_context(
                            open(layout.stdout_file(step.name), "wb")
                        )
                    )
                    err_fp = stack.enter_context(
                        open(layout.stderr_file(step.name), "wb")
                    )

                    step_to_proc[step.name] = subprocess.Popen(
                        [str(step.entry)],
                        cwd=step.root,
                        env=generate_step_env(
                            step,
                            spec,
                            layout,
                            override_env=override_env,
                            extra_env=_generate_pipe_env(step, ref_to_fifo),
                        ),
                        stdin=stdin_target,
                        stdout=stdout_target,
                        stderr=err_fp,
                        start_new_session=True,
                    )
                    sink.emit(Event.STEP_STARTED, step=step.name, attempt=1)
        except BaseException:
            _kill_peers(step_to_proc)
            raise

        def wait_one(step: StepSpec, proc: subprocess.Popen[bytes]) -> StepResult:
            try:
                rc: int | None = proc.wait(timeout=step.timeout)
            except subprocess.TimeoutExpired:
                killpg(proc)
                status = StepStatus.TIMED_OUT
                rc = None
            else:
                status = StepStatus.SUCCEEDED if rc == 0 else StepStatus.FAILED

            result = StepResult(
                name=step.name,
                status=status,
                exit_code=rc,
                attempts=1,
                duration=time.monotonic() - t0,
                stdout_file=layout.stdout_file(step.name),
                stderr_file=layout.stderr_file(step.name),
            )
            sink.emit(
                Event.STEP_FINISHED,
                step=step.name,
                status=str(result.status),
                exit_code=result.exit_code,
                attempts=1,
                duration=round(result.duration, 4),
            )
            return result

        step_to_result: dict[str, StepResult] = {}
        aborted = False
        prev_handlers: dict[signal.Signals, Any] = {}

        if threading.current_thread() is threading.main_thread():

            def on_signal(_signum: int, _frame: object) -> None:
                raise _StopStream

            for sig in (signal.SIGINT, signal.SIGTERM):
                prev_handlers[sig] = signal.signal(sig, on_signal)

        try:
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
                except _StopStream:
                    for sig, handler in prev_handlers.items():
                        signal.signal(sig, handler)
                    prev_handlers.clear()
                    _kill_peers(step_to_proc)
                    for fut, name in future_to_step.items():
                        if name not in step_to_result:
                            step_to_result[name] = fut.result()
        finally:
            for sig, handler in prev_handlers.items():
                signal.signal(sig, handler)

        steps = tuple(step_to_result[s.name] for s in spec.steps)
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
