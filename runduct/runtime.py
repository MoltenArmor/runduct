# pyright: standard
"""Shared runtime primitives: event logging, process groups, and DAG scheduling."""

import graphlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import UTC, datetime
from typing import IO, Self

from runduct.models import (
    JSON,
    Event,
    PipelineSpec,
    StepResult,
    StepSpec,
    StepStatus,
)
from runduct.state import RunLayout

BASE_ENV_KEYS = frozenset(
    {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TMPDIR",
        "TZ",
        "TERM",
    }
)
OK_STATUSES = frozenset({StepStatus.SUCCEEDED, StepStatus.CACHED})


def _format_human(event: Event, fields: Mapping[str, JSON]) -> str:
    ts = str(fields["ts"])[11:19]
    match event:
        case Event.RUN_STARTED:
            parts = [f"run_id={fields['run_id']}"]
            if s := fields.get("step"):
                parts.append(f"step={s}")
            if r := fields.get("resume_from"):
                parts.append(f"resume={r}")
            return f"[{ts}] RUN   {fields['pipeline_id']} ({', '.join(parts)})"
        case Event.STEP_STARTED:
            suffix = f" (attempt {a})" if (a := fields.get("attempt", 1)) != 1 else ""
            return f"[{ts}] START {fields['step']}{suffix}"
        case Event.STEP_RETRY:
            return (
                f"[{ts}] RETRY {fields['step']} "
                f"(attempt {fields['attempt']}, reason={fields['reason']})"
            )
        case Event.STEP_CACHED:
            return f"[{ts}] CACHE {fields['step']} (from={fields['from_run']})"
        case Event.STEP_FINISHED:
            return (
                f"[{ts}] {str(fields['status']).upper():<9} {fields['step']} "
                f"(rc={fields['exit_code']}, {fields['duration']}s)"
            )
        case Event.STEP_SKIPPED:
            return f"[{ts}] SKIP  {fields['step']} (reason={fields['reason']})"
        case Event.RUN_FINISHED:
            return (
                f"[{ts}] DONE  {fields['pipeline_id']} -> "
                f"{str(fields['status']).upper()} ({fields['duration']}s)"
            )


class EventSink:
    """Thread-safe event emitter writing to events.jsonl and stdout/stderr."""

    def __init__(self, layout: RunLayout, *, json_stream: bool = False) -> None:
        self._layout = layout
        self._json_stream = json_stream
        self._lock = threading.Lock()
        self._fp: IO[str] | None = None

    def __enter__(self) -> Self:
        self._fp = open(self._layout.events_path, "a", encoding="utf-8")
        return self

    def __exit__(self, *_: object) -> None:
        if self._fp is not None:
            self._fp.close()
            self._fp = None

    def emit(self, event: Event, /, **fields: JSON) -> None:
        if self._fp is None:
            raise RuntimeError("EventSink must be used inside a with context")

        payload: dict[str, JSON] = {
            "ts": datetime.now(UTC)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "run_id": self._layout.run_id,
            "event": str(event),
            **fields,
        }
        line = json.dumps(payload, ensure_ascii=False) + "\n"

        with self._lock:
            self._fp.write(line)
            self._fp.flush()
            if self._json_stream:
                sys.stdout.write(line)
                sys.stdout.flush()
            else:
                sys.stderr.write(_format_human(event, payload) + "\n")
                sys.stderr.flush()


def killpg_many(
    procs: Iterable[subprocess.Popen[bytes]],
    *,
    grace: float = 3.0,
) -> None:
    """Send SIGTERM to live process groups, then SIGKILL survivors after a shared grace window."""
    live = [proc for proc in procs if proc.poll() is None]
    if not live:
        return
    for proc in live:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass

    deadline = time.monotonic() + grace
    for proc in live:
        try:
            proc.wait(timeout=max(0.0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            proc.wait()


def killpg(proc: subprocess.Popen[bytes], *, grace: float = 3.0) -> None:
    killpg_many((proc,), grace=grace)


def build_step_env(
    step: StepSpec,
    spec: PipelineSpec,
    layout: RunLayout,
    *,
    override_env: Mapping[str, str] | None = None,
    extra_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    env = {k: v for k in BASE_ENV_KEYS if (v := os.getenv(k)) is not None}
    for item in (*spec.env, *step.env):
        match item:
            case str(key):
                if (val := os.getenv(key)) is not None:
                    env[key] = val
            case (key, val):
                env[key] = val
    return {
        **env,
        **(override_env if override_env is not None else {}),
        **(extra_env if extra_env is not None else {}),
        "RUNDUCT_PIPELINE": spec.id,
        "RUNDUCT_RUN_ID": layout.run_id,
        "RUNDUCT_STEP": step.name,
        "RUNDUCT_RUN_DIR": str(layout.run_dir),
    }


def run_step(
    step: StepSpec,
    spec: PipelineSpec,
    layout: RunLayout,
    sink: EventSink,
    *,
    override_env: Mapping[str, str] | None = None,
    extra_env: Mapping[str, str] | None = None,
    before_attempt: Callable[[int], None] | None = None,
) -> StepResult:
    stdout_file = layout.stdout_file(step.name)
    stderr_file = layout.stderr_file(step.name)
    env = build_step_env(
        step, spec, layout, override_env=override_env, extra_env=extra_env
    )

    t0 = time.monotonic()

    status = StepStatus.FAILED
    rc: int | None = None
    attempts = 0

    for attempt in range(1, step.retries + 2):
        attempts = attempt
        if before_attempt is not None:
            before_attempt(attempt)
        sink.emit(Event.STEP_STARTED, step=step.name, attempt=attempt)

        mode = "wb" if attempt == 1 else "ab"
        with open(stdout_file, mode) as out_fp, open(stderr_file, mode) as err_fp:
            proc = subprocess.Popen(
                [str(step.entry)],
                cwd=step.root,
                env=env,
                stdout=out_fp,
                stderr=err_fp,
                start_new_session=True,
            )
            try:
                rc = proc.wait(timeout=step.timeout)
            except subprocess.TimeoutExpired:
                killpg(proc)
                status = StepStatus.TIMED_OUT
                rc = None
            else:
                status = StepStatus.SUCCEEDED if rc == 0 else StepStatus.FAILED

        if status is StepStatus.SUCCEEDED:
            break

        if attempt <= step.retries:
            sink.emit(
                Event.STEP_RETRY,
                step=step.name,
                attempt=attempt + 1,
                reason=(
                    f"timeout({step.timeout}s)"
                    if status is StepStatus.TIMED_OUT
                    else f"exit_code({rc})"
                ),
            )

    result = StepResult(
        name=step.name,
        status=status,
        exit_code=rc,
        attempts=attempts,
        duration=time.monotonic() - t0,
        stdout_file=stdout_file,
        stderr_file=stderr_file,
    )
    sink.emit(
        Event.STEP_FINISHED,
        step=step.name,
        status=str(result.status),
        exit_code=result.exit_code,
        attempts=result.attempts,
        duration=round(result.duration, 4),
    )
    return result


def schedule(
    spec: PipelineSpec,
    fn: Callable[[StepSpec], StepResult],
    layout: RunLayout,
    sink: EventSink,
) -> tuple[StepResult, ...]:
    """Generic concurrent DAG scheduler shared by simple and dag executors."""
    step_map = spec.step_map
    sorter = graphlib.TopologicalSorter({s.name: s.needs for s in spec.steps})
    sorter.prepare()

    step_to_result: dict[str, StepResult] = {}
    future_to_step: dict[Future[StepResult], str] = {}
    has_failure = False

    with ThreadPoolExecutor(spec.max_workers) as tpe:
        try:
            while sorter.is_active():
                ready = sorter.get_ready()
                step_to_reason = {
                    name: f"upstream_failed({','.join(bad)})" if bad else "fail_fast"
                    for name in ready
                    if (
                        bad := [
                            d
                            for d in step_map[name].needs
                            if step_to_result[d].status not in OK_STATUSES
                        ]
                    )
                    or (spec.fail_fast and has_failure)
                }
                for name, reason in step_to_reason.items():
                    sink.emit(Event.STEP_SKIPPED, step=name, reason=reason)
                    step_to_result[name] = StepResult(
                        name=name,
                        status=StepStatus.SKIPPED,
                        exit_code=None,
                        attempts=0,
                        duration=0.0,
                        stdout_file=layout.stdout_file(name),
                        stderr_file=layout.stderr_file(name),
                    )
                    sorter.done(name)

                future_to_step |= {
                    tpe.submit(fn, step_map[name]): name
                    for name in ready
                    if name not in step_to_reason
                }
                if not future_to_step:
                    continue

                done, _ = wait(future_to_step, return_when=FIRST_COMPLETED)

                for f in done:
                    name = future_to_step.pop(f)
                    step_to_result[name] = result = f.result()
                    if result.status not in OK_STATUSES:
                        has_failure = True
                    sorter.done(name)

        finally:
            tpe.shutdown(wait=False, cancel_futures=True)

    return tuple(step_to_result[s.name] for s in spec.steps)
