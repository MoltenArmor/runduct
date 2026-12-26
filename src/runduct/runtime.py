# pyright: standard
"""Shared runtime primitives: event logging, process groups, and DAG scheduling."""

import graphlib
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Generator, Iterable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Self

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
from runduct.state import RunLayout, reset_dir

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
        "XDG_CACHE_HOME",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_RUNTIME_DIR",
        "CACHE_DIRECTORY",
        "RUNTIME_DIRECTORY",
        "STATE_DIRECTORY",
        "LOGS_DIRECTORY",
        "CONFIGURATION_DIRECTORY",
        "CREDENTIALS_DIRECTORY",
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
            return (
                f"[{ts}] START {fields['step']}"
                f"{f' (attempt {a})' if (a := fields.get('attempt')) is not None and a != 1 else ''}"
            )
        case Event.STEP_NOTIFY:
            return (
                f"[{ts}] NOTIFY {fields['step']}: {msg}"
                if (msg := str(fields["message"]))
                else f"[{ts}] NOTIFY {fields['step']} (cleared)"
            )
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
    if not (live := [proc for proc in procs if proc.poll() is None]):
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


class RunCtrl:
    """Thread-safe coordinator for graceful stop and live step subprocesses."""

    def __init__(self) -> None:
        self._stopped = threading.Event()
        self._lock = threading.Lock()
        self._procs: set[subprocess.Popen[bytes]] = set()

    @property
    def is_stopped(self) -> bool:
        return self._stopped.is_set()

    def mark_stopped(self) -> None:
        self._stopped.set()

    def stop(self) -> None:
        self._stopped.set()
        with self._lock:
            procs = tuple(self._procs)
        killpg_many(procs)

    @contextmanager
    def track(self, proc: subprocess.Popen[bytes]) -> Generator[None, None, None]:
        with self._lock:
            self._procs.add(proc)
        try:
            yield
        finally:
            with self._lock:
                self._procs.discard(proc)


@contextmanager
def _trap_sigterm(ctrl: RunCtrl) -> Generator[None, None, None]:
    """Translate SIGTERM into KeyboardInterrupt on the main thread (one-shot)."""
    if threading.current_thread() is not threading.main_thread():
        yield
    else:
        prev = signal.getsignal(signal.SIGTERM)

        def on_sigterm(_signum: int, _frame: object) -> None:
            ctrl.mark_stopped()
            signal.signal(signal.SIGTERM, prev)
            raise KeyboardInterrupt

        signal.signal(signal.SIGTERM, on_sigterm)
        try:
            yield
        finally:
            signal.signal(signal.SIGTERM, prev)


def build_step_env(
    step: StepSpec,
    spec: PipelineSpec,
    layout: RunLayout,
    *,
    override_env: Mapping[str, str] | None = None,
    extra_env: Mapping[str, str] | None = None,
) -> Mapping[str, str]:
    env = {k: v for k in BASE_ENV_KEYS if (v := os.getenv(k)) is not None}
    if (
        "XDG_CACHE_HOME" not in env
        and (raw_cache := env.get("CACHE_DIRECTORY")) is not None
        and (cache_dir := raw_cache.split(":", 1)[0].strip())
    ):
        env["XDG_CACHE_HOME"] = cache_dir
    for item in spec.env:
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
        "RUNDUCT_STEP_DIR": str(step.root),
        "RUNDUCT_WORK_DIR": str(layout.step_work_dir(step.name)),
        "RUNDUCT_CACHE_DIR": str(layout.step_cache_dir(step.name)),
        "RUNDUCT_NOTIFY": str(layout.notify_file(step.name)),
    }


@contextmanager
def open_notify_pipe(
    step_name: str,
    layout: RunLayout,
    sink: EventSink,
) -> Generator[Path, None, None]:
    """Create a per-step FIFO sideband channel for RUNDUCT_NOTIFY notifications."""
    fifo = layout.notify_file(step_name)
    fifo.parent.mkdir(parents=True, exist_ok=True)
    fifo.unlink(missing_ok=True)
    os.mkfifo(fifo, 0o600)

    def emit(raw: bytes, *, overflow: bool) -> None:
        if overflow:
            msg = "Warning: message too long."
        else:
            msg = raw.decode("utf-8", errors="replace").strip()
            if len(msg) > 64:
                msg = "Warning: message too long."
        sink.emit(Event.STEP_NOTIFY, step=step_name, message=msg)
        _sd_notify(
            f"STATUS={step_name}: {msg}" if msg else f"STATUS=run_id={layout.run_id}"
        )

    def reader(fd: int) -> None:
        with open(fd, "rb") as fp:
            overflow = False
            while raw := fp.readline(4097):
                if len(raw) > 4096 and not raw.endswith(b"\n"):
                    overflow = True
                    continue
                emit(raw, overflow=overflow or len(raw) > 4096)
                overflow = False
            if overflow:
                emit(b"", overflow=True)

    r_fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        w_fd = os.open(fifo, os.O_WRONLY | os.O_CLOEXEC)
    except BaseException:
        os.close(r_fd)
        fifo.unlink(missing_ok=True)
        raise

    os.set_blocking(r_fd, True)
    thread = threading.Thread(
        target=reader,
        args=(r_fd,),
        name=f"notify-{step_name}",
        daemon=True,
    )
    thread.start()
    try:
        yield fifo
    finally:
        os.close(w_fd)
        thread.join(timeout=0.5)
        fifo.unlink(missing_ok=True)


def wait_proc(
    proc: subprocess.Popen[bytes],
    timeout: float | None,
) -> tuple[StepStatus, int | None]:
    """Wait for a step process group, killing the whole group on timeout."""
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        killpg_many((proc,))
        return StepStatus.TIMED_OUT, None
    return (StepStatus.SUCCEEDED if rc == 0 else StepStatus.FAILED), rc


def finish_step(
    step: StepSpec,
    status: StepStatus,
    exit_code: int | None,
    attempts: int,
    duration: float,
    layout: RunLayout,
    sink: EventSink,
) -> StepResult:
    """Build a StepResult and emit the corresponding STEP_FINISHED event."""
    sink.emit(
        Event.STEP_FINISHED,
        step=step.name,
        status=str(status),
        exit_code=exit_code,
        attempts=attempts,
        duration=round(duration, 4),
    )
    return StepResult(
        name=step.name,
        status=status,
        exit_code=exit_code,
        attempts=attempts,
        duration=duration,
        stdout_file=layout.stdout_file(step.name),
        stderr_file=layout.stderr_file(step.name),
    )


def run_step(
    step: StepSpec,
    spec: PipelineSpec,
    layout: RunLayout,
    sink: EventSink,
    *,
    ctrl: RunCtrl,
    capture: bool = True,
    override_env: Mapping[str, str] | None = None,
    extra_env: Mapping[str, str] | None = None,
    before_attempt: Callable[[int], None] | None = None,
) -> StepResult:
    stdout_file, stderr_file, work_dir, cache_dir = (
        layout.stdout_file(step.name),
        layout.stderr_file(step.name),
        layout.step_work_dir(step.name),
        layout.step_cache_dir(step.name),
    )
    env = build_step_env(
        step, spec, layout, override_env=override_env, extra_env=extra_env
    )

    t0, status, attempts = time.monotonic(), StepStatus.FAILED, 0
    rc: int | None = None

    for attempt in range(1, step.retries + 2):
        if ctrl.is_stopped:
            break
        attempts = attempt
        reset_dir(work_dir)
        cache_dir.mkdir(parents=True, exist_ok=True)
        if before_attempt is not None:
            before_attempt(attempt)
        sink.emit(Event.STEP_STARTED, step=step.name, attempt=attempt)

        mode = "wb" if attempt == 1 else "ab"
        with ExitStack() as stack:
            stack.enter_context(open_notify_pipe(step.name, layout, sink))
            proc = subprocess.Popen(
                [str(step.entry)],
                cwd=work_dir,
                env=env,
                stdout=(
                    stack.enter_context(open(stdout_file, mode)) if capture else None
                ),
                stderr=(
                    stack.enter_context(open(stderr_file, mode)) if capture else None
                ),
                start_new_session=True,
            )
            with ctrl.track(proc):
                try:
                    if ctrl.is_stopped:
                        raise KeyboardInterrupt
                    status, rc = wait_proc(proc, step.timeout)
                except KeyboardInterrupt:
                    ctrl.stop()
                    status, rc = StepStatus.FAILED, proc.returncode

        if status is StepStatus.SUCCEEDED or ctrl.is_stopped:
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

    return finish_step(step, status, rc, attempts, time.monotonic() - t0, layout, sink)


def schedule(
    spec: PipelineSpec,
    fn: Callable[[StepSpec], StepResult],
    layout: RunLayout,
    sink: EventSink,
    *,
    ctrl: RunCtrl,
) -> tuple[StepResult, ...]:
    """Generic concurrent DAG scheduler shared by simple and artifact executors."""
    step_map, sorter = (
        spec.step_map,
        graphlib.TopologicalSorter({s.name: s.needs for s in spec.steps}),
    )
    sorter.prepare()

    step_to_result, future_to_step, has_failure = (
        dict[str, StepResult](),
        dict[Future[StepResult], str](),
        False,
    )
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
                del ready, step_to_reason
                if not future_to_step:
                    continue

                done, _ = wait(future_to_step, return_when=FIRST_COMPLETED)

                for f in done:
                    name = future_to_step.pop(f)
                    step_to_result[name] = result = f.result()
                    if result.status not in OK_STATUSES:
                        has_failure = True
                    sorter.done(name)

        except KeyboardInterrupt:
            ctrl.stop()
            for f, name in future_to_step.items():
                step_to_result[name] = f.result()
        finally:
            tpe.shutdown(wait=False, cancel_futures=True)

    return tuple(step_to_result[s.name] for s in spec.steps if s.name in step_to_result)


def _sd_notify(state: str) -> None:
    """Send a systemd sd_notify datagram if NOTIFY_SOCKET is set (no-op otherwise)."""
    if not (addr := os.getenv("NOTIFY_SOCKET")):
        return
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.sendto(
                state.encode("utf-8"),
                "\0" + addr[1:] if addr.startswith("@") else addr,
            )
    except OSError:
        pass


def resolve_target_step(spec: PipelineSpec, step: str | None) -> StepSpec | None:
    if step is None:
        return None
    if (target := spec.step_map.get(step)) is None:
        raise ValueError(f"Unknown step {step!r} in pipeline {spec.id!r}")
    return target


def execute_run(
    spec: PipelineSpec,
    layout: RunLayout,
    body: Callable[[EventSink, RunCtrl], tuple[StepResult, ...]],
    *,
    json_stream: bool = False,
    capture: bool = True,
    step: str | None = None,
    resume_from: str | None = None,
    override_env: Mapping[str, str] | None = None,
) -> RunResult:
    """Shared run lifecycle: emit RUN_STARTED, invoke executor body, emit RUN_FINISHED."""
    if json_stream and not capture:
        raise ValueError("--no-capture and --json are mutually exclusive")
    t0, ctrl = time.monotonic(), RunCtrl()

    if override_env:
        with os.fdopen(
            os.open(
                layout.env_path,
                os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_CLOEXEC,
                0o600,
            ),
            "w",
            encoding="utf-8",
        ) as fp:
            json.dump(dict(override_env), fp, ensure_ascii=False, indent=2)
            fp.write("\n")

    with _trap_sigterm(ctrl), EventSink(layout, json_stream=json_stream) as sink:
        sink.emit(
            Event.RUN_STARTED,
            **{
                "pipeline_id": spec.id,
                "kind": str(spec.kind),
                "run_dir": str(layout.run_dir),
                **({"resume_from": resume_from} if resume_from is not None else {}),
                **({"step": step} if step is not None else {}),
                **({"env_keys": [*override_env]} if override_env else {}),
            },
        )

        _sd_notify(f"READY=1\nSTATUS=run_id={layout.run_id}")

        try:
            steps = body(sink, ctrl)
        except KeyboardInterrupt:
            ctrl.stop()
            steps = ()

        duration, status = (
            time.monotonic() - t0,
            RunStatus.OK
            if (
                not ctrl.is_stopped
                or (spec.kind is PipelineKind.STREAM and len(steps) == len(spec.steps))
            )
            and all(r.status in OK_STATUSES for r in steps)
            else RunStatus.FAIL,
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
