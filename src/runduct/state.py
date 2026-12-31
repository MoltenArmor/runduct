# pyright: standard
"""State and cache directory resolution and run layout persistence.

State root precedence:
1. RUNDUCT_STATE environment variable (explicit override)
2. STATE_DIRECTORY environment variable (systemd StateDirectory=; first ':'-separated path)
3. root user (euid == 0): /var/lib/runduct
4. non-root user: $XDG_STATE_HOME/runduct, defaulting to ~/.local/state/runduct

Cache root precedence:
1. RUNDUCT_CACHE environment variable (explicit override)
2. CACHE_DIRECTORY environment variable (systemd CacheDirectory=; first ':'-separated path)
3. root user (euid == 0): /var/cache/runduct
4. non-root user: $XDG_CACHE_HOME/runduct, defaulting to ~/.cache/runduct
"""

import fcntl
import json
import os
import secrets
import shutil
import stat
import sys
from collections.abc import Generator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import NotRequired, TypedDict, cast

from runduct.models import (
    Event,
    PipelineSpec,
    RunDetail,
    RunStatus,
    RunSummary,
    StepState,
    StepStatus,
)


class ConcurrencyLimitError(RuntimeError):
    """Raised when a pipeline has reached its configured max concurrent runs."""


class _EventRecord(TypedDict):
    event: str
    ts: str
    step: str
    status: str
    duration: float
    exit_code: NotRequired[int | None]
    resume_from: NotRequired[str]
    from_run: NotRequired[str]
    message: NotRequired[str]


@dataclass(frozen=True, slots=True)
class RunLayout:
    run_id: str
    run_dir: Path
    spec_path: Path
    env_path: Path
    events_path: Path
    logs_dir: Path
    cache_dir: Path

    @property
    def artifacts_dir(self) -> Path:
        return self.run_dir / "artifacts"

    @property
    def pipes_dir(self) -> Path:
        return self.run_dir / "pipes"

    @property
    def work_dir(self) -> Path:
        return self.run_dir / "work"

    def stdout_file(self, step: str) -> Path:
        return self.logs_dir / f"{step}.stdout"

    def stderr_file(self, step: str) -> Path:
        return self.logs_dir / f"{step}.stderr"

    @staticmethod
    def artifact_path(run_dir: Path, step: str, output: str) -> Path:
        return run_dir / "artifacts" / step / output

    def artifact_dir(self, step: str, output: str) -> Path:
        return self.artifact_path(self.run_dir, step, output)

    def pipe_file(self, step: str, output: str) -> Path:
        return self.pipes_dir / f"{step}.{output}"

    def notify_file(self, step: str) -> Path:
        return self.work_dir / f".notify-{step}"

    def step_work_dir(self, step: str) -> Path:
        return self.work_dir / step

    def step_cache_dir(self, step: str) -> Path:
        return self.cache_dir / step

    def clean_prior_work(self) -> None:
        """Remove `work/` from finished or crashed prior runs, skipping live concurrent runs."""
        for d in _iter_run_dirs(self.run_dir.parent):
            if d == self.run_dir:
                continue
            work = d / "work"
            if (work.is_symlink() or work.exists()) and not is_run_alive(d):
                remove_dir(work)


def _iter_run_dirs(runs_dir: Path) -> Generator[Path, None, None]:
    return (
        p
        for p in runs_dir.iterdir()
        if not p.name.startswith(".") and not p.is_symlink() and p.is_dir()
    )


def _update_latest(runs_dir: Path, run_id: str) -> None:
    tmp = runs_dir / f".latest.{secrets.token_hex(4)}.tmp"
    try:
        tmp.symlink_to(run_id, target_is_directory=True)
        tmp.replace(runs_dir / "latest")
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _ignore_missing(_fn: object, _path: object, exc: BaseException) -> None:
    if not isinstance(exc, FileNotFoundError):
        raise exc


def _ensure_rwx(root: Path) -> None:
    """Grant owner rwx on real directories inside `root` (never crossing symlinks or `root.parent`)."""
    stack = [root]
    while stack:
        cur = stack.pop()
        try:
            st = cur.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISDIR(st.st_mode):
            continue
        if (mode := stat.S_IMODE(st.st_mode)) & 0o700 != 0o700:
            try:
                cur.chmod(mode | 0o700)
            except FileNotFoundError:
                continue
        try:
            stack.extend(cur.iterdir())
        except FileNotFoundError:
            continue


def remove_dir(path: Path) -> None:
    """Remove any existing directory or symlink at `path` (idempotent, concurrency-safe)."""
    try:
        if path.is_symlink():
            path.unlink(missing_ok=True)
        elif path.exists():
            try:
                shutil.rmtree(path, onexc=_ignore_missing)
            except PermissionError:
                _ensure_rwx(path)
                shutil.rmtree(path, onexc=_ignore_missing)
    except FileNotFoundError:
        pass


def reset_dir(path: Path) -> None:
    """Remove any existing entry at `path` and recreate an empty directory."""
    remove_dir(path)
    path.mkdir(parents=True, exist_ok=True)


def _referenced_runs(run_dir: Path, runs_root: Path) -> frozenset[str]:
    """Find prior run IDs referenced by symlinked `artifacts/<step>/<port>` entries."""
    if not (artifacts_dir := run_dir / "artifacts").is_dir():
        return frozenset()
    refs: set[str] = set()
    try:
        step_dirs = [*artifacts_dir.iterdir()]
    except OSError:
        return frozenset()
    for step_dir in step_dirs:
        if not step_dir.is_dir() or step_dir.is_symlink():
            continue
        try:
            ports = [*step_dir.iterdir()]
        except OSError:
            continue
        for port in ports:
            if not port.is_symlink():
                continue
            try:
                target = port.resolve()
            except OSError:
                continue
            if (
                target.is_relative_to(runs_root)
                and (parts := target.relative_to(runs_root).parts)
                and parts[0] != run_dir.name
            ):
                refs.add(parts[0])
    return frozenset(refs)


def _try_remove_run(run_dir: Path) -> bool:
    """Remove `run_dir` only after acquiring an exclusive non-blocking lock on `.lock`."""
    try:
        fd = os.open(run_dir / ".lock", os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        if not run_dir.exists():
            return False
        remove_dir(run_dir)
        return True

    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return False
    except BaseException:
        os.close(fd)
        raise

    try:
        remove_dir(run_dir)
    finally:
        os.close(fd)
    return True


def _has_active_slots(runs_dir: Path) -> bool:
    if not (slots_dir := runs_dir / ".slots").is_dir():
        return False
    try:
        lock_files = [p for p in slots_dir.iterdir() if p.is_file()]
    except OSError:
        return True
    for lock_file in lock_files:
        try:
            fd = os.open(lock_file, os.O_RDONLY | os.O_CLOEXEC)
        except FileNotFoundError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        finally:
            os.close(fd)
    return False


def _prune_runs_dir(
    runs_dir: Path,
    keep: int,
    *,
    protect: frozenset[str] = frozenset(),
) -> tuple[str, ...]:
    """Delete oldest finished runs beyond `keep`, preserving live runs and `--resume` targets."""
    if keep < 0:
        raise ValueError(f"keep must be >= 0, got: {keep}")
    if not runs_dir.is_dir():
        return ()

    runs_root, all_runs = (
        runs_dir.resolve(),
        sorted(_iter_run_dirs(runs_dir), key=lambda p: p.name, reverse=True),
    )

    keep_names = {
        *(d.name for d in all_runs[:keep]),
        *protect,
        *(d.name for d in all_runs if is_run_alive(d)),
    }
    if keep > 0 and (latest := runs_dir / "latest").is_symlink():
        try:
            target = latest.resolve()
        except OSError:
            target = None
        if target is not None and target.parent == runs_root and target.is_dir():
            keep_names.add(target.name)

    # Transitively protect upstream runs referenced by kept runs' symlinked artifacts.
    queue = [*keep_names]
    while queue:
        cur = queue.pop()
        for ref in _referenced_runs(runs_dir / cur, runs_root):
            if ref not in keep_names and (runs_dir / ref).is_dir():
                keep_names.add(ref)
                queue.append(ref)
    del queue, runs_root

    removed = tuple(
        d.name
        for d in reversed(all_runs)
        if d.name not in keep_names and _try_remove_run(d)
    )
    del all_runs, keep_names

    if keep == 0:
        if (latest := runs_dir / "latest").is_symlink() and not latest.exists():
            latest.unlink(missing_ok=True)
        try:
            remaining = [*runs_dir.iterdir()]
        except OSError:
            remaining = None
        if remaining == [runs_dir / ".slots"] and not _has_active_slots(runs_dir):
            remove_dir(runs_dir / ".slots")
        try:
            runs_dir.rmdir()
        except OSError:
            pass

    return removed


def prune_runs(
    pipeline_id: str,
    keep: int,
    state_root: Path | None = None,
) -> tuple[str, ...]:
    """Prune old finished runs for a pipeline, returning removed run IDs."""
    return _prune_runs_dir(resolve_state_root(state_root) / "runs" / pipeline_id, keep)


def is_run_alive(run_dir: Path) -> bool:
    """Return True iff the run's exclusive liveness lock is currently held."""
    try:
        fd = os.open(run_dir / ".lock", os.O_RDONLY | os.O_CLOEXEC)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False


def resolve_state_root(state_root: Path | None = None) -> Path:
    if state_root is not None:
        return state_root.expanduser().resolve()

    if (raw := os.getenv("RUNDUCT_STATE")) is not None:
        if not (v := raw.strip()):
            raise ValueError("Environment variable RUNDUCT_STATE is set but empty")
        return Path(v).expanduser().resolve()

    if (raw := os.getenv("STATE_DIRECTORY")) is not None and (
        v := raw.split(":", 1)[0].strip()
    ):
        return Path(v).expanduser().resolve()

    if os.geteuid() == 0:
        return Path("/var/lib/runduct")

    if (xdg := os.getenv("XDG_STATE_HOME")) is not None and (v := xdg.strip()):
        return Path(v).expanduser().resolve() / "runduct"

    return Path.home() / ".local" / "state" / "runduct"


def resolve_cache_root(cache_root: Path | None = None) -> Path:
    if cache_root is not None:
        return cache_root.expanduser().resolve()

    if (raw := os.getenv("RUNDUCT_CACHE")) is not None:
        if not (v := raw.strip()):
            raise ValueError("Environment variable RUNDUCT_CACHE is set but empty")
        return Path(v).expanduser().resolve()

    if (raw := os.getenv("CACHE_DIRECTORY")) is not None and (
        v := raw.split(":", 1)[0].strip()
    ):
        return Path(v).expanduser().resolve()

    if os.geteuid() == 0:
        return Path("/var/cache/runduct")

    if (xdg := os.getenv("XDG_CACHE_HOME")) is not None and (v := xdg.strip()):
        return Path(v).expanduser().resolve() / "runduct"

    return Path.home() / ".cache" / "runduct"


@contextmanager
def _acquire_slot(
    runs_dir: Path,
    pipeline_id: str,
    limit: int | None,
) -> Generator[None, None, None]:
    """Acquire an exclusive non-blocking slot lock in `<runs_dir>/.slots/` (fail-fast)."""
    if limit is None:
        yield
    else:
        slots_dir = runs_dir / ".slots"
        slots_dir.mkdir(parents=True, exist_ok=True)

        held: int | None = None
        for idx in range(limit):
            fd = os.open(
                slots_dir / f"slot-{idx}.lock",
                os.O_CREAT | os.O_RDWR | os.O_CLOEXEC,
                0o644,
            )
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(fd)
                continue
            except BaseException:
                os.close(fd)
                raise
            held = fd
            break

        if held is None:
            raise ConcurrencyLimitError(
                f"Pipeline {pipeline_id!r} reached concurrency limit ({limit})"
            )

        try:
            yield
        finally:
            os.close(held)


@contextmanager
def open_run(
    spec: PipelineSpec,
    state_root: Path | None = None,
    cache_root: Path | None = None,
) -> Generator[RunLayout, None, None]:
    """Acquire concurrency slot (fail-fast), publish a locked run dir, and release locks on exit."""
    resolved_state = resolve_state_root(state_root)
    runs_dir = resolved_state / "runs" / spec.id

    with ExitStack() as stack:
        stack.enter_context(_acquire_slot(runs_dir, spec.id, spec.concurrency))

        runs_dir.mkdir(parents=True, exist_ok=True)
        run_id = (
            f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{secrets.token_hex(3)}"
        )
        tmp_dir, run_dir = runs_dir / f".{run_id}.tmp", runs_dir / run_id

        cache = (
            resolved_state / "cache"
            if cache_root is None
            and state_root is not None
            and os.getenv("RUNDUCT_CACHE") is None
            else resolve_cache_root(cache_root)
        )
        del resolved_state

        lock_fd: int | None = None
        try:
            tmp_dir.mkdir(exist_ok=False)
            lock_fd = os.open(
                tmp_dir / ".lock",
                os.O_CREAT | os.O_RDWR | os.O_CLOEXEC,
                0o644,
            )
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

            (tmp_dir / "logs").mkdir()
            (tmp_dir / "spec.json").write_text(
                json.dumps(spec.to_json(), ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )
            tmp_dir.rename(run_dir)
        except BaseException:
            if lock_fd is not None:
                os.close(lock_fd)
            remove_dir(tmp_dir)
            raise
        del tmp_dir

        stack.callback(os.close, lock_fd)
        del lock_fd
        _update_latest(runs_dir, run_id)

        try:
            yield RunLayout(
                run_id=run_id,
                run_dir=run_dir,
                spec_path=run_dir / "spec.json",
                env_path=run_dir / "env.json",
                events_path=run_dir / "events.jsonl",
                logs_dir=run_dir / "logs",
                cache_dir=cache / spec.id,
            )
        finally:
            if spec.history is not None:
                try:
                    _prune_runs_dir(runs_dir, spec.history, protect=frozenset({run_id}))
                except OSError as exc:
                    sys.stderr.write(f"runduct: warning: history prune failed: {exc}\n")


def resolve_run(
    pipeline_id: str,
    run_id: str,
    state_root: Path | None = None,
) -> Path:
    runs_dir = resolve_state_root(state_root) / "runs" / pipeline_id
    if not run_id.startswith(".") and (target := runs_dir / run_id).is_dir():
        if (resolved := target.resolve()).parent == runs_dir.resolve():
            return resolved
        raise ValueError(f"Invalid run_id {run_id!r} for pipeline {pipeline_id!r}")

    if run_id == "latest":
        if (
            runs_dir.is_dir()
            and (
                latest := max(
                    _iter_run_dirs(runs_dir), key=lambda p: p.name, default=None
                )
            )
            is not None
        ):
            return latest
        raise FileNotFoundError(f"No runs found for {pipeline_id}")

    raise FileNotFoundError(f"Run directory not found: {runs_dir / run_id}")


def _iter_events(run_dir: Path) -> Generator[_EventRecord, None, None]:
    if not (events_path := run_dir / "events.jsonl").is_file():
        return
    try:
        lines = events_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return
    for line in lines:
        if not line.strip():
            continue
        try:
            yield cast(_EventRecord, cast(object, json.loads(line)))
        except ValueError:
            continue


def _load_run_env(run_dir: Path) -> Mapping[str, str]:
    try:
        if not isinstance(
            raw := cast(
                object, json.loads((run_dir / "env.json").read_text(encoding="utf-8"))
            ),
            dict,
        ):
            return {}
    except (OSError, ValueError):
        return {}
    return {
        k: v
        for k, v in cast(dict[object, object], raw).items()
        if isinstance(k, str) and isinstance(v, str)
    }


def load_step_statuses(run_dir: Path) -> Mapping[str, StepStatus]:
    return {k: s.status for k, s in _load_detail("", run_dir).steps.items()}


def _load_summary(pipeline_id: str, run_dir: Path) -> RunSummary:
    # Probe liveness before reading events.jsonl so a run that flushes
    # RUN_FINISHED and then releases `.lock` can never be misread as crashed.
    alive = is_run_alive(run_dir)
    status: RunStatus | None = None
    started_at: str | None = None
    finished_at: str | None = None
    duration: float | None = None
    resume_from: str | None = None

    for ev in _iter_events(run_dir):
        match ev["event"]:
            case Event.RUN_STARTED:
                started_at, resume_from = ev["ts"], ev.get("resume_from")
            case Event.RUN_FINISHED:
                finished_at, status, duration = (
                    ev["ts"],
                    RunStatus(ev["status"]),
                    float(ev["duration"]),
                )
            case _:
                pass

    return RunSummary(
        run_id=run_dir.name,
        pipeline_id=pipeline_id,
        status=(
            status
            if status is not None
            else (RunStatus.RUNNING if alive else RunStatus.FAILED)
        ),
        started_at=started_at,
        finished_at=finished_at,
        duration=duration,
        run_dir=run_dir,
        resume_from=resume_from,
    )


def _load_detail(pipeline_id: str, run_dir: Path) -> RunDetail:
    # Probe liveness before reading events.jsonl so a run that flushes
    # RUN_FINISHED and then releases `.lock` can never be misread as crashed.
    alive = is_run_alive(run_dir)
    run_status: RunStatus | None = None
    started_at: str | None = None
    finished_at: str | None = None
    duration: float | None = None
    resume_from: str | None = None

    (
        step_to_status,
        step_to_duration,
        step_to_exit_code,
        step_to_cached_from,
        step_to_notification,
    ) = (
        dict[str, StepStatus](),
        dict[str, float](),
        dict[str, int | None](),
        dict[str, str](),
        dict[str, str](),
    )

    for ev in _iter_events(run_dir):
        match ev["event"]:
            case Event.RUN_STARTED:
                started_at, resume_from = ev["ts"], ev.get("resume_from")
            case Event.RUN_FINISHED:
                finished_at, run_status, duration = (
                    ev["ts"],
                    RunStatus(ev["status"]),
                    float(ev["duration"]),
                )
            case Event.STEP_STARTED:
                step = ev["step"]
                step_to_status[step] = StepStatus.RUNNING
                step_to_duration.pop(step, None)
                step_to_exit_code.pop(step, None)
                step_to_cached_from.pop(step, None)
                step_to_notification.pop(step, None)
            case Event.STEP_NOTIFY:
                step = ev["step"]
                if (raw := ev.get("message")) is not None and (msg := raw.strip()):
                    step_to_notification[step] = msg
                else:
                    step_to_notification.pop(step, None)
            case Event.STEP_FINISHED:
                step = ev["step"]
                step_to_status[step] = StepStatus(ev["status"])
                if (raw_dur := ev.get("duration")) is not None:
                    step_to_duration[step] = float(raw_dur)
                if "exit_code" in ev:
                    step_to_exit_code[step] = ev["exit_code"]
            case Event.STEP_CACHED:
                step = ev["step"]
                step_to_status[step] = StepStatus.CACHED
                if (raw := ev.get("from_run")) is not None and (
                    from_run := raw.strip()
                ):
                    step_to_cached_from[step] = from_run
            case Event.STEP_SKIPPED:
                step_to_status[ev["step"]] = StepStatus.SKIPPED
            case _:
                pass

    final_status = (
        run_status
        if run_status is not None
        else (RunStatus.RUNNING if alive else RunStatus.FAILED)
    )
    return RunDetail(
        summary=RunSummary(
            run_id=run_dir.name,
            pipeline_id=pipeline_id,
            status=final_status,
            started_at=started_at,
            finished_at=finished_at,
            duration=duration,
            run_dir=run_dir,
            resume_from=resume_from,
        ),
        steps={
            name: StepState(
                status=(
                    StepStatus.FAILED
                    if final_status is not RunStatus.RUNNING
                    and st is StepStatus.RUNNING
                    else st
                ),
                duration=step_to_duration.get(name),
                exit_code=step_to_exit_code.get(name),
                cached_from=step_to_cached_from.get(name),
                notification=step_to_notification.get(name),
            )
            for name, st in step_to_status.items()
        },
        env=_load_run_env(run_dir),
    )


def load_run(
    pipeline_id: str,
    run_id: str = "latest",
    state_root: Path | None = None,
) -> RunDetail:
    return _load_detail(
        pipeline_id,
        resolve_run(pipeline_id, run_id, state_root=state_root),
    )


def load_runs(
    pipeline_id: str,
    state_root: Path | None = None,
) -> tuple[RunSummary, ...]:
    if not (runs_dir := resolve_state_root(state_root) / "runs" / pipeline_id).is_dir():
        return ()

    return tuple(
        _load_summary(pipeline_id, d)
        for d in sorted(
            _iter_run_dirs(runs_dir),
            key=lambda p: p.name,
            reverse=True,
        )
    )
