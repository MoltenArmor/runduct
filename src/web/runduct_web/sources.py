# pyright: standard
"""Async subprocess, sidecar, and read-only file adapters for runduct-web."""

import asyncio
import contextlib
import itertools
import json
import os
import re
import sys
import threading
import time
from collections import defaultdict
from collections.abc import AsyncGenerator, Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Self, cast, final

from inotify.adapters import Inotify
from inotify.calls import InotifyError
from inotify.constants import (
    IN_CLOSE_WRITE,
    IN_CREATE,
    IN_DELETE,
    IN_DELETE_SELF,
    IN_MODIFY,
    IN_MOVED_TO,
)

from runduct_web.models import (
    JournalBatch,
    JournalEntry,
    JournalRecord,
    PipelinePayload,
    PipelineView,
    RunDetailPayload,
    RunDetailView,
    RunPayload,
    RunView,
    StepLogs,
    UnitListEntry,
    UnitSnapshot,
    UnitState,
    WebConfig,
)

type JSON = dict[str, JSON] | list[JSON] | str | int | float | bool | None


class SidecarError(RuntimeError):
    """Structured error returned by a JSON Lines sidecar response."""

    def __init__(self, code: str, parameters: JSON) -> None:
        self.code = code
        self.parameters = parameters
        super().__init__(
            f"{code}: {detail}"
            if isinstance(parameters, dict)
            and isinstance(detail := parameters.get("detail"), str)
            else f"{code}: {parameters}"
        )


@final
class AsyncSidecar:
    """Multiplexed async client for a stdin/stdout JSON Lines sidecar process."""

    def __init__(
        self,
        argv: Sequence[str],
        *,
        limit: int = 4 * 1024 * 1024,
    ) -> None:
        self._argv: tuple[str, ...] = tuple(argv)
        self._limit = limit
        self._proc: asyncio.subprocess.Process | None = None
        self._reader: asyncio.Task[None] | None = None
        self._err: Exception | None = None
        self._closed = False
        self._start_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._id = itertools.count(1)
        self._pending: dict[int, asyncio.Future[JSON]] = {}

    async def _teardown(self) -> None:
        proc, reader = self._proc, self._reader
        self._proc, self._reader = None, None
        if proc is None:
            return
        if proc.stdin is not None and not proc.stdin.is_closing():
            proc.stdin.close()
            with contextlib.suppress(BrokenPipeError, ConnectionResetError, OSError):
                await proc.stdin.wait_closed()
        if proc.returncode is None:
            try:
                async with asyncio.timeout(2.0):
                    _ = await proc.wait()
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                _ = await proc.wait()
        if reader is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await reader

    async def start(self) -> Self:
        if self._closed:
            raise RuntimeError("Sidecar is closed")
        if self._proc is not None and self._err is None:
            return self
        async with self._start_lock:
            if self._closed:
                raise RuntimeError("Sidecar is closed")
            if self._proc is not None and self._err is None:
                return self
            await self._teardown()
            self._err = None
            proc = await asyncio.create_subprocess_exec(
                *self._argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=sys.stderr,
                limit=self._limit,
            )
            self._proc, self._reader = proc, asyncio.create_task(self._read(proc))
        return self

    async def _read(self, proc: asyncio.subprocess.Process) -> None:
        if proc.stdout is None:
            raise RuntimeError("Failed to open sidecar stdout")
        err: Exception = RuntimeError("Sidecar exited unexpectedly")
        try:
            async for raw in proc.stdout:
                if not isinstance(loaded := cast(object, json.loads(raw)), dict):
                    raise TypeError("Sidecar response must be a JSON object")
                resp = cast(dict[str, JSON], loaded)
                if not isinstance(resp_id := resp.get("id"), int) or isinstance(
                    resp_id, bool
                ):
                    raise TypeError(f"Invalid sidecar response id: {resp_id!r}")
                if (fut := self._pending.pop(resp_id, None)) is None or fut.done():
                    continue
                params = p if (p := resp.get("parameters")) is not None else {}
                if (err_name := resp.get("error")) is not None:
                    fut.set_exception(SidecarError(str(err_name), params))
                else:
                    fut.set_result(params)
        except Exception as exc:  # noqa: BLE001
            err = exc
        finally:
            if self._proc is proc:
                self._err = err
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(err)

    async def call(
        self,
        method: str,
        *,
        timeout: float = 10.0,
        **params: JSON,
    ) -> JSON:
        _ = await self.start()
        fut, id_ = (
            asyncio.get_running_loop().create_future(),
            next(self._id),
        )

        try:
            async with asyncio.timeout(timeout):
                async with self._write_lock:
                    if self._closed:
                        raise RuntimeError("Sidecar is closed")
                    if (proc := self._proc) is None or self._err is not None:
                        raise (
                            self._err
                            if self._err is not None
                            else RuntimeError("Sidecar exited unexpectedly")
                        )
                    if proc.stdin is None:
                        raise RuntimeError("Failed to open sidecar stdin")
                    self._pending[id_] = fut
                    try:
                        proc.stdin.write(
                            (
                                json.dumps(
                                    {
                                        "id": id_,
                                        "method": method,
                                        "parameters": payload,
                                    }
                                    if (
                                        payload := {
                                            k: v
                                            for k, v in params.items()
                                            if v is not None
                                        }
                                    )
                                    else {"id": id_, "method": method}
                                )
                                + "\n"
                            ).encode("utf-8")
                        )
                        await proc.stdin.drain()
                    except OSError as exc:
                        if self._proc is proc and self._err is None:
                            self._err = exc
                        raise
                return await fut
        finally:
            _ = self._pending.pop(id_, None)

    async def close(self) -> None:
        self._closed = True
        async with self._start_lock:
            await self._teardown()

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class Runduct:
    """Async adapter over a persistent `runduct --sidecar` subprocess."""

    def __init__(self, cfg: WebConfig) -> None:
        self._cfg = cfg
        self._sidecar = AsyncSidecar((cfg.runduct_bin, "--sidecar"))

    async def start(self) -> Self:
        _ = await self._sidecar.start()
        return self

    async def close(self) -> None:
        await self._sidecar.close()

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def fetch_pipelines(self) -> tuple[PipelineView, ...]:
        """Scan pipelines_dir via `runduct --sidecar` `list`."""
        resp = await self._sidecar.call("list", root=str(self._cfg.pipelines_dir))
        if not isinstance(resp, dict) or not isinstance(
            items := resp.get("pipelines"), list
        ):
            raise TypeError("Invalid sidecar response for 'list'")
        return tuple(
            PipelineView.from_json(item)
            for item in cast(list[PipelinePayload], cast(object, items))
        )

    async def fetch_runs(self, pipeline_id: str) -> tuple[RunView, ...]:
        """List historical runs via `runduct --sidecar` `runs`."""
        try:
            resp = await self._sidecar.call(
                "runs",
                pipeline_dir=pipeline_id,
                state_root=str(self._cfg.state_base / pipeline_id),
            )
        except OSError, RuntimeError:
            return ()
        if not isinstance(resp, dict) or not isinstance(
            items := resp.get("runs"), list
        ):
            return ()
        return tuple(
            RunView.from_json(item)
            for item in cast(list[RunPayload], cast(object, items))
        )

    async def fetch_run(
        self,
        pipeline_id: str,
        run_id: str,
    ) -> RunDetailView | None:
        """Fetch single-run details via `runduct --sidecar` `show`."""
        try:
            resp = await self._sidecar.call(
                "show",
                pipeline_dir=pipeline_id,
                run_id=run_id,
                state_root=str(self._cfg.state_base / pipeline_id),
            )
        except OSError, RuntimeError:
            return None
        if not isinstance(resp, dict):
            return None
        return RunDetailView.from_json(cast(RunDetailPayload, cast(object, resp)))


async def _run_cmd(
    cmd: tuple[str, ...],
    *,
    env: Mapping[str, str] | None = None,
    timeout: float = 10.0,
) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        env=dict(env) if env is not None else None,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(timeout):
            stdout, stderr = await proc.communicate()
    except BaseException:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            with contextlib.suppress(ProcessLookupError):
                _ = await proc.wait()
        raise
    assert proc.returncode is not None
    return (
        proc.returncode,
        stdout.decode("utf-8", errors="replace"),
        stderr.decode("utf-8", errors="replace"),
    )


class Systemd:
    """System-level systemd & journald async adapter."""

    @staticmethod
    async def fetch_units(pipelines: tuple[PipelineView, ...]) -> UnitSnapshot:
        """Batch-query busy runduct units (transient + static) grouped by pipeline ID."""
        if not pipelines:
            return UnitSnapshot()
        try:
            returncode, stdout, stderr = await _run_cmd(
                (
                    "systemctl",
                    "--system",
                    "list-units",
                    f"--state={','.join(UnitState.BUSY_STATES)}",
                    "--no-pager",
                    "--output=json",
                    "--",
                    "runduct-run-*.service",
                    "runduct@*.service",
                    "runduct-stream@*.service",
                )
            )
        except OSError as exc:
            return UnitSnapshot(error=str(exc))

        if returncode != 0:
            return UnitSnapshot(error=stderr.strip() or f"exit {returncode}")

        unit_map: defaultdict[str, list[UnitState]] = defaultdict(list)
        if stdout.strip():
            for entry in cast(list[UnitListEntry], cast(object, json.loads(stdout))):
                state = UnitState.from_list_entry(entry)
                if not state.is_busy:
                    continue
                for p in pipelines:
                    if p.matches_unit(state.unit):
                        unit_map[p.id].append(state)
                        break

        return UnitSnapshot(
            pipeline_to_units={
                p.id: (
                    tuple(sorted(units, key=lambda s: s.unit))
                    if (units := unit_map.get(p.id)) is not None
                    else ()
                )
                for p in pipelines
            }
        )

    @classmethod
    async def start_run(
        cls,
        cfg: WebConfig,
        pipeline: PipelineView,
        *,
        step: str | None = None,
        resume: str | None = None,
        override_env: Mapping[str, str] | None = None,
    ) -> str:
        """Start an isolated transient run via `systemd-run --service-type=notify`."""
        unit = pipeline.generate_transient_unit()
        try:
            returncode, _, stderr = await _run_cmd(
                (
                    "systemd-run",
                    "--system",
                    "--collect",
                    f"--unit={unit}",
                    f"--description=runduct pipeline ({pipeline.id})",
                    "--service-type=notify",
                    f"--property=StateDirectory=runduct/{pipeline.id}",
                    f"--property=CacheDirectory=runduct/{pipeline.id}",
                    *(
                        (
                            f"--setenv=RUNDUCT_OVERRIDE_ENV={json.dumps(dict(override_env), ensure_ascii=True)}",
                        )
                        if override_env
                        else ()
                    ),
                    "--",
                    cfg.runduct_bin,
                    "run",
                    str(pipeline.root),
                    *(("--step", step) if step is not None else ()),
                    *(("--resume", resume) if resume is not None else ()),
                ),
                timeout=15.0,
            )
        except OSError as exc:
            raise RuntimeError(str(exc)) from exc

        if returncode != 0:
            batch = await cls.fetch_journal((unit,), lines=10)
            lines, err = (
                tuple(
                    msg
                    for e in batch.entries
                    if e.message is not None and (msg := e.message.strip())
                ),
                stderr.strip() or f"systemd-run exited with {returncode}",
            )
            raise RuntimeError(
                f"{detail} ({err})"
                if (
                    detail := next(
                        (
                            line
                            for line in reversed(lines)
                            if line.startswith("runduct: error:")
                        ),
                        lines[-1] if lines else None,
                    )
                )
                is not None
                else err
            )
        return unit

    @staticmethod
    async def stop_units(units: tuple[str, ...]) -> None:
        """Stop one or more system-level systemd units without blocking."""
        if not units:
            return
        try:
            returncode, _, stderr = await _run_cmd(
                ("systemctl", "--system", "stop", "--no-block", "--", *units)
            )
        except OSError as exc:
            raise RuntimeError(str(exc)) from exc
        if returncode != 0:
            raise RuntimeError(
                stderr.strip() or f"systemctl stop exited with {returncode}"
            )

    @staticmethod
    async def fetch_journal(
        units: tuple[str, ...],
        *,
        cursor: str | None = None,
        lines: int = 80,
    ) -> JournalBatch:
        """Read pipeline logs from system journald via `journalctl --output=json`."""
        if not units:
            return JournalBatch(entries=(), cursor=cursor)
        try:
            returncode, stdout, stderr = await _run_cmd(
                (
                    "journalctl",
                    "--system",
                    "--no-pager",
                    "--output=json",
                    *(arg for u in units for arg in ("-u", u)),
                    *(
                        (f"--after-cursor={cursor}",)
                        if cursor is not None
                        else ("-n", str(lines))
                    ),
                )
            )
        except OSError as exc:
            return JournalBatch(entries=(), cursor=cursor, error=str(exc))

        if returncode != 0:
            return JournalBatch(
                entries=(),
                cursor=cursor,
                error=stderr.strip() or f"journalctl exited with {returncode}",
            )

        entries = tuple(
            JournalEntry.from_record(
                cast(JournalRecord, cast(object, json.loads(line)))
            )
            for line in stdout.splitlines()
            if line.strip()
        )
        return JournalBatch(
            entries=entries,
            cursor=entries[-1].cursor if entries else cursor,
        )

    @staticmethod
    async def stream_journal(
        units: tuple[str, ...],
        *,
        cursor: str | None = None,
    ) -> AsyncGenerator[JournalEntry, None]:
        """Follow pipeline logs via `journalctl -f --output=json`."""
        if not units:
            return
        try:
            proc = await asyncio.create_subprocess_exec(
                "journalctl",
                "--system",
                "--no-pager",
                "--output=json",
                "-f",
                *(arg for u in units for arg in ("-u", u)),
                *((f"--after-cursor={cursor}",) if cursor is not None else ("-n", "0")),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=1024 * 1024,
            )
        except OSError:
            return
        assert proc.stdout is not None
        try:
            while raw := await proc.stdout.readline():
                if not (line := raw.decode("utf-8", errors="replace").strip()):
                    continue
                yield JournalEntry.from_record(
                    cast(JournalRecord, cast(object, json.loads(line)))
                )
        finally:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            _ = await proc.wait()


def _collect_env(
    pairs: Iterable[tuple[str, str]],
    *,
    skip_blank_row: bool = False,
) -> Mapping[str, str]:
    env, seen = dict[str, str](), set[str]()
    for raw_key, val in pairs:
        if not (key := raw_key.strip()):
            if skip_blank_row and not val:
                continue
            raise ValueError("Environment variable name cannot be empty")
        if "=" in key or "\0" in key:
            raise ValueError(f"Invalid environment variable name: {key!r}")
        if key in seen:
            raise ValueError(f"Duplicate environment variable name: {key!r}")
        seen.add(key)
        if val:
            env[key] = val
    return env


def parse_env_pairs(
    keys: Sequence[str],
    vals: Sequence[str],
) -> Mapping[str, str]:
    """Parse parallel `(env_key, env_val)` form lists; blank values are omitted."""
    if len(keys) != len(vals):
        raise ValueError("Mismatched env keys and values")
    return _collect_env(
        (
            (
                raw_key,
                re.sub(
                    r"\\([n\\])",
                    lambda m: "\n" if m.group(1) == "n" else "\\",
                    raw_val,
                ),
            )
            for raw_key, raw_val in zip(keys, vals, strict=True)
        ),
        skip_blank_row=True,
    )


def parse_env_mapping(raw: object) -> Mapping[str, str]:
    """Parse a JSON object mapping env names to string values; blank values are omitted."""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise TypeError("'env' must be a JSON object")

    def iter_pairs() -> Generator[tuple[str, str], None, None]:
        for k, v in cast(dict[object, object], raw).items():
            if not isinstance(k, str):
                raise TypeError("Environment variable names must be strings")
            if not isinstance(v, str):
                raise TypeError(
                    f"Environment variable value for {k!r} must be a string"
                )
            yield k, v

    return _collect_env(iter_pairs())


def _read_tail(path: Path, max_bytes: int) -> tuple[str, bool]:
    with open(path, "rb") as fp:
        fp.seek(0, os.SEEK_END)
        size = fp.tell()
        truncated = size > max_bytes
        fp.seek(size - max_bytes if truncated else 0)
        return fp.read().decode("utf-8", errors="replace"), truncated


def read_step_logs(
    run_dir: Path,
    step: str,
    status: str | None = None,
    *,
    cached_from: str | None = None,
    notification: str | None = None,
    max_bytes: int = 128 * 1024,
) -> StepLogs:
    """Read tail of `<run_dir>/logs/<step>.{stdout,stderr}` without mutating disk."""
    errors: list[str] = []

    def read_stream(stream_name: str) -> tuple[str | None, bool]:
        try:
            return _read_tail(run_dir / "logs" / f"{step}.{stream_name}", max_bytes)
        except FileNotFoundError:
            return None, False
        except OSError as exc:
            errors.append(f"{stream_name}: {exc}")
            return None, False

    (stdout, stdout_trunc), (stderr, stderr_trunc) = (
        read_stream("stdout"),
        read_stream("stderr"),
    )
    return StepLogs(
        step=step,
        run_id=run_dir.name,
        status=status,
        stdout=stdout,
        stderr=stderr,
        cached_from=cached_from,
        notification=notification,
        stdout_truncated=stdout_trunc,
        stderr_truncated=stderr_trunc,
        error="; ".join(errors) if errors else None,
    )


@final
class PathWatcher:
    """Thin asyncio directory watcher backed by PyInotify (`inotify`)."""

    def __init__(self) -> None:
        self._inotify = Inotify(block_duration_s=0.1)
        self._watched: set[Path] = set()
        self._closed = threading.Event()

    def sync(self, paths: Iterable[Path]) -> None:
        """Synchronize watched directories to the currently existing subset of `paths`."""
        target = {p for p in paths if p.is_dir()}
        for old in self._watched - target:
            self._watched.discard(old)
            with contextlib.suppress(OSError, InotifyError):
                self._inotify.remove_watch(str(old))
        for path in target - self._watched:
            with contextlib.suppress(OSError, InotifyError):
                self._inotify.add_watch(
                    str(path),
                    IN_MODIFY
                    | IN_CLOSE_WRITE
                    | IN_CREATE
                    | IN_MOVED_TO
                    | IN_DELETE
                    | IN_DELETE_SELF,
                )
                self._watched.add(path)

    def _poll(self, *, debounce: float, timeout: float | None) -> bool:
        deadline, debounce_until = (
            time.monotonic() + timeout if timeout is not None else None,
            None,
        )
        try:
            for ev in self._inotify.event_gen(yield_nones=True, terminal_events=()):
                if self._closed.is_set():
                    return False
                now = time.monotonic()
                if ev is not None:
                    _, type_names, path, _ = ev
                    if "IN_IGNORED" in type_names:
                        self._watched.discard(Path(path))
                        with contextlib.suppress(AttributeError, OSError, InotifyError):
                            self._inotify.remove_watch(path, superficial=True)
                    if debounce_until is None:
                        debounce_until = now + debounce
                    if now >= debounce_until:
                        return True
                    continue
                if debounce_until is not None and now >= debounce_until:
                    return True
                if deadline is not None and now >= deadline:
                    return debounce_until is not None
        except AttributeError, OSError, InotifyError:
            return False
        return debounce_until is not None

    async def wait(
        self,
        *,
        debounce: float = 0.15,
        timeout: float | None = None,
    ) -> bool:
        """Wait for a watched filesystem event (with debounce) or timeout; returns True on event."""
        return await asyncio.to_thread(self._poll, debounce=debounce, timeout=timeout)

    def close(self) -> None:
        self._closed.set()
        if hasattr(self, "_inotify"):
            del self._inotify
        self._watched = set()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
