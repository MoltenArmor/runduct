# pyright: standard
"""Subprocess and read-only file adapters (system-level systemd & runduct CLI)."""

import asyncio
import contextlib
import json
import os
import re
import subprocess
from collections import defaultdict
from collections.abc import AsyncGenerator, Generator, Iterable, Mapping, Sequence
from pathlib import Path
from typing import cast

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


def _run_cmd(
    cmd: tuple[str, ...],
    *,
    env: Mapping[str, str] | None = None,
    timeout: float = 10.0,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        env=dict(env) if env is not None else None,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def fetch_pipelines(cfg: WebConfig) -> tuple[PipelineView, ...]:
    """Scan pipelines_dir via `runduct list --json`."""
    proc = _run_cmd((cfg.runduct_bin, "list", str(cfg.pipelines_dir), "--json"))
    if proc.returncode != 0:
        raise RuntimeError(
            proc.stderr.strip() or f"runduct list exited with {proc.returncode}"
        )
    return tuple(
        PipelineView.from_json(item)
        for item in cast(list[PipelinePayload], cast(object, json.loads(proc.stdout)))
    )


class Systemd:
    """System-level systemd & journald CLI adapter."""

    @staticmethod
    def fetch_units(pipelines: tuple[PipelineView, ...]) -> UnitSnapshot:
        """Batch-query busy runduct units (transient + static) grouped by pipeline ID."""
        if not pipelines:
            return UnitSnapshot()
        try:
            proc = _run_cmd(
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

        if proc.returncode != 0:
            return UnitSnapshot(error=proc.stderr.strip() or f"exit {proc.returncode}")

        unit_map: defaultdict[str, list[UnitState]] = defaultdict(list)
        if proc.stdout.strip():
            for entry in cast(
                list[UnitListEntry], cast(object, json.loads(proc.stdout))
            ):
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
    def start_run(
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
            proc = _run_cmd(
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
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise RuntimeError(str(exc)) from exc

        if proc.returncode != 0:
            lines, err = (
                [
                    msg
                    for e in cls.fetch_journal((unit,), lines=10).entries
                    if e.message is not None and (msg := e.message.strip())
                ],
                proc.stderr.strip() or f"systemd-run exited with {proc.returncode}",
            )
            detail = next(
                (
                    line
                    for line in reversed(lines)
                    if line.startswith("runduct: error:")
                ),
                lines[-1] if lines else None,
            )
            raise RuntimeError(f"{detail} ({err})" if detail is not None else err)
        return unit

    @staticmethod
    def stop_units(units: tuple[str, ...]) -> None:
        """Stop one or more system-level systemd units without blocking."""
        if not units:
            return
        try:
            proc = _run_cmd(
                ("systemctl", "--system", "stop", "--no-block", "--", *units)
            )
        except OSError as exc:
            raise RuntimeError(str(exc)) from exc
        if proc.returncode != 0:
            raise RuntimeError(
                proc.stderr.strip() or f"systemctl stop exited with {proc.returncode}"
            )

    @staticmethod
    def fetch_journal(
        units: tuple[str, ...],
        *,
        cursor: str | None = None,
        lines: int = 80,
    ) -> JournalBatch:
        """Read pipeline logs from system journald via `journalctl --output=json`."""
        if not units:
            return JournalBatch(entries=(), cursor=cursor)
        try:
            proc = _run_cmd(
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

        if proc.returncode != 0:
            return JournalBatch(
                entries=(),
                cursor=cursor,
                error=proc.stderr.strip()
                or f"journalctl exited with {proc.returncode}",
            )

        entries = tuple(
            JournalEntry.from_record(
                cast(JournalRecord, cast(object, json.loads(line)))
            )
            for line in proc.stdout.splitlines()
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
            await proc.wait()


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


def fetch_runs(cfg: WebConfig, pipeline_id: str) -> tuple[RunView, ...]:
    """List historical runs via `runduct runs <id> --json`."""
    try:
        proc = _run_cmd(
            (cfg.runduct_bin, "runs", pipeline_id, "--json"),
            env={**os.environ, "RUNDUCT_STATE": str(cfg.state_base / pipeline_id)},
        )
    except OSError:
        return ()
    if proc.returncode != 0 or not proc.stdout.strip():
        return ()

    return tuple(
        RunView.from_json(item)
        for item in cast(list[RunPayload], cast(object, json.loads(proc.stdout)))
    )


def fetch_run(
    cfg: WebConfig,
    pipeline_id: str,
    run_id: str,
) -> RunDetailView | None:
    """Fetch single-run details via `runduct show <id> <run_id> --json`."""
    try:
        proc = _run_cmd(
            (cfg.runduct_bin, "show", pipeline_id, run_id, "--json"),
            env={**os.environ, "RUNDUCT_STATE": str(cfg.state_base / pipeline_id)},
        )
    except OSError:
        return None
    if proc.returncode != 0 or not proc.stdout.strip():
        return None

    return RunDetailView.from_json(
        cast(RunDetailPayload, cast(object, json.loads(proc.stdout)))
    )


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
