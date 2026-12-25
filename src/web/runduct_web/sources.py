# pyright: standard
"""Subprocess and read-only file adapters (system-level systemd & runduct CLI)."""

import json
import os
import re
import subprocess
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import NotRequired, TypedDict, cast

from runduct_web.models import (
    JournalBatch,
    JournalEntry,
    JournalRecord,
    PipelinePayload,
    PipelineView,
    RunPayload,
    RunView,
    StepEvents,
    StepLogs,
    StepScript,
    UnitListEntry,
    UnitSnapshot,
    UnitState,
    WebConfig,
)


class _EventRecord(TypedDict):
    event: str
    step: str
    status: str
    from_run: NotRequired[str]
    message: NotRequired[str]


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

    _UNIT_PATTERNS = (
        "runduct-run-*.service",
        "runduct@*.service",
        "runduct-stream@*.service",
    )

    @classmethod
    def fetch_units(cls, pipelines: tuple[PipelineView, ...]) -> UnitSnapshot:
        """Batch-query busy runduct units (transient + static) grouped by pipeline ID."""
        if not pipelines:
            return UnitSnapshot()
        try:
            proc = _run_cmd(
                (
                    "systemctl",
                    "--system",
                    "list-units",
                    "--state=activating,active,deactivating,reloading",
                    "--no-pager",
                    "--output=json",
                    "--",
                    *cls._UNIT_PATTERNS,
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
            raise RuntimeError(f"{lines[-1]} ({err})" if lines else err)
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

        records = [
            cast(JournalRecord, cast(object, json.loads(line)))
            for line in proc.stdout.splitlines()
            if line.strip()
        ]
        return JournalBatch(
            entries=tuple(JournalEntry.from_record(r) for r in records),
            cursor=records[-1]["__CURSOR"] if records else cursor,
        )


def parse_env_pairs(
    keys: Sequence[str],
    vals: Sequence[str],
) -> Mapping[str, str]:
    """Parse parallel `(env_key, env_val)` form lists; blank values are omitted."""
    if len(keys) != len(vals):
        raise ValueError("Mismatched env keys and values")
    env: dict[str, str] = {}
    seen: set[str] = set()
    for raw_key, raw_val in zip(keys, vals, strict=True):
        key, val = (
            raw_key.strip(),
            re.sub(
                r"\\([n\\])",
                lambda m: "\n" if m.group(1) == "n" else "\\",
                raw_val,
            ),
        )
        if not key:
            if val:
                raise ValueError("Environment variable name cannot be empty")
            continue
        if "=" in key or "\0" in key:
            raise ValueError(f"Invalid environment variable name: {key!r}")
        if key in seen:
            raise ValueError(f"Duplicate environment variable name: {key!r}")
        seen.add(key)
        if not val:
            continue
        env[key] = val
    return env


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


def load_step_events(
    run_dir: Path,
    *,
    is_running: bool = True,
) -> StepEvents:
    """Read step statuses, cache origins, and notifications from `events.jsonl` (best-effort)."""
    try:
        lines = (
            (run_dir / "events.jsonl")
            .read_text(encoding="utf-8", errors="replace")
            .splitlines()
        )
    except OSError:
        return StepEvents()

    step_to_status: dict[str, str] = {}
    step_to_cached_from: dict[str, str] = {}
    step_to_notification: dict[str, str] = {}
    for line in lines:
        if not line.strip():
            continue
        try:
            ev = cast(_EventRecord, cast(object, json.loads(line)))
        except ValueError:
            continue
        match ev["event"]:
            case "step_started":
                step_to_status[ev["step"]] = "running"
                step_to_notification.pop(ev["step"], None)
            case "step_notify":
                if (raw := ev.get("message")) is not None and (msg := raw.strip()):
                    step_to_notification[ev["step"]] = msg
                else:
                    step_to_notification.pop(ev["step"], None)
            case "step_finished":
                step_to_status[ev["step"]] = ev["status"]
            case "step_cached":
                step_to_status[ev["step"]] = "cached"
                if (raw := ev.get("from_run")) is not None and (
                    from_run := raw.strip()
                ):
                    step_to_cached_from[ev["step"]] = from_run
            case "step_skipped":
                step_to_status[ev["step"]] = "skipped"
            case _:
                pass
    return StepEvents(
        statuses=(
            {k: ("failed" if v == "running" else v) for k, v in step_to_status.items()}
            if not is_running
            else step_to_status
        ),
        cached_from=step_to_cached_from,
        notifications=step_to_notification,
    )


def load_run_env(run_dir: Path) -> Mapping[str, str]:
    """Read recorded runtime env overrides from `<run_dir>/env.json` (best-effort)."""
    try:
        raw = cast(
            object, json.loads((run_dir / "env.json").read_text(encoding="utf-8"))
        )
    except OSError, ValueError:
        return {}
    if not isinstance(raw, dict):
        return {}
    return {
        k: v
        for k, v in cast(dict[object, object], raw).items()
        if isinstance(k, str) and isinstance(v, str)
    }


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
    logs_dir = run_dir / "logs"
    errors: list[str] = []

    def read_stream(stream_name: str) -> tuple[str | None, bool]:
        try:
            return _read_tail(logs_dir / f"{step}.{stream_name}", max_bytes)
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


def read_step_script(
    entry: Path,
    step: str,
    *,
    max_bytes: int = 128 * 1024,
) -> StepScript:
    """Read a step's `run` entrypoint script (read-only, leading preview)."""
    try:
        with open(entry, "rb") as fp:
            data = fp.read(max_bytes + 1)
    except FileNotFoundError:
        return StepScript(step=step, path=entry, content=None)
    except OSError as exc:
        return StepScript(step=step, path=entry, content=None, error=str(exc))

    truncated = len(data) > max_bytes
    if truncated:
        data = data[:max_bytes]
    return StepScript(
        step=step,
        path=entry,
        content=data.decode("utf-8", errors="replace"),
        truncated=truncated,
    )
