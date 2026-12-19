# pyright: standard
"""Subprocess and read-only file adapters (system-level systemd & runduct CLI)."""

import json
import os
import secrets
import subprocess
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TypedDict, cast

import yaml

from runduct_web.models import (
    JournalBatch,
    JournalEntry,
    JournalRecord,
    PipelinePayload,
    PipelineView,
    RunPayload,
    RunView,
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
        msg = proc.stderr.strip() or f"runduct list exited with {proc.returncode}"
        raise RuntimeError(msg)
    raw = cast(list[PipelinePayload], cast(object, json.loads(proc.stdout)))
    return tuple(PipelineView.from_json(item) for item in raw)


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
            err = proc.stderr.strip() or f"exit {proc.returncode}"
            return UnitSnapshot(error=err)

        unit_map: defaultdict[str, list[UnitState]] = defaultdict(list)
        if proc.stdout.strip():
            raw = cast(list[UnitListEntry], cast(object, json.loads(proc.stdout)))
            for entry in raw:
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
        cmd = (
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
        )

        try:
            proc = _run_cmd(cmd, timeout=15.0)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise RuntimeError(str(exc)) from exc

        if proc.returncode != 0:
            lines, err = (
                [
                    msg
                    for e in cls.fetch_journal((unit,), lines=10).entries
                    if e.message and (msg := e.message.strip())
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
            proc = _run_cmd(("systemctl", "--system", "stop", "--no-block", "--", *units))
        except OSError as exc:
            raise RuntimeError(str(exc)) from exc
        if proc.returncode != 0:
            msg = proc.stderr.strip() or f"systemctl stop exited with {proc.returncode}"
            raise RuntimeError(msg)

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
        unit_args = tuple(arg for u in units for arg in ("-u", u))
        cmd: tuple[str, ...] = (
            "journalctl",
            "--system",
            "--no-pager",
            "--output=json",
            *unit_args,
            *(
                (f"--after-cursor={cursor}",)
                if cursor is not None
                else ("-n", str(lines))
            ),
        )
        try:
            proc = _run_cmd(cmd)
        except OSError as exc:
            return JournalBatch(entries=(), cursor=cursor, error=str(exc))

        if proc.returncode != 0:
            err = proc.stderr.strip() or f"journalctl exited with {proc.returncode}"
            return JournalBatch(entries=(), cursor=cursor, error=err)

        records = [
            cast(JournalRecord, cast(object, json.loads(line)))
            for line in proc.stdout.splitlines()
            if line.strip()
        ]
        return JournalBatch(
            entries=tuple(JournalEntry.from_record(r) for r in records),
            cursor=records[-1]["__CURSOR"] if records else cursor,
        )


def _write_text_atomic(target: Path, text: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".{target.name}.{secrets.token_hex(4)}.tmp"
    try:
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(target)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


@dataclass(frozen=True, slots=True)
class EnvDrafts:
    """Tmpfs-backed per-pipeline runtime env YAML drafts."""

    root: Path

    def path_for(self, pipeline_id: str) -> Path:
        return self.root / f"{pipeline_id}.yaml"

    def read(self, pipeline_id: str) -> str | None:
        """Read a pipeline's saved runtime env YAML draft from tmpfs, if present."""
        try:
            return self.path_for(pipeline_id).read_text(encoding="utf-8")
        except OSError:
            return None

    def write(self, pipeline_id: str, raw: str) -> None:
        """Atomically save a pipeline's runtime env YAML draft, or remove it if blank."""
        target = self.path_for(pipeline_id)
        if not raw.strip():
            target.unlink(missing_ok=True)
            return
        _write_text_atomic(target, raw)


def parse_env_yaml(raw: str | None) -> Mapping[str, str]:
    """Parse optional YAML mapping `{KEY: VALUE | null}` from the WebUI Env textarea."""
    if raw is None or not raw.strip():
        return {}
    try:
        obj = cast(object, yaml.safe_load(raw))
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid Env YAML: {exc}") from exc
    if obj is None:
        return {}
    if not isinstance(obj, dict):
        raise TypeError("Env must be a YAML mapping, e.g. KEY: VALUE")
    env: dict[str, str] = {}
    for k, v in obj.items():
        if not isinstance(k, str) or not k or "=" in k or "\0" in k:
            raise ValueError(f"Invalid environment variable name: {k!r}")
        if v is None:
            continue
        if isinstance(v, (dict, list)):
            raise TypeError(
                f"Env value for {k!r} must be a scalar or null, got {type(v).__name__}"
            )
        env[k] = str(v)
    return env


def fetch_runs(cfg: WebConfig, pipeline_id: str) -> tuple[RunView, ...]:
    """List historical runs via `runduct runs <id> --json`."""
    env = {**os.environ, "RUNDUCT_STATE": str(cfg.state_base / pipeline_id)}
    try:
        proc = _run_cmd((cfg.runduct_bin, "runs", pipeline_id, "--json"), env=env)
    except OSError:
        return ()
    if proc.returncode != 0 or not proc.stdout.strip():
        return ()

    raw = cast(list[RunPayload], cast(object, json.loads(proc.stdout)))
    return tuple(RunView.from_json(item) for item in raw)


def load_step_statuses(
    run_dir: Path,
    *,
    is_running: bool = True,
) -> Mapping[str, str]:
    """Read step statuses from a run's `events.jsonl` (best-effort)."""
    events_path = run_dir / "events.jsonl"
    try:
        lines = events_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return {}

    step_to_status: dict[str, str] = {}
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
            case "step_finished":
                step_to_status[ev["step"]] = ev["status"]
            case "step_cached":
                step_to_status[ev["step"]] = "cached"
            case "step_skipped":
                step_to_status[ev["step"]] = "skipped"
            case _:
                pass
    if not is_running:
        return {
            k: ("failed" if v == "running" else v) for k, v in step_to_status.items()
        }
    return step_to_status


def _read_tail(path: Path, max_bytes: int) -> tuple[str, bool]:
    with open(path, "rb") as fp:
        fp.seek(0, os.SEEK_END)
        size = fp.tell()
        truncated = size > max_bytes
        fp.seek(size - max_bytes if truncated else 0)
        data = fp.read()
    return data.decode("utf-8", errors="replace"), truncated


def read_step_logs(
    run_dir: Path,
    step: str,
    status: str | None = None,
    *,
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

    stdout, stdout_trunc = read_stream("stdout")
    stderr, stderr_trunc = read_stream("stderr")
    return StepLogs(
        step=step,
        run_id=run_dir.name,
        status=status,
        stdout=stdout,
        stderr=stderr,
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
